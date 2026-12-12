package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// The L1 parity cell (CHAOS-15236 PR1): the integration planner functions of ci/check_go.sh, cut out of the script by name
// and run under bash with their discovery stubbed from the fixtures (check_integration_coverage and
// discover_integration_tagged_tests), are compared with the verbs integration-check, integration-plan and integration-matrix
// run in process over the same fixtures: stdout, stderr, exit code and the GITHUB_OUTPUT file must be byte-equal. Failure-only
// differences the pm allowed are not in the fixture set (each is named in the doc comment of its function in
// internal/cigates/shardplan/integrationplan.go): the first message when two manifest rows are stale or unplanned (hash
// order, now byte order), the order of discovery and checks across modules, a value with a leading zero or past int64
// (refused with the non-numeric text), and a non-ASCII test row in a single file (ASCII).

var parityFunctions = []string{
	"die", "integration_denylist_reason", "load_integration_shard_manifest", "load_integration_shard_manifest_file",
	"plan_integration_split_units", "plan_integration_place_split_unit", "check_integration_split_partition",
	"plan_integration_shards", "load_affected_selection", "affected_includes", "emit_integration_shard_matrix",
}

var parityDeclarations = regexp.MustCompile(`(?m)^(declare -[Aa] (INTEGRATION_[A-Z_]+|AFFECTED_KEYS)=\(\)|AFFECTED_FILTER_ACTIVE=0|INTEGRATION_SHARD_COUNT=0|(PROVIDER|DAILY|WORKERSERVICE|QAPISERVER|REMAINING)_INTEGRATION_PACKAGE_KEY=.*|INTEGRATION_ISOLATED_PACKAGE_KEYS=.*)$`)

var parityDefaultIsolated = regexp.MustCompile(`(?m)^INTEGRATION_ISOLATED_PACKAGE_KEYS=" \$\{DEV_HEALTH_GO_INTEGRATION_ISOLATED_KEYS:-([^}]*)\} "$`)

var parityTargetPrefixes = map[string]string{
	"providersync": "PROVIDER", "daily": "DAILY", "workerservice": "WORKERSERVICE", "queryapiserver": "QAPISERVER", "remaining": "REMAINING",
}

// parityStubs are the discovery of ci/check_go.sh: the packages come from the case, the names of a package from its files.
const parityStubs = `
discover_integration_tagged_tests() {
	local module_dir="$1" pkg key n f
	shift
	declare -gA INTEGRATION_TAGGED_TESTS=() INTEGRATION_UNTAGGED_TESTS=() INTEGRATION_HOOK=()
	for pkg in "$@"; do
		key="${module_dir}/${pkg#./}"
		key="${key#./}"
		f="${CELL_DIR}/names/${key//\//__}"
		if [ -f "${f}.tagged" ]; then
			while IFS= read -r n; do INTEGRATION_TAGGED_TESTS["${pkg}"]+="${n}"$'\n'; done <"${f}.tagged"
		fi
		if [ -f "${f}.untagged" ]; then
			while IFS= read -r n; do INTEGRATION_UNTAGGED_TESTS["${pkg}"]+="${n}"$'\n'; done <"${f}.untagged"
		fi
		if [ -f "${f}.hook" ]; then INTEGRATION_HOOK["${pkg}"]="x"; fi
	done
}
`

type parityCase struct {
	name      string
	pkgs      []shardplan.IntegrationPackage
	dir       map[string]string
	text      string
	isolated  string
	denied    []string
	tagged    map[string][]string
	untagged  map[string][]string
	hook      map[string]bool
	selection *string
	missing   bool
	counts    map[string]int
	code      int
	msg       string
}

type parityRows struct {
	key    string
	weight int
	extra  []string
}

type parityResult struct {
	stdout string
	stderr string
	code   int
	gho    string
}

type parityPaths struct {
	manifest  string
	selection string
	gho       string
	names     string
	state     string
}

func parityPkgs(keys ...string) []shardplan.IntegrationPackage {
	var out []shardplan.IntegrationPackage
	for _, k := range keys {
		out = append(out, shardplan.IntegrationPackage{Module: ".", Pkg: "./" + k})
	}
	return out
}

func paritySel(s string) *string { return &s }

// paritySynth is a manifest of the rows in both forms: the directory (one file a package, _shards.tsv) and the single file.
func paritySynth(name string, shards int, rows ...parityRows) parityCase {
	head := "shards\t" + strconv.Itoa(shards) + "\n"
	c := parityCase{name: name, dir: map[string]string{"_shards.tsv": head}, text: head, isolated: " ", counts: map[string]int{"providersync": 2, "daily": 1, "workerservice": 1, "queryapiserver": 1, "remaining": 1}}
	var keys []string
	for _, r := range rows {
		body := r.key + "\t" + strconv.Itoa(r.weight) + "\n"
		for _, e := range r.extra {
			body += e + "\n"
		}
		c.dir[strings.ReplaceAll(r.key, "/", "__")+".tsv"] = body
		c.text += body
		keys = append(keys, r.key)
	}
	c.pkgs = parityPkgs(keys...)
	return c
}

func (c parityCase) asFile() parityCase {
	c.dir = nil
	c.name += "/file"
	return c
}

func (c parityCase) with(name string, f func(*parityCase)) parityCase {
	c.name += "/" + name
	f(&c)
	return c
}

func (c parityCase) refuses(msg string) parityCase {
	c.code = 2
	c.msg = msg
	return c
}

func parityRealManifest(t *testing.T) (map[string]string, []string) {
	t.Helper()
	files := map[string]string{}
	var order []string
	for _, section := range strings.Split(readFile(t, filepath.Join("testdata", "integration-manifest.txt")), "## ")[1:] {
		name, body, _ := strings.Cut(section, "\n")
		files[name] = body
		order = append(order, name)
	}
	return files, order
}

// parityRealCases plan the real manifest (testdata/integration-manifest.txt: the rows of ci/go_integration_shards.d, comments
// left out) over its own packages, with the selections of the affected plan.
func parityRealCases(t *testing.T) []parityCase {
	files, order := parityRealManifest(t)
	base := parityCase{name: "real", dir: map[string]string{}, counts: map[string]int{"providersync": 7, "daily": 4, "workerservice": 3, "queryapiserver": 3, "remaining": 4}, tagged: map[string][]string{}, untagged: map[string][]string{}, hook: map[string]bool{}}
	var keys, splits []string
	for _, name := range order {
		base.dir[name] = files[name]
		base.text += files[name]
		if name == "_shards.tsv" {
			continue
		}
		key := strings.ReplaceAll(strings.TrimSuffix(name, ".tsv"), "__", "/")
		keys = append(keys, key)
		if strings.Contains("\n"+files[name], "\nsplit-by-test\t") {
			splits = append(splits, key)
			var names []string
			for _, line := range strings.Split(files[name], "\n") {
				if first, _, _ := strings.Cut(line, "\t"); strings.HasPrefix(first, "Test") {
					names = append(names, first)
				}
			}
			for _, extra := range []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L"} {
				names = append(names, "TestZzUnmeasured"+extra)
			}
			base.tagged[key] = names
		}
	}
	sort.Strings(keys)
	if len(keys) < 200 || len(splits) < 10 {
		t.Fatalf("the manifest fixture holds %d packages and %d split packages", len(keys), len(splits))
	}
	base.pkgs = parityPkgs(keys...)
	base.untagged[splits[0]] = []string{"TestZzUntaggedA", "TestZzUntaggedB"}
	base.hook[splits[0]] = true
	base.tagged[splits[1]] = append(base.tagged[splits[1]], "TestZzUnmeasuredA")
	pick := func(parts ...string) *string {
		return paritySel("AFFECTED " + strconv.Itoa(len(parts)) + "\n" + strings.Join(parts, "\n") + "\n")
	}
	set := func(name string, sel *string) parityCase {
		c := base
		c.name = "real/" + name
		c.selection = sel
		return c
	}
	cases := []parityCase{
		set("no selection", nil),
		set("NONE", paritySel("NONE\n")),
		set("FULL", paritySel("FULL 2 reasons\n")),
		set("AFFECTED 0", paritySel("AFFECTED 0\n")),
		set("AFFECTED 1", pick("internal/admincli")),
		set("AFFECTED many", pick(keys[5], keys[50], keys[100], keys[150])),
		set("AFFECTED a target", pick("internal/providersync")),
		set("AFFECTED a target and a package", pick("internal/providersync", keys[7])),
		set("AFFECTED a split package", pick(splits[0])),
		set("AFFECTED two split packages", pick(splits[3], splits[2])),
	}
	file := set("no selection", nil)
	file.dir = nil
	file.name = "real/single file"
	fewer := set("two isolated keys", pick("internal/admincli"))
	fewer.isolated = "internal/workerservice internal/queryapi/server"
	return append(cases, file, fewer)
}

func parityCases() []parityCase {
	a, b, c := parityRows{"internal/a", 10, nil}, parityRows{"internal/b", 20, nil}, parityRows{"internal/c", 30, nil}
	base := paritySynth("ok", 2, a, b, c)
	manifestRefusal := func(name, msg string, dir map[string]string, text string) parityCase {
		x := base
		x.name = "refuse/" + name
		x.dir, x.text = dir, text
		return x.refuses(msg)
	}
	withShards := func(file, body string) map[string]string {
		return map[string]string{"_shards.tsv": "shards\t2\n", file: body}
	}
	cases := []parityCase{
		manifestRefusal("directory with no tsv file", "directory has no *.tsv files", map[string]string{}, ""),
		manifestRefusal("no manifest", "integration shard manifest not found:", nil, ""),
		manifestRefusal("three fields", "must contain exactly two fields", withShards("internal__a.tsv", "internal/a\t1\tx\n"), ""),
		manifestRefusal("non-numeric value", "has non-numeric value 'x'", withShards("internal__a.tsv", "internal/a\tx\n"), ""),
		manifestRefusal("no value", "has non-numeric value ''", nil, "internal/a\n"),
		manifestRefusal("zero value", "values must be positive", withShards("internal__a.tsv", "internal/a\t0\n"), ""),
		manifestRefusal("shards row outside _shards.tsv", "the 'shards' row belongs in _shards.tsv", map[string]string{"internal__a.tsv": "shards\t3\n"}, ""),
		manifestRefusal("shards twice", "declares 'shards' more than once", nil, "shards\t3\nshards\t4\n"),
		manifestRefusal("test row in _shards.tsv", "_shards.tsv holds only the 'shards' row", map[string]string{"_shards.tsv": "shards\t3\nTestA\t1\n"}, ""),
		manifestRefusal("package row in _shards.tsv", "_shards.tsv holds only the 'shards' row", map[string]string{"_shards.tsv": "internal/a\t1\n"}, ""),
		manifestRefusal("split row with no package row", "a 'split-by-test' row belongs below its package row", nil, "split-by-test\t2\n"),
		manifestRefusal("one part", "split-by-test needs at least 2 parts, got '1'", nil, "internal/a\t5\nsplit-by-test\t1\n"),
		manifestRefusal("split twice", "split-by-test more than once for 'internal/a'", nil, "internal/a\t5\nsplit-by-test\t2\nsplit-by-test\t3\n"),
		manifestRefusal("test row with no split row", "test rows need a split-by-test row above them", nil, "internal/a\t5\nTestA\t1\n"),
		manifestRefusal("test row twice", "test 'TestA' more than once for 'internal/a'", nil, "internal/a\t5\nsplit-by-test\t2\nTestA\t1\nTestA\t2\n"),
		manifestRefusal("row in another key's file", "must live in internal__a.tsv", withShards("internal__b.tsv", "internal/a\t1\n"), ""),
		manifestRefusal("two package rows in a file", "one package row per file", withShards("internal__a.tsv", "internal/a\t1\ninternal/a\t2\n"), ""),
		manifestRefusal("package twice", "lists 'internal/a' more than once", nil, "internal/a\t1\ninternal/a\t2\n"),
		manifestRefusal("file with no package row", "holds no package row", withShards("internal__a.tsv", "# only\n"), ""),
		manifestRefusal("no shards row", "must declare one 'shards' row", nil, "internal/a\t1\n"),
		manifestRefusal("one shard", "must declare at least two shards", nil, "shards\t1\n"),
		manifestRefusal("final row with no newline is not read", "must declare one 'shards' row", nil, "shards\t2"),
	}
	check := func(name, msg string, f func(*parityCase)) parityCase {
		x := base.with(name, f)
		x.name = "refuse/" + name
		return x.refuses(msg)
	}
	cases = append(cases,
		check("missing package", "is missing discovered package 'internal/d'", func(x *parityCase) { x.pkgs = parityPkgs("internal/a", "internal/b", "internal/c", "internal/d") }),
		check("undiscovered package", "names undiscovered or denylisted package 'internal/c'", func(x *parityCase) { x.pkgs = parityPkgs("internal/a", "internal/b") }),
		check("denylisted package", "names undiscovered or denylisted package 'internal/c'", func(x *parityCase) { x.denied = []string{"internal/c"} }),
		check("isolated key matches nothing", "isolated integration package 'internal/zz' matches no discovered package", func(x *parityCase) { x.isolated = "internal/a internal/zz" }),
		check("package count mismatch", "manifest/package count mismatch after equality validation", func(x *parityCase) { x.pkgs = parityPkgs("internal/a", "internal/b", "internal/c", "internal/c") }),
		check("more shards than packages", "declares more shards than runnable packages", func(x *parityCase) { *x = paritySynth("x", 4, a, b, c) }),
		check("isolated packages leave no shard", "integration shard plan has no shard left for 'internal/a'", func(x *parityCase) { x.isolated = "internal/b internal/c" }),
	)
	split := func(name string, shards int, rows ...parityRows) parityCase {
		x := paritySynth(name, shards, rows...)
		x.tagged = map[string][]string{}
		x.untagged = map[string][]string{}
		x.hook = map[string]bool{}
		return x
	}
	two := []string{"TestA", "TestB"}
	splitRefusal := func(name, msg string, rows []parityRows, f func(*parityCase)) parityCase {
		x := split("refuse/"+name, 2, rows...)
		x.tagged["internal/a"] = two
		f(&x)
		return x.refuses(msg)
	}
	sa := func(extra ...string) []parityRows {
		return []parityRows{{"internal/a", 10, extra}, b, c}
	}
	none := func(*parityCase) {}
	cases = append(cases,
		splitRefusal("more parts than names", "declares 3 parts but its shards run 2 test(s)", sa("split-by-test\t3"), none),
		splitRefusal("split package selects no test", "split-by-test package 'internal/a' selects no test", sa("split-by-test\t2"), func(x *parityCase) { x.tagged = nil }),
		splitRefusal("stale test row", "has a test row for 'TestGone', which its shards do not run", sa("split-by-test\t2", "TestGone\t3"), none),
		splitRefusal("split package of its own test shards", "already runs as its own test shards", []parityRows{{"internal/providersync", 10, []string{"split-by-test\t2"}}, b, c}, func(x *parityCase) { x.tagged["internal/providersync"] = two }),
		splitRefusal("isolated split package", "is an isolated package", sa("split-by-test\t2"), func(x *parityCase) { x.isolated = "internal/a" }),
		splitRefusal("split part finds no shard", "integration shard plan has no shard left for 'internal/a' part 2", sa("split-by-test\t2"), func(x *parityCase) { x.isolated = "internal/c" }),
	)
	selection := func(name, msg, text string) parityCase {
		x := base.with(name, func(x *parityCase) { x.selection = paritySel(text) })
		x.name = "refuse/selection " + name
		return x.refuses(msg)
	}
	cases = append(cases,
		selection("empty file", "has an unknown first line ''", ""),
		selection("AFFECTED with no count", "has an unknown first line 'AFFECTED'", "AFFECTED\ninternal/a\n"),
		selection("unknown first line", "has an unknown first line 'MAYBE 1'", "MAYBE 1\n"),
		selection("count not numeric", "count is not numeric: 'x'", "AFFECTED x\n"),
		selection("count empty", "count is not numeric: ''", "AFFECTED \n"),
		selection("package not planned", "affected selection names 'nope', which is not a planned integration package", "AFFECTED 1\nnope\n"),
		selection("package twice", "affected selection lists 'internal/a' more than once", "AFFECTED 2\ninternal/a\ninternal/a\n"),
		selection("count differs", "affected selection declares 2 package(s) but lists 1", "AFFECTED 2\ninternal/a\n"),
		selection("final row with no newline", "affected selection declares 1 package(s) but lists 0", "AFFECTED 1\ninternal/a"),
		selection("NONE with a package", "a NONE selection lists no package", "NONE\ninternal/a\n"),
		base.with("selection file missing", func(x *parityCase) { x.missing = true }).refuses("INTEGRATION_AFFECTED_FILE not found:"),
	)
	var plans []parityCase
	plans = append(plans,
		paritySynth("plan/equal weights", 3, parityRows{"internal/a", 10, nil}, parityRows{"internal/b", 10, nil}, parityRows{"internal/c", 10, nil}, parityRows{"internal/d", 10, nil}, parityRows{"internal/e", 10, nil}, parityRows{"internal/f", 10, nil}, parityRows{"internal/g", 10, nil}),
		paritySynth("plan/two isolated", 4, parityRows{"internal/a", 100, nil}, parityRows{"internal/b", 90, nil}, parityRows{"internal/c", 5, nil}, parityRows{"internal/d", 5, nil}, parityRows{"internal/e", 5, nil}, parityRows{"internal/f", 5, nil}).with("keys", func(x *parityCase) { x.isolated = "internal/a internal/b" }),
		paritySynth("plan/denylist", 2, a, b, c).with("one denied package", func(x *parityCase) {
			x.denied = []string{"internal/z"}
			x.pkgs = parityPkgs("internal/z", "internal/a", "internal/b", "internal/c")
		}),
	)
	measured := split("plan/split measured", 3, parityRows{"internal/a", 120, []string{"split-by-test\t3", "TestA\t40", "TestB\t20"}}, b, c, parityRows{"internal/d", 25, nil}, parityRows{"internal/e", 25, nil})
	measured.tagged["internal/a"] = []string{"TestA", "TestB", "TestC", "TestD", "TestE", "TestF"}
	hooked := split("plan/split hook", 3, parityRows{"internal/a", 60, []string{"split-by-test\t2", "TestU\t11"}}, b, c, parityRows{"internal/d", 5, nil})
	hooked.tagged["internal/a"] = []string{"TestB", "TestA", "TestB"}
	hooked.untagged["internal/a"] = []string{"TestU", "TestA", "TestV"}
	hooked.hook["internal/a"] = true
	tenParts := split("plan/ten parts", 12, parityRows{"internal/a", 11, []string{"split-by-test\t11"}})
	tenParts.tagged["internal/a"] = []string{"N01", "N02", "N03", "N04", "N05", "N06", "N07", "N08", "N09", "N10", "N11"}
	for _, k := range []string{"b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"} {
		tenParts.dir["internal__"+k+".tsv"] = "internal/" + k + "\t3\n"
		tenParts.text += "internal/" + k + "\t3\n"
		tenParts.pkgs = append(tenParts.pkgs, parityPkgs("internal/"+k)...)
	}
	nested := split("plan/nested module", 3, parityRows{"internal/a", 30, []string{"split-by-test\t2"}}, parityRows{"tests/x/y", 20, nil}, parityRows{"tests/x/z", 40, []string{"split-by-test\t2"}}, b)
	nested.pkgs = []shardplan.IntegrationPackage{{Module: "tests/x", Pkg: "./y"}, {Module: ".", Pkg: "./internal/a"}, {Module: "tests/x", Pkg: "./z"}, {Module: ".", Pkg: "./internal/b"}}
	nested.tagged["internal/a"] = []string{"TestA", "TestB", "TestC"}
	nested.tagged["tests/x/z"] = []string{"TestP", "TestQ"}
	targets := split("plan/targets", 3, parityRows{"internal/providersync", 500, nil}, parityRows{"internal/workerservice", 90, nil}, parityRows{"internal/a", 50, nil}, parityRows{"internal/b", 40, nil}, parityRows{"internal/p", 60, []string{"split-by-test\t2"}})
	targets.tagged["internal/p"] = []string{"TestP", "TestQ", "TestR"}
	plans = append(plans, measured, hooked, tenParts, nested, targets)
	for _, x := range plans {
		cases = append(cases, x, x.asFile())
	}
	selections := [][2]string{
		{"NONE", "NONE\n"}, {"NONE without a newline", "NONE"}, {"FULL", "FULL 1 reason\n"}, {"AFFECTED 0", "AFFECTED 0\n"}, {"AFFECTED 1", "AFFECTED 1\ninternal/a\n"},
		{"AFFECTED a target", "AFFECTED 1\ninternal/providersync\n"}, {"AFFECTED a split package", "AFFECTED 1\ninternal/p\n"},
		{"AFFECTED a target and a package", "AFFECTED 2\ninternal/workerservice\ninternal/b\n"}, {"AFFECTED with a leading zero", "AFFECTED 01\ninternal/a\n"},
		{"AFFECTED with blank rows", "AFFECTED 2\n\ninternal/b\n\ninternal/a\n"},
	}
	for _, s := range selections {
		cases = append(cases, targets.with("selection "+s[0], func(x *parityCase) { x.selection = paritySel(s[1]) }))
	}
	return cases
}

func parityScriptText(t *testing.T) string {
	t.Helper()
	return readFile(t, filepath.Join(moduleRoot(t), "ci", "check_go.sh"))
}

// parityFixedScript is the part of the bash every case shares: the declarations and the functions cut out of text.
func parityFixedScript(t *testing.T, text string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString("set -euo pipefail\n")
	for _, line := range parityDeclarations.FindAllString(text, -1) {
		b.WriteString(line + "\n")
	}
	for _, name := range parityFunctions {
		body := regexp.MustCompile("(?ms)^" + regexp.QuoteMeta(name) + "\\(\\) \\{\n.*?^\\}\n").FindString(text)
		if body == "" {
			t.Fatalf("ci/check_go.sh defines no %s()", name)
		}
		b.WriteString(body)
	}
	b.WriteString(parityStubs)
	return b.String()
}

func shellWords(words []string) string {
	quoted := make([]string, len(words))
	for i, w := range words {
		quoted[i] = "'" + w + "'"
	}
	return strings.Join(quoted, " ")
}

func (c parityCase) driver() string {
	var modules, pkgs []string
	for _, p := range c.pkgs {
		modules = append(modules, p.Module)
		pkgs = append(pkgs, p.Pkg)
	}
	var b strings.Builder
	b.WriteString("check_integration_coverage() {\n\tdeclare -ga INTEGRATION_PACKAGE_MODULES=(" + shellWords(modules) + ")\n\tdeclare -ga INTEGRATION_PACKAGES=(" + shellWords(pkgs) + ")\n}\n")
	for _, k := range c.denied {
		b.WriteString("INTEGRATION_DENYLIST['" + k + "']='denied for the cell'\n")
	}
	b.WriteString("plan_integration_shards\n")
	for target, prefix := range parityTargetPrefixes {
		b.WriteString(prefix + "_TEST_SHARD_COUNT=" + strconv.Itoa(c.counts[target]) + "\n")
	}
	b.WriteString("emit_integration_shard_matrix\n")
	return b.String()
}

func parityPut(path, text string) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		panic(err)
	}
}

// prepare writes what both sides read in dir: the manifest, the selection and the names of each package's files.
func (c parityCase) prepare(dir string) parityPaths {
	p := parityPaths{manifest: filepath.Join(dir, "no-manifest"), selection: filepath.Join(dir, "selection"), gho: filepath.Join(dir, "github-output"), names: filepath.Join(dir, "names.tsv"), state: filepath.Join(dir, "state.tsv")}
	switch {
	case c.dir != nil:
		p.manifest = filepath.Join(dir, "manifest")
		if err := os.MkdirAll(p.manifest, 0o755); err != nil {
			panic(err)
		}
		for name, body := range c.dir {
			parityPut(filepath.Join(p.manifest, name), body)
		}
	case c.text != "":
		p.manifest = filepath.Join(dir, "manifest.tsv")
		parityPut(p.manifest, c.text)
	}
	if c.selection != nil {
		parityPut(p.selection, *c.selection)
	}
	files := func(suffix string, names map[string][]string) {
		for key, list := range names {
			parityPut(filepath.Join(dir, "names", strings.ReplaceAll(key, "/", "__")+suffix), strings.Join(list, "\n")+"\n")
		}
	}
	files(".tagged", c.tagged)
	files(".untagged", c.untagged)
	for key := range c.hook {
		parityPut(filepath.Join(dir, "names", strings.ReplaceAll(key, "/", "__")+".hook"), "")
	}
	return p
}

func parityOld(fixed string, c parityCase, dir string, p parityPaths) parityResult {
	script := filepath.Join(dir, "old.sh")
	parityPut(script, fixed+c.driver())
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "TMPDIR=" + dir, "LC_ALL=C", "CELL_DIR=" + dir, "DEV_HEALTH_GO_INTEGRATION_SHARD_MANIFEST=" + p.manifest, "GITHUB_OUTPUT=" + p.gho}
	if c.isolated != "" {
		env = append(env, "DEV_HEALTH_GO_INTEGRATION_ISOLATED_KEYS="+c.isolated)
	}
	if c.selection != nil || c.missing {
		env = append(env, "INTEGRATION_AFFECTED_FILE="+p.selection)
	}
	cmd := exec.Command("bash", script)
	cmd.Dir = dir
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	res := parityResult{}
	var exit *exec.ExitError
	if err := cmd.Run(); errors.As(err, &exit) {
		res.code = exit.ExitCode()
	} else if err != nil {
		panic(err)
	}
	res.stdout, res.stderr = stdout.String(), stderr.String()
	if b, err := os.ReadFile(p.gho); err == nil {
		res.gho = string(b)
	}
	return res
}

func parityNew(c parityCase, p parityPaths, targets map[string]string, isolated string) parityResult {
	call := func(stdin string, args ...string) (string, string, int) {
		var stdout, stderr bytes.Buffer
		code := run(args, strings.NewReader(stdin), &stdout, &stderr)
		return stdout.String(), stderr.String(), code
	}
	flags := []string{"-manifest", p.manifest, "-isolated", " " + isolated + " ", "-deny", strings.Join(c.denied, " ")}
	for _, target := range shardplan.IntegrationTargets {
		flags = append(flags, "-target", target+"="+targets[target])
	}
	var stdin strings.Builder
	for _, pkg := range c.pkgs {
		stdin.WriteString(pkg.Module + "\t" + pkg.Pkg + "\n")
	}
	listed, stderr, code := call(stdin.String(), append([]string{"integration-check"}, flags...)...)
	if code != 0 {
		return parityResult{stderr: stderr, code: code}
	}
	var records strings.Builder
	for _, line := range strings.Split(strings.TrimSuffix(listed, "\n"), "\n") {
		f := strings.Split(line, "\t")
		if len(f) != 3 {
			continue
		}
		names := slices.Clone(c.tagged[f[2]])
		if c.hook[f[2]] {
			names = append(names, c.untagged[f[2]]...)
		}
		for _, n := range names {
			records.WriteString(f[2] + "\t" + n + "\n")
		}
	}
	parityPut(p.names, records.String())
	planOut, stderr, code := call(stdin.String(), append(append([]string{"integration-plan"}, flags...), "-names", p.names, "-state", p.state)...)
	if code != 0 {
		return parityResult{stdout: planOut, stderr: stderr, code: code}
	}
	args := []string{"integration-matrix", "-state", p.state, "-github-output", p.gho}
	for _, target := range shardplan.IntegrationTargets {
		args = append(args, "-split", target+"="+strconv.Itoa(c.counts[target]))
	}
	if c.selection != nil || c.missing {
		args = append(args, "-selection", p.selection)
	}
	matrixOut, stderr, code := call("", args...)
	res := parityResult{stdout: planOut + matrixOut, stderr: stderr, code: code}
	if b, err := os.ReadFile(p.gho); err == nil {
		res.gho = string(b)
	}
	return res
}

// parityRun runs every case on both sides and returns what differs and what a case itself expected but did not get.
func parityRun(t *testing.T, mutate func(string) string, cases []parityCase) ([]string, []string) {
	t.Helper()
	text := parityScriptText(t)
	fixed := mutate(parityFixedScript(t, text))
	targets := map[string]string{}
	for target, prefix := range parityTargetPrefixes {
		m := regexp.MustCompile("(?m)^" + prefix + `_INTEGRATION_PACKAGE_KEY="(.*)"$`).FindStringSubmatch(text)
		if m == nil {
			t.Fatalf("ci/check_go.sh sets no %s_INTEGRATION_PACKAGE_KEY", prefix)
		}
		targets[target] = m[1]
	}
	def := parityDefaultIsolated.FindStringSubmatch(text)
	if def == nil {
		t.Fatal("ci/check_go.sh sets no INTEGRATION_ISOLATED_PACKAGE_KEYS from DEV_HEALTH_GO_INTEGRATION_ISOLATED_KEYS")
	}
	var diffs, unmet []string
	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, 6)
	for _, c := range cases {
		dir := t.TempDir()
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			p := c.prepare(dir)
			old := parityOld(fixed, c, dir, p)
			isolated := c.isolated
			if isolated == "" {
				isolated = def[1]
			}
			p.gho += "-new"
			got := parityNew(c, p, targets, isolated)
			var found, missed []string
			for _, f := range []struct {
				field string
				a, b  string
			}{{"stdout", old.stdout, got.stdout}, {"stderr", old.stderr, got.stderr}, {"exit code", strconv.Itoa(old.code), strconv.Itoa(got.code)}, {"GITHUB_OUTPUT", old.gho, got.gho}} {
				if f.a != f.b {
					found = append(found, c.name+": "+f.field+" differs\n  bash: "+strconv.Quote(f.a)+"\n  verbs: "+strconv.Quote(f.b))
				}
			}
			if got.code != c.code {
				missed = append(missed, c.name+": exit "+strconv.Itoa(got.code)+", want "+strconv.Itoa(c.code)+"; stderr "+strconv.Quote(got.stderr))
			} else if !strings.Contains(got.stderr, c.msg) {
				missed = append(missed, c.name+": stderr "+strconv.Quote(got.stderr)+" lacks "+strconv.Quote(c.msg))
			}
			mu.Lock()
			diffs = append(diffs, found...)
			unmet = append(unmet, missed...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	sort.Strings(diffs)
	sort.Strings(unmet)
	return diffs, unmet
}

func TestIntegrationVerbsMatchTheBashFunctions(t *testing.T) {
	start := time.Now()
	cases := append(parityRealCases(t), parityCases()...)
	diffs, unmet := parityRun(t, func(s string) string { return s }, cases)
	refused := 0
	for _, c := range cases {
		if c.code != 0 {
			refused++
		}
	}
	for _, d := range diffs {
		t.Error(d)
	}
	for _, u := range unmet {
		t.Error(u)
	}
	t.Logf("%d cases (%d refusals, %d plans) compared on stdout, stderr, exit code and GITHUB_OUTPUT in %s", len(cases), refused, len(cases)-refused, time.Since(start).Round(time.Millisecond))
}

// The control: a planted difference in the bash side (the lightest-shard test turned from < to <=) must show in the real plan
// and in two small ones.
func TestIntegrationParityCellSeesAPlantedDifference(t *testing.T) {
	var cases []parityCase
	for _, c := range append(parityRealCases(t), parityCases()...) {
		if c.name == "real/no selection" || c.name == "plan/equal weights" || c.name == "plan/split measured" {
			cases = append(cases, c)
		}
	}
	if len(cases) != 3 {
		t.Fatalf("the control runs %d cases, want 3", len(cases))
	}
	planted := func(s string) string {
		out := strings.ReplaceAll(s, `-lt "${selected_total}"`, `-le "${selected_total}"`)
		if out == s {
			t.Fatal("the planted edit changed nothing in the bash text")
		}
		return out
	}
	diffs, _ := parityRun(t, planted, cases)
	if len(diffs) == 0 {
		t.Fatal("the parity cell saw no difference with the lightest-shard test planted wrong in the bash")
	}
	t.Logf("the planted difference showed in %d fields; first: %.200s", len(diffs), diffs[0])
}
