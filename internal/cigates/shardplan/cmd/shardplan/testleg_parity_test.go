package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// The test-leg parity cells (CHAOS-15234 PR1): check_test_shard_plan, the row selection of test_shard_split_names and the awk
// call of check_test_shard_unweighted_guard, cut out of ci/check_go.sh and run under bash with a fake go and a stand-in planner
// that runs shardplan plan through this test binary (TestMain, SHARDPLAN_CELL_VERB=1; the engine PR2a proved equal to
// ci/go_race_shard.awk), against the verbs test-plan, test-split-rows and test-unweighted-slow run in this process. PR2 moves
// ci/check_go.sh onto the verbs and deletes these cells with the bash.

const (
	testLegCount      = 13
	testLegNestedDir  = "tests/compatibility/river/nminus1"
	testLegFreshLabel = "ci/security_fresh_packages.txt"
)

var testLegFunctions = []string{
	"die", "test_leg_listed", "module_go", "load_quality_selection", "quality_selected", "quality_filter", "check_test_shard_args",
	"check_test_shard_plan", "test_shard_split_names",
}

var testLegSettings = []string{
	"GO_ENV_OFF", "SERIAL_HEAVY_TEST_PACKAGE", "QUALITY_FILTER_ACTIVE", "GO_TEST_WEIGHTS", "GO_TEST_PINS", "GO_TEST_SPLITS",
	"GO_TEST_SPLIT_WEIGHTS", "GO_TEST_APART",
}

// testLegStubs: the planner build is the stand-in, the security list is the cell's set, and a split part's names are its part
// and parts, so test_shard_split_names prints the rows it selected as "package<TAB>key<TAB>part<TAB>parts".
const testLegStubs = `
shardplan_bin() { SHARDPLAN_BIN="${CELL_PLANNER}"; printf '%s\n' "${SHARDPLAN_BIN}"; }
SECURITY_FRESH_FILE="${ROOT}/ci/security_fresh_packages.txt"
security_fresh_load() { SECURITY_FRESH_SET="$(cat "${CELL_FRESH}")"; }
test_split_cut_names() { printf '%s\t%s\n' "$5" "$6"; }
`

// testLegDriver runs the plan of shard CELL_SHARD, then the split rows of each module and the guard on each planted log.
const testLegDriver = `
set +e
O="${CELL_OUT}"
( set -e; check_test_shard_plan "${CELL_SHARD}" 13 ) >"${O}/plan.out" 2>"${O}/plan.err"
printf '%s' "$?" >"${O}/plan.rc"
if [ "$(cat "${O}/plan.rc")" = 0 ]; then
	plan="$(cat "${O}/plan.out")"
	i=0
	for m in "${MODULE_DIRS[@]}"; do
		( set -e; test_shard_split_names "${plan}" "${m}" ) >"${O}/split-${i}.out" 2>"${O}/split-${i}.err"
		printf '%s' "$?" >"${O}/split-${i}.rc"
		i=$((i + 1))
	done
	for log in "${O}"/guard-*.log; do
		[ -e "${log}" ] || continue
		c="${log%.log}"
		(
			set -e
			fail="$(cat "${c}.fail")"
			if [ -n "${fail}" ]; then DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS="${fail}"; fi
			cell_guard "${plan}" "${log}" "$(cat "${c}.partial")"
		) >"${c}.out" 2>"${c}.err"
		printf '%s' "$?" >"${c}.rc"
	done
fi
`

// testLegPlanner is the stand-in for the built planner: shardplan plan, run by this test binary as the built planner runs it.
const testLegPlanner = `#!/usr/bin/env bash
set -u
[ "$1" = plan ] || exit 2
SHARDPLAN_CELL_VERB=1 exec "${CELL_SELF}" "$@"
`

// testLegGo answers go list -m and go list ./... of the root module from CELL_LIST and of the nested module with its path.
const testLegGo = `#!/usr/bin/env bash
mod="${CELL_NESTED_MOD}"
list=""
if [ "${PWD}" = "${CELL_ROOT}" ]; then mod="${CELL_MOD}"; list="${CELL_LIST}"; fi
case "$1 $2" in
	"list -m") printf '%s\n' "${mod}" ;;
	"list -mod=readonly") if [ -n "${list}" ]; then cat "${list}"; else printf '%s\n' "${mod}"; fi ;;
	*) exit 3 ;;
esac
`

var testLegGuardCall = regexp.MustCompile("(?m)^  out=\"\\$\\(awk [^\n]*\n[^\n]*\\|\\| rc=\\$\\?$")

// testLegInputs are the tables at HEAD (each read here, so go test keys a cached result on them) and the bash text.
type testLegInputs struct {
	root   string
	self   string
	script string
	serial string
	tables map[string]string
}

func newTestLegInputs(t *testing.T) testLegInputs {
	t.Helper()
	root := moduleRoot(t)
	text := readFile(t, filepath.Join(root, "ci", "check_go.sh"))
	readFile(t, filepath.Join(root, "ci", "go_test_unweighted_slow.awk"))
	tables := map[string]string{
		"weights": filepath.Join(root, "ci", "go_test_weights.tsv"),
		"pin":     filepath.Join(root, "ci", "go_test_pins.tsv"),
		"splits":  filepath.Join(root, "ci", "go_test_splits.tsv"),
		"tests":   filepath.Join(root, "ci", "go_test_split_weights.tsv"),
		"tapart":  filepath.Join(root, "ci", "go_test_apart.tsv"),
	}
	for _, path := range tables {
		readFile(t, path)
	}
	var b strings.Builder
	b.WriteString("set -euo pipefail\nROOT=\"${CELL_ROOT}\"\nMODULE_DIRS=(. " + testLegNestedDir + ")\ndeclare -A QUALITY_KEYS=()\n")
	serial := ""
	for _, name := range testLegSettings {
		line := regexp.MustCompile("(?m)^" + regexp.QuoteMeta(name) + "=.*$").FindString(text)
		if line == "" {
			t.Fatalf("ci/check_go.sh sets no %s on a line of its own", name)
		}
		if name == "SERIAL_HEAVY_TEST_PACKAGE" {
			serial = strings.Trim(strings.TrimPrefix(line, name+"="), "\"")
		}
		b.WriteString(line + "\n")
	}
	for _, name := range append(testLegFunctions, "check_test_shard_unweighted_guard") {
		body := regexp.MustCompile("(?ms)^" + regexp.QuoteMeta(name) + "\\(\\) \\{\n.*?^\\}\n").FindString(text)
		if body == "" {
			t.Fatalf("ci/check_go.sh defines no %s()", name)
		}
		if name != "check_test_shard_unweighted_guard" {
			b.WriteString(body)
			continue
		}
		call := testLegGuardCall.FindString(body)
		if call == "" {
			t.Fatal("check_test_shard_unweighted_guard has no out=\"$(awk ... -f ...go_test_unweighted_slow.awk ...)\" || rc=$? call")
		}
		b.WriteString("cell_guard() {\n  local plan=\"$1\" log=\"$2\" partial=\"$3\" out rc=0\n" + call + "\n  printf '%s' \"${out}\"\n  return \"${rc}\"\n}\n")
	}
	b.WriteString(testLegStubs + testLegDriver)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return testLegInputs{root: root, self: self, script: b.String(), serial: serial, tables: tables}
}

// testLegVariant is one package list and its settings: the shards it plans, a weights file in place of HEAD's, the keys of
// an AFFECTED go-quality selection (nil: FULL) and the import paths of the security -count=1 set.
type testLegVariant struct {
	label    string
	keys     []string
	shards   []int
	weights  string
	selected []string
	fresh    []string
}

type testLegCase struct {
	variant testLegVariant
	shard   int
}

// testLegStats counts what the compared cases did, so a comparison that stopped exercising a path fails.
type testLegStats struct {
	cases, plans, emptyPlans, zeroRefusals, planRefusals, splitRows, freshRefusals, guards, guardFails, guardRefusals, guardWarns int
}

func (s *testLegStats) add(o testLegStats) {
	s.cases += o.cases
	s.plans += o.plans
	s.emptyPlans += o.emptyPlans
	s.zeroRefusals += o.zeroRefusals
	s.planRefusals += o.planRefusals
	s.splitRows += o.splitRows
	s.freshRefusals += o.freshRefusals
	s.guards += o.guards
	s.guardFails += o.guardFails
	s.guardRefusals += o.guardRefusals
	s.guardWarns += o.guardWarns
}

type guardCase struct {
	name    string
	log     string
	partial string
	fail    string
}

// plantedLogs are the guard's logs for a plan: whole and fast, a warn, fails (one with a coverage field, a FAIL line, a
// warn then a fail, a weighted package far over), a nested-module package over each threshold, truncated by 3 and by 7
// packages, partial, no summary line, and a fail threshold below the warn threshold.
func plantedLogs(plan string, weighted map[string]bool) []guardCase {
	var pkgs, unweighted, nested, heavy []string
	seen := map[string]bool{}
	for _, line := range strings.Split(plan, "\n") {
		f := strings.Split(line, "\t")
		if len(f) < 3 || seen[f[1]] {
			continue
		}
		seen[f[1]] = true
		pkgs = append(pkgs, f[1])
		switch {
		case f[0] != ".":
			nested = append(nested, f[1])
		case weighted[f[2]]:
			heavy = append(heavy, f[1])
		default:
			unweighted = append(unweighted, f[1])
		}
	}
	whole := func(skip int) []string {
		var out []string
		for i, p := range pkgs[min(skip, len(pkgs)):] {
			switch i {
			case 0:
				out = append(out, "\t"+p+"\t\tcoverage: 0.0% of statements")
			case 1:
				out = append(out, "?   \t"+p+"\t[no test files]")
			default:
				out = append(out, "ok  \t"+p+"\t0.10s")
			}
		}
		return out
	}
	text := func(lines ...[]string) string {
		var all []string
		for _, l := range lines {
			all = append(all, l...)
		}
		return strings.Join(all, "\n") + "\n"
	}
	cases := []guardCase{
		{name: "whole", log: text(whole(0))},
		{name: "no-summary", log: "=== RUN   TestX\n--- PASS: TestX (0.00s)\nPASS\n"},
		{name: "bad-fail-threshold", log: text(whole(0)), fail: "29"},
	}
	if len(unweighted) >= 3 {
		u := unweighted
		cases = append(cases,
			guardCase{name: "warn", log: text(whole(0), []string{"ok  \t" + u[0] + "\t31.24s"})},
			guardCase{name: "fail", log: text([]string{"ok  \t" + u[0] + "\t46.6s\tcoverage: 12.0% of statements", "FAIL\t" + u[1] + "\t45s", "ok  \t" + u[2] + "\t30s", "FAIL\t" + u[2] + "\t59.5s"}, whole(0))},
			guardCase{name: "partial", log: text([]string{"FAIL\t" + u[1] + "\t47s"}, whole(3)), partial: "partial"},
		)
	}
	if len(heavy) > 0 {
		cases = append(cases, guardCase{name: "weighted", log: text(whole(0), []string{"ok  \t" + heavy[0] + "\t300.0s"})})
	}
	if len(nested) > 0 {
		cases = append(cases,
			guardCase{name: "nested-fail", log: text(whole(0), []string{"ok  \t" + nested[0] + "\t50.4s"})},
			guardCase{name: "nested-warn", log: text(whole(0), []string{"ok  \t" + nested[0] + "\t33s"})},
		)
	}
	if len(pkgs) >= 4 {
		cases = append(cases, guardCase{name: "truncated", log: text(whole(3))})
	}
	if len(pkgs) >= 9 {
		cases = append(cases, guardCase{name: "truncated-many", log: text(whole(7))})
	}
	return cases
}

// missingLine is the guard's line for a truncated log. The one known difference (named, allowed): the awk lists the missing
// packages in its for-in order, which the awks do not fix, and the verb sorts them; the line is compared as a sorted set,
// and past five names (", ...") only the count of names.
var missingLine = regexp.MustCompile("(?m)^(go_test_unweighted_slow: the go test log has no summary line for [0-9]+ of [0-9]+ package\\(s\\) of the plan \\(truncated log\\?\\): )(.*)$")

func normalizeMissing(s string) string {
	return missingLine.ReplaceAllStringFunc(s, func(line string) string {
		m := missingLine.FindStringSubmatch(line)
		names, more := strings.CutSuffix(m[2], ", ...")
		list := strings.Split(names, ", ")
		if more {
			return m[1] + strconv.Itoa(len(list)) + " names, ..."
		}
		sort.Strings(list)
		return m[1] + strings.Join(list, ", ")
	})
}

func verbOut(args []string, stdin string) (string, string, int) {
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return stdout.String(), stderr.String(), code
}

func sameOut(what, bs, be string, brc int, vs, ve string, vrc int) string {
	switch {
	case brc != vrc:
		return fmt.Sprintf("%s: exit %d (bash) vs %d (verb); bash stderr %q, verb stderr %q", what, brc, vrc, be, ve)
	case bs != vs:
		return fmt.Sprintf("%s: stdout differs:\nbash %q\nverb %q", what, bs, vs)
	case be != ve:
		return fmt.Sprintf("%s: stderr differs:\nbash %q\nverb %q", what, be, ve)
	}
	return ""
}

func testLegWrite(t *testing.T, path, text string, mode os.FileMode) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

// compare runs each case through the bash and through the verbs (mutate, when set, edits the verbs' argv: the planted
// controls) and returns every difference.
func (in testLegInputs) compare(t *testing.T, cases []testLegCase, mutate func([]string) []string) ([]string, testLegStats) {
	t.Helper()
	base := t.TempDir()
	bin := filepath.Join(base, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	testLegWrite(t, filepath.Join(bin, "go"), testLegGo, 0o755)
	planner := testLegWrite(t, filepath.Join(bin, "shardplan"), testLegPlanner, 0o755)
	script := testLegWrite(t, filepath.Join(base, "cell.sh"), in.script, 0o644)
	weightedOf := map[string]map[string]bool{}
	for _, c := range cases {
		w := c.variant.weights
		if w == "" {
			w = in.tables["weights"]
		}
		if weightedOf[w] == nil {
			weightedOf[w] = map[string]bool{}
			for _, line := range strings.Split(readFile(t, w), "\n") {
				if k, _, ok := strings.Cut(line, "\t"); ok && !strings.HasPrefix(strings.TrimLeft(k, " "), "#") {
					weightedOf[w][k] = true
				}
			}
		}
	}
	verb := func(args []string, stdin string) (string, string, int) {
		if mutate != nil {
			args = mutate(append([]string{}, args...))
		}
		return verbOut(args, stdin)
	}
	diffs := make([][]string, len(cases))
	stats := make([]testLegStats, len(cases))
	errs := make([]error, len(cases))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < runtime.NumCPU(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				diffs[i], stats[i], errs[i] = in.compareCase(cases[i], filepath.Join(base, strconv.Itoa(i)), bin, planner, script, weightedOf, verb)
			}
		}()
	}
	for i := range cases {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	var all []string
	var total testLegStats
	for i := range cases {
		if errs[i] != nil {
			t.Fatalf("%s shard %d: %v", cases[i].variant.label, cases[i].shard, errs[i])
		}
		all = append(all, diffs[i]...)
		total.add(stats[i])
	}
	return all, total
}

func (in testLegInputs) compareCase(c testLegCase, dir, bin, planner, script string, weightedOf map[string]map[string]bool,
	verb func([]string, string) (string, string, int)) ([]string, testLegStats, error) {
	var st testLegStats
	st.cases = 1
	v := c.variant
	name := fmt.Sprintf("%s shard %d/%d", v.label, c.shard, testLegCount)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, st, err
	}
	write := func(file, text string) (string, error) {
		path := filepath.Join(dir, file)
		return path, os.WriteFile(path, []byte(text), 0o644)
	}
	weights := v.weights
	if weights == "" {
		weights = in.tables["weights"]
	}
	paths := make([]string, 0, len(v.keys))
	for _, k := range v.keys {
		paths = append(paths, repoModule+"/"+k)
	}
	sort.Strings(paths)
	selected := map[string]bool{}
	for _, k := range v.selected {
		selected[k] = true
	}
	nestedMod := repoModule + "/" + testLegNestedDir
	frame := "#module\t.\t" + repoModule + "\n"
	for _, p := range paths {
		if v.selected == nil || selected[strings.TrimPrefix(p, repoModule+"/")] {
			frame += p + "\n"
		}
	}
	frame += "#module\t" + testLegNestedDir + "\t" + nestedMod + "\n"
	if v.selected == nil {
		frame += nestedMod + "\n"
	}
	filtered := "0"
	env := []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "LC_ALL=C", "HOME=" + dir, "TMPDIR=" + dir,
		"CELL_ROOT=" + in.root, "CELL_SELF=" + in.self, "CELL_MOD=" + repoModule, "CELL_NESTED_MOD=" + nestedMod, "CELL_PLANNER=" + planner,
		"CELL_OUT=" + dir, "CELL_SHARD=" + strconv.Itoa(c.shard), "GO_TEST_WEIGHTS=" + weights,
	}
	list, err := write("list.txt", lineText(paths))
	if err != nil {
		return nil, st, err
	}
	fresh, err := write("fresh.txt", lineText(v.fresh))
	if err != nil {
		return nil, st, err
	}
	env = append(env, "CELL_LIST="+list, "CELL_FRESH="+fresh)
	if v.selected != nil {
		sel, err := write("selection.txt", fmt.Sprintf("AFFECTED %d\n%s", len(v.selected), lineText(v.selected)))
		if err != nil {
			return nil, st, err
		}
		env = append(env, "GO_QUALITY_SELECTION_FILE="+sel)
		filtered = "1"
	}
	planArgs := []string{
		"test-plan", "-shard", strconv.Itoa(c.shard), "-count", strconv.Itoa(testLegCount), "-weights", weights,
		"-pin", in.tables["pin"], "-splits", in.tables["splits"], "-tests", in.tables["tests"], "-tapart", in.tables["tapart"],
		"-serial", in.serial, "-filtered", filtered,
	}
	ns, ne, nrc := verb(planArgs, frame)
	var guards []guardCase
	if nrc == 0 {
		guards = plantedLogs(ns, weightedOf[weights])
		for i, g := range guards {
			for ext, text := range map[string]string{".log": g.log, ".partial": g.partial, ".fail": g.fail} {
				if _, err := write(fmt.Sprintf("guard-%02d%s", i, ext), text); err != nil {
					return nil, st, err
				}
			}
		}
	}
	cmd := exec.Command("bash", script)
	cmd.Dir = in.root
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, st, fmt.Errorf("the bash driver: %v: %s", err, out)
	}
	var diffs []string
	note := func(d string) {
		if d != "" {
			diffs = append(diffs, name+" "+d)
		}
	}
	ps, pe, prc, err := readOutErr(dir, "plan")
	if err != nil {
		return nil, st, err
	}
	note(sameOut("test-plan", ps, pe, prc, ns, ne, nrc))
	switch {
	case prc != 0 && strings.Contains(pe, "selected zero packages"):
		st.zeroRefusals++
	case prc != 0:
		st.planRefusals++
	case ns == "":
		st.emptyPlans++
	default:
		st.plans++
	}
	if prc != 0 || nrc != 0 {
		return diffs, st, nil
	}
	plan := strings.TrimRight(ns, "\n") + "\n"
	for i, m := range []string{".", testLegNestedDir} {
		bs, be, brc, err := readOutErr(dir, "split-"+strconv.Itoa(i))
		if err != nil {
			return nil, st, err
		}
		vs, ve, vrc := verb([]string{"test-split-rows", "-module", m, "-fresh", fresh, "-freshlabel", testLegFreshLabel}, plan)
		note(sameOut("test-split-rows "+m, bs, be, brc, vs, ve, vrc))
		st.splitRows += strings.Count(bs, "\n")
		if brc != 0 {
			st.freshRefusals++
		}
	}
	planFile, err := write("plan.txt", plan)
	if err != nil {
		return nil, st, err
	}
	for i, g := range guards {
		gs, ge, grc, err := readOutErr(dir, fmt.Sprintf("guard-%02d", i))
		if err != nil {
			return nil, st, err
		}
		fail := g.fail
		if fail == "" {
			fail = "45"
		}
		partial := ""
		if g.partial != "" {
			partial = "1"
		}
		vs, ve, vrc := verb([]string{"test-unweighted-slow", "-weights", weights, "-thresh", "30", "-failthresh", fail,
			"-label", strings.TrimPrefix(weights, in.root+"/"), "-partial", partial, planFile, filepath.Join(dir, fmt.Sprintf("guard-%02d.log", i))}, "")
		// The bash reads the awk's output (stderr merged) through out="$(...)", which drops the trailing newlines.
		merged := strings.TrimRight(vs+ve, "\n")
		note(sameOut("test-unweighted-slow "+g.name, normalizeMissing(gs), ge, grc, normalizeMissing(merged), "", vrc))
		st.guards++
		switch grc {
		case 1:
			st.guardFails++
		case 2:
			st.guardRefusals++
		}
		if strings.Contains(gs, "-warning: ") {
			st.guardWarns++
		}
	}
	return diffs, st, nil
}

func readOutErr(dir, name string) (string, string, int, error) {
	var text [3]string
	for i, ext := range []string{".out", ".err", ".rc"} {
		b, err := os.ReadFile(filepath.Join(dir, name+ext))
		if err != nil {
			return "", "", 0, err
		}
		text[i] = string(b)
	}
	rc, err := strconv.Atoi(text[2])
	return text[0], text[1], rc, err
}

// testLegVariants: the five recorded main lists (FULL, empty security set), then one list filtered to three packages, a list
// of three packages (shards that select nothing), the security set holding a split package, and a weights file with a hand
// part row the planner refuses.
func (in testLegInputs) testLegVariants(t *testing.T) []testLegCase {
	t.Helper()
	lists := recordedLists(t)
	var labels []string
	for label := range lists {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	all := make([]int, testLegCount)
	for i := range all {
		all[i] = i + 1
	}
	var variants []testLegVariant
	for _, label := range labels {
		variants = append(variants, testLegVariant{label: label, keys: lists[label], shards: all})
	}
	one := lists["main-b5b4b8b0836e"]
	bad := filepath.Join(t.TempDir(), "go_test_weights.tsv")
	testLegWrite(t, bad, readFile(t, in.tables["weights"])+"internal/cigates/testshard#1\t5\n", 0o644)
	variants = append(variants,
		testLegVariant{label: "filtered", keys: one, shards: all, selected: []string{"cmd/cigate", "internal/cigates/shardplan", "internal/cigates/testshard"}},
		testLegVariant{label: "three-packages", keys: []string{"cmd/cigate", "internal/cigates/testshard", "internal/gqlgenguard"}, shards: all},
		testLegVariant{label: "fresh-split", keys: one, shards: all, fresh: []string{repoModule + "/internal/auth", repoModule + "/internal/cigates/testshard"}},
		testLegVariant{label: "hand-part-row", keys: one, shards: []int{1}, weights: bad},
	)
	var cases []testLegCase
	for _, v := range variants {
		for _, k := range v.shards {
			cases = append(cases, testLegCase{variant: v, shard: k})
		}
	}
	return cases
}

// TestTestLegVerbsMatchTheBashOnRecordedMainLists: test-plan, test-split-rows and test-unweighted-slow print what the bash
// they replace prints (stdout, stderr and exit code, byte for byte but the one named difference of normalizeMissing), on the
// five recorded main lists for shards 1..13 and on the planted lists, logs and tables.
func TestTestLegVerbsMatchTheBashOnRecordedMainLists(t *testing.T) {
	in := newTestLegInputs(t)
	cases := in.testLegVariants(t)
	diffs, st := in.compare(t, cases, nil)
	for _, d := range diffs {
		t.Error(d)
	}
	if st.plans < 70 || st.emptyPlans == 0 || st.zeroRefusals == 0 || st.planRefusals == 0 || st.freshRefusals == 0 || st.splitRows < 100 ||
		st.guards < 600 || st.guardFails == 0 || st.guardRefusals == 0 || st.guardWarns == 0 {
		t.Errorf("the comparison no longer reaches every path: %+v", st)
	}
	t.Logf("%d cases, bash and verbs agree on every one: %+v", len(cases), st)
}

// The planted control: the same cases with the verbs given other split weights (-tests of the auth race legs) and a fail
// threshold of 46 for the 45 the bash reads are differences the comparison sees.
func TestTestLegParitySeesAPlantedDifference(t *testing.T) {
	in := newTestLegInputs(t)
	var cases []testLegCase
	for _, c := range in.testLegVariants(t) {
		if c.variant.label == "main-b5b4b8b0836e" {
			cases = append(cases, c)
		}
	}
	other := filepath.Join(in.root, "ci", "auth_race_split_weights.tsv")
	plans, guards := 0, 0
	for _, mutate := range []func([]string) []string{
		func(args []string) []string {
			if args[0] == "test-plan" {
				args[slices.Index(args, "-tests")+1] = other
			}
			return args
		},
		func(args []string) []string {
			if args[0] == "test-unweighted-slow" && args[slices.Index(args, "-failthresh")+1] == "45" {
				args[slices.Index(args, "-failthresh")+1] = "46"
			}
			return args
		},
	} {
		diffs, _ := in.compare(t, cases, mutate)
		for _, d := range diffs {
			switch {
			case strings.Contains(d, " test-plan: "):
				plans++
			case strings.Contains(d, " test-unweighted-slow "):
				guards++
			}
		}
	}
	if plans == 0 || guards == 0 {
		t.Errorf("planted differences seen: %d in test-plan, %d in test-unweighted-slow; want both above zero", plans, guards)
	}
	t.Logf("planted differences seen: %d in test-plan, %d in test-unweighted-slow", plans, guards)
}
