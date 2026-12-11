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

// The split-package parity cells (CHAOS-15237 PR1): plan_providersync_test_shards, plan_split_test_shards and
// plan_all_split_test_shards with their loaders, cut out of ci/check_go.sh and run under bash with their discovery I/O stubbed
// (the go list and gotestfuncs results come from fixtures), against the verbs split-manifest and split-plan run in this
// process over the same tests. PR2 moves ci/check_go.sh onto the verbs and deletes these cells with the bash.

var splitFunctions = []string{
	"die", "go_run_name_ok", "go_test_name_ok", "split_test_runs_here", "split_plan_scope", "load_providersync_test_shard_manifest",
	"discover_providersync_tests", "load_providersync_measured_weights", "plan_providersync_test_shards",
	"load_split_test_shard_manifest", "discover_split_tests", "plan_split_test_shards", "plan_all_split_test_shards",
}

var splitSettings = []string{
	"PROVIDER_INTEGRATION_PACKAGE_KEY", "DAILY_INTEGRATION_PACKAGE_KEY", "WORKERSERVICE_INTEGRATION_PACKAGE_KEY",
	"QAPISERVER_INTEGRATION_PACKAGE_KEY", "REMAINING_INTEGRATION_PACKAGE_KEY", "DEV_HEALTH_GO_PROVIDER_TEST_SHARD_MANIFEST",
	"DEV_HEALTH_GO_PROVIDER_TEST_WEIGHTS", "DEV_HEALTH_GO_PROVIDER_SHARD_BUDGET", "DEV_HEALTH_GO_DAILY_TEST_SHARD_MANIFEST",
	"DEV_HEALTH_GO_WORKERSERVICE_TEST_SHARD_MANIFEST", "DEV_HEALTH_GO_QAPISERVER_TEST_SHARD_MANIFEST",
	"DEV_HEALTH_GO_REMAINING_TEST_SHARD_MANIFEST",
}

// splitStubs: a package's integration build lists plain_test.go and tag_test.go (tag_test.go integration-only), their
// top-level tests are the fixture's lists, and its tag-only hook is the fixture's; cell_assign prints the state the runners
// read as the assignment split-plan writes.
const splitStubs = `
integration_test_files() {
	declare -gA TEST_FILES_TAGGED=() TEST_FILE_TAG_ONLY=()
	TEST_FILES_TAGGED["$2"]="plain_test.go"$'\n'"tag_test.go"$'\n'
	TEST_FILE_TAG_ONLY["${ROOT}/${2#./}/tag_test.go"]=1
}
scan_listed_go_tests() {
	local k="${2#"${ROOT}/"}"
	k="${k//\//__}"
	declare -gA SCAN_TESTS=() SCAN_RUNS=() SCAN_HOOK=()
	SCAN_TESTS["$2/plain_test.go"]="$(cat "${CELL_IN}/${k}.plain")"$'\n'
	SCAN_TESTS["$2/tag_test.go"]="$(cat "${CELL_IN}/${k}.tag")"$'\n'
}
split_package_hook() { cat "${CELL_IN}/${1//\//__}.hook"; }
cell_assign() {
	local -n cell_names="$1_TEST_NAMES" cell_by="$1_TEST_SHARD_BY_NAME" cell_count="$1_TEST_SHARD_COUNT"
	local x
	printf '#shards\t%s\n' "${cell_count}"
	for x in "${cell_names[@]}"; do [ -z "${cell_by[${x}]+set}" ] || printf '%s\t%s\n' "${x}" "${cell_by[${x}]}"; done
}
`

// splitDriver plans each target of CELL_TARGETS in its own subshell, as a leg would, and keeps its state.
const splitDriver = `
set +e
O="${CELL_OUT}"
for t in ${CELL_TARGETS}; do
	case "${t}" in
		providersync) ( set -e; plan_providersync_test_shards; cell_assign PROVIDER >"${O}/${t}.assign" ) ;;
		all) ( set -e; plan_all_split_test_shards ) ;;
		*) ( set -e; plan_split_test_shards "${t}"; cell_assign "$(split_target_prefix "${t}")" >"${O}/${t}.assign" ) ;;
	esac >"${O}/${t}.out" 2>"${O}/${t}.err"
	printf '%s' "$?" >"${O}/${t}.rc"
done
`

// splitTargets are the targets: providersync and the four of SPLIT_TEST_TARGETS, with their prefix, package, manifest and the
// variable that names it.
var splitTargets = []struct{ name, prefix, pkg, manifest, env string }{
	{"providersync", "PROVIDER", "internal/providersync", "go_providersync_test_shards.tsv", "DEV_HEALTH_GO_PROVIDER_TEST_SHARD_MANIFEST"},
	{"daily", "DAILY", "internal/jobs/metrics/daily", "go_daily_test_shards.tsv", "DEV_HEALTH_GO_DAILY_TEST_SHARD_MANIFEST"},
	{"workerservice", "WORKERSERVICE", "internal/workerservice", "go_workerservice_test_shards.tsv", "DEV_HEALTH_GO_WORKERSERVICE_TEST_SHARD_MANIFEST"},
	{"queryapiserver", "QAPISERVER", "internal/queryapi/server", "go_queryapi_server_test_shards.tsv", "DEV_HEALTH_GO_QAPISERVER_TEST_SHARD_MANIFEST"},
	{"remaining", "REMAINING", "internal/jobs/metrics/remaining", "go_remaining_test_shards.tsv", "DEV_HEALTH_GO_REMAINING_TEST_SHARD_MANIFEST"},
}

// splitTests are a package's discovered top-level tests: untagged (plain), integration-tagged, and its tag-only hook.
type splitTests struct {
	plain, tagged []string
	hook          string
}

// splitVariant is one set of inputs: the targets planned, manifest and weights texts in place of HEAD's (missing: the file
// does not exist), the budget, and the tests of each package.
type splitVariant struct {
	label          string
	targets        []string
	manifests      map[string]string
	missing        map[string]bool
	weights        *string
	weightsMissing bool
	budget         string
	tests          map[string]splitTests
}

type splitInputs struct {
	root      string
	script    string
	manifests map[string]string
	weights   string
	tests     map[string]splitTests
}

func newSplitInputs(t *testing.T) splitInputs {
	t.Helper()
	root := moduleRoot(t)
	text := readFile(t, filepath.Join(root, "ci", "check_go.sh"))
	var b strings.Builder
	b.WriteString("set -euo pipefail\nROOT=\"${CELL_ROOT}\"\n")
	for _, name := range splitSettings {
		line := regexp.MustCompile("(?m)^" + regexp.QuoteMeta(name) + "=.*$").FindString(text)
		if line == "" {
			t.Fatalf("ci/check_go.sh sets no %s on a line of its own", name)
		}
		b.WriteString(line + "\n")
	}
	block := regexp.MustCompile("(?ms)^SPLIT_TEST_TARGETS=\\(.*?^PROVIDER_ORDINARY_TEST_WEIGHT=0\n").FindString(text)
	if !strings.Contains(block, "split_target_prefix() {") || !strings.Contains(block, "declare -ga") {
		t.Fatal("ci/check_go.sh has no SPLIT_TEST_TARGETS block from split_target_prefix to the PROVIDER_* declarations")
	}
	b.WriteString(block)
	for _, name := range splitFunctions {
		body := regexp.MustCompile("(?ms)^" + regexp.QuoteMeta(name) + "\\(\\) \\{\n.*?^\\}\n").FindString(text)
		if body == "" {
			t.Fatalf("ci/check_go.sh defines no %s()", name)
		}
		b.WriteString(body)
	}
	b.WriteString(splitStubs + splitDriver)
	in := splitInputs{root: root, script: b.String(), manifests: map[string]string{}, tests: map[string]splitTests{}}
	// Each manifest is read by its own literal path, so the path-filter census sees the exact ci files this cell reads.
	in.manifests["providersync"] = readFile(t, filepath.Join(root, "ci", "go_providersync_test_shards.tsv"))
	in.manifests["daily"] = readFile(t, filepath.Join(root, "ci", "go_daily_test_shards.tsv"))
	in.manifests["workerservice"] = readFile(t, filepath.Join(root, "ci", "go_workerservice_test_shards.tsv"))
	in.manifests["queryapiserver"] = readFile(t, filepath.Join(root, "ci", "go_queryapi_server_test_shards.tsv"))
	in.manifests["remaining"] = readFile(t, filepath.Join(root, "ci", "go_remaining_test_shards.tsv"))
	for _, tg := range splitTargets {
		if _, ok := in.manifests[tg.name]; !ok {
			t.Fatalf("target %s has no manifest read", tg.name)
		}
	}
	in.weights = readFile(t, filepath.Join(root, "ci", "go_providersync_test_weights.tsv"))
	var measured []string
	for _, line := range strings.Split(in.weights, "\n") {
		if name, _, ok := strings.Cut(line, "\t"); ok && !strings.HasPrefix(name, "#") {
			measured = append(measured, name)
		}
	}
	if len(measured) < 100 {
		t.Fatalf("ci/go_providersync_test_weights.tsv holds %d rows", len(measured))
	}
	// The sizes of HEAD's discovery (the integration-shard-plan of 3fe2226d): untagged and integration-tagged tests per package.
	names := newNameSource()
	in.tests["providersync"] = splitTests{plain: names.take(2932), tagged: append(measured, names.take(547-len(measured))...)}
	in.tests["daily"] = splitTests{plain: names.take(443), tagged: names.take(432)}
	in.tests["workerservice"] = splitTests{plain: names.take(394), tagged: names.take(112)}
	in.tests["queryapiserver"] = splitTests{plain: names.take(1027), tagged: names.take(133)}
	hook := "internal/jobs/metrics/remaining/dora_ordering_contract_integration_test.go init"
	in.tests["remaining"] = splitTests{plain: names.take(236), tagged: names.take(173), hook: hook}
	return in
}

// nameSource hands out distinct top-level test names, seeded, with the byte orders a sort can get wrong: digits, '_', upper
// and lower case, and non-ASCII letters.
type nameSource struct {
	state uint64
	seen  map[string]bool
}

func newNameSource() *nameSource {
	return &nameSource{state: 15237, seen: map[string]bool{"TestMain": true}}
}

func (s *nameSource) take(n int) []string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_"
	extra := []string{"Ö", "é", "Z", "a", "_"}
	var out []string
	for len(out) < n {
		s.state = s.state*6364136223846793005 + 1442695040888963407
		x := s.state >> 11
		name := "Test"
		for k := 0; k < 2+int(x%9); k++ {
			shift := uint(5*k + 4)
			c := (x >> shift) % uint64(len(alphabet))
			name += string(alphabet[c])
		}
		if x%17 == 0 {
			name += extra[x%uint64(len(extra))]
		}
		if !s.seen[name] {
			s.seen[name] = true
			out = append(out, name)
		}
	}
	return out
}

type splitStats struct {
	runs, plans, assigns, manifestRefusals, weightsRefusals, budgetRefusals, zeroRefusals, unfiltered int
}

func (s *splitStats) add(o splitStats) {
	s.runs += o.runs
	s.plans += o.plans
	s.assigns += o.assigns
	s.manifestRefusals += o.manifestRefusals
	s.weightsRefusals += o.weightsRefusals
	s.budgetRefusals += o.budgetRefusals
	s.zeroRefusals += o.zeroRefusals
	s.unfiltered += o.unfiltered
}

func splitVerb(args []string, stdin string) (string, string, int) {
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return stdout.String(), stderr.String(), code
}

func splitDifference(what, bs, be string, brc int, vs, ve string, vrc int) string {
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

func splitRead(dir, name string) (string, string, int, error) {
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

// records are the tests as discover_*_tests leaves them: sorted by name, each with its class.
func records(tests splitTests) string {
	var lines []string
	for _, n := range tests.plain {
		lines = append(lines, n+"\tordinary")
	}
	for _, n := range tests.tagged {
		lines = append(lines, n+"\tintegration")
	}
	sort.Strings(lines)
	return lineText(lines)
}

// compare runs each variant through the bash and through the verbs (mutate, when set, edits the verbs' argv: the planted
// controls) and returns every difference.
func (in splitInputs) compare(t *testing.T, variants []splitVariant, mutate func([]string) []string) ([]string, splitStats) {
	t.Helper()
	base := t.TempDir()
	script := filepath.Join(base, "cell.sh")
	if err := os.WriteFile(script, []byte(in.script), 0o644); err != nil {
		t.Fatal(err)
	}
	verb := func(args []string, stdin string) (string, string, int) {
		if mutate != nil {
			args = mutate(slices.Clone(args))
		}
		return splitVerb(args, stdin)
	}
	diffs := make([][]string, len(variants))
	stats := make([]splitStats, len(variants))
	errs := make([]error, len(variants))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < runtime.NumCPU(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				diffs[i], stats[i], errs[i] = in.compareVariant(variants[i], filepath.Join(base, strconv.Itoa(i)), script, verb)
			}
		}()
	}
	for i := range variants {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	var all []string
	var total splitStats
	for i := range variants {
		if errs[i] != nil {
			t.Fatalf("%s: %v", variants[i].label, errs[i])
		}
		all = append(all, diffs[i]...)
		total.add(stats[i])
	}
	return all, total
}

func (in splitInputs) compareVariant(v splitVariant, dir, script string, verb func([]string, string) (string, string, int)) ([]string, splitStats, error) {
	var st splitStats
	cellIn := filepath.Join(dir, "in")
	if err := os.MkdirAll(cellIn, 0o755); err != nil {
		return nil, st, err
	}
	write := func(path, text string) error { return os.WriteFile(path, []byte(text), 0o644) }
	tests := map[string]splitTests{}
	manifests := map[string]string{}
	for _, tg := range splitTargets {
		tests[tg.name] = in.tests[tg.name]
		if x, ok := v.tests[tg.name]; ok {
			tests[tg.name] = x
		}
		key := strings.ReplaceAll(tg.pkg, "/", "__")
		x := tests[tg.name]
		for ext, text := range map[string]string{".plain": strings.Join(x.plain, "\n"), ".tag": strings.Join(x.tagged, "\n"), ".hook": x.hook} {
			if err := write(filepath.Join(cellIn, key+ext), text); err != nil {
				return nil, st, err
			}
		}
		manifests[tg.name] = filepath.Join(dir, tg.manifest)
		text, ok := v.manifests[tg.name]
		if !ok {
			text = in.manifests[tg.name]
		}
		if !v.missing[tg.name] {
			if err := write(manifests[tg.name], text); err != nil {
				return nil, st, err
			}
		}
	}
	weights := filepath.Join(dir, "go_providersync_test_weights.tsv")
	if !v.weightsMissing {
		text := in.weights
		if v.weights != nil {
			text = *v.weights
		}
		if err := write(weights, text); err != nil {
			return nil, st, err
		}
	}
	budget := v.budget
	if budget == "" {
		budget = "99000"
	}
	env := []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C", "HOME=" + dir, "TMPDIR=" + dir, "CELL_ROOT=" + dir, "CELL_IN=" + cellIn,
		"CELL_OUT=" + dir, "CELL_TARGETS=" + strings.Join(v.targets, " "), "DEV_HEALTH_GO_PROVIDER_TEST_WEIGHTS=" + weights,
		"DEV_HEALTH_GO_PROVIDER_SHARD_BUDGET=" + budget}
	for _, tg := range splitTargets {
		env = append(env, tg.env+"="+manifests[tg.name])
	}
	cmd := exec.Command("bash", script)
	cmd.Dir = in.root
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, st, fmt.Errorf("the bash driver: %v: %s", err, out)
	}
	// plan is one target through the verbs: the manifest first (as the bash loads it before discovery), then the plan.
	plan := func(name, prefix string) (string, string, int, string) {
		ms, me, mrc := verb([]string{"split-manifest", "-target", name, "-manifest", manifests[name]}, "")
		if mrc != 0 {
			return ms, me, mrc, ""
		}
		assign := filepath.Join(dir, name+".verb-assign")
		args := []string{"split-plan", "-target", name, "-prefix", prefix, "-manifest", manifests[name]}
		if name == "providersync" {
			args = append(args, "-weights", weights, "-budget", budget)
		}
		args = append(args, "-unfiltered", tests[name].hook, "-assign", assign)
		ps, pe, prc := verb(args, records(tests[name]))
		b, err := os.ReadFile(assign)
		if err != nil {
			b = nil
		}
		return ps, pe, prc, string(b)
	}
	var diffs []string
	for _, target := range v.targets {
		st.runs++
		bs, be, brc, err := splitRead(dir, target)
		if err != nil {
			return nil, st, err
		}
		var vs, ve, vassign string
		var vrc int
		if target == "all" {
			for _, tg := range splitTargets[1:] {
				s, e, rc, _ := plan(tg.name, tg.prefix)
				vs, ve, vrc = vs+s, ve+e, rc
				if rc != 0 {
					break
				}
			}
		} else {
			prefix := ""
			for _, tg := range splitTargets {
				if tg.name == target {
					prefix = tg.prefix
				}
			}
			vs, ve, vrc, vassign = plan(target, prefix)
		}
		name := v.label + " " + target
		if d := splitDifference(name, bs, be, brc, vs, ve, vrc); d != "" {
			diffs = append(diffs, d)
		}
		switch {
		case brc == 0:
			st.plans++
		case strings.Contains(be, "test shard manifest"):
			st.manifestRefusals++
		case strings.Contains(be, "test weights"):
			st.weightsRefusals++
		case strings.Contains(be, "shard budget"):
			st.budgetRefusals++
		case strings.Contains(be, "plans zero tests"):
			st.zeroRefusals++
		}
		if strings.Contains(bs, " test plan: UNFILTERED ") {
			st.unfiltered++
		}
		if target == "all" || brc != 0 || vrc != 0 {
			continue
		}
		ba, err := os.ReadFile(filepath.Join(dir, target+".assign"))
		if err != nil {
			return nil, st, err
		}
		if string(ba) != vassign {
			diffs = append(diffs, fmt.Sprintf("%s: the assignment differs from the state the runners read", name))
		}
		st.assigns++
	}
	return diffs, st, nil
}

// splitVariants: HEAD's tables over tests of HEAD's sizes (every target and the all form), the shard count swept, the
// budget lowered, a hook on providersync, then each bad weights row, each bad manifest and a shard with no test. A leading
// zero (refused here, broken in the bash) and two bad weights rows (named in another order) are the pm-ruled differences:
// the units pin them, not this cell.
func (in splitInputs) splitVariants() []splitVariant {
	all := []string{"providersync", "daily", "workerservice", "queryapiserver", "remaining", "all"}
	rows := func(shards, integration string) string {
		return "shards\t" + shards + "\nintegration-test-weight\t" + integration + "\nordinary-test-weight\t1\n"
	}
	str := func(s string) *string { return &s }
	vs := []splitVariant{{label: "head", targets: all}}
	for k := 2; k <= 12; k++ {
		vs = append(vs, splitVariant{label: "daily-shards-" + strconv.Itoa(k), targets: []string{"daily", "all"}, manifests: map[string]string{"daily": rows(strconv.Itoa(k), "100")}})
	}
	for _, k := range []string{"2", "4", "6", "10", "12"} {
		vs = append(vs, splitVariant{label: "providersync-shards-" + k, targets: []string{"providersync"}, manifests: map[string]string{"providersync": rows(k, "200")}})
	}
	hooked := in.tests["providersync"]
	hooked.hook = "internal/providersync/zz_integration_test.go TestMain"
	vs = append(vs,
		splitVariant{label: "budget-50000", targets: []string{"providersync"}, budget: "50000"},
		splitVariant{label: "budget-600", targets: []string{"providersync"}, budget: "600"},
		splitVariant{label: "providersync-hook", targets: []string{"providersync"}, tests: map[string]splitTests{"providersync": hooked}},
		splitVariant{label: "ties", targets: []string{"daily", "workerservice"}, manifests: map[string]string{"daily": rows("5", "1"), "workerservice": rows("7", "3")}},
		splitVariant{label: "zero-shard", targets: []string{"workerservice", "all"}, manifests: map[string]string{"workerservice": rows("113", "100")}},
		splitVariant{label: "one-test-each", targets: []string{"workerservice"}, manifests: map[string]string{"workerservice": rows("112", "100")}},
	)
	ps := in.tests["providersync"]
	measured := strings.TrimRight(in.weights, "\n")
	first := ps.tagged[0]
	unmeasured := ps.tagged[len(ps.tagged)-1]
	for _, c := range []struct{ label, text string }{
		{"unknown-row", measured + "\nTestZZZNoSuchProvidersyncTest\t6\n"},
		{"untagged-row", measured + "\n" + ps.plain[0] + "\t47.43\n"},
		{"duplicate-row", measured + "\n" + first + "\t3\n"},
		{"non-numeric", measured + "\nTestZZZ\tabc\n"},
		{"three-fields", measured + "\n" + unmeasured + "\t6\textra\n"},
		{"empty-middle", measured + "\n" + unmeasured + "\t\t1\n"},
		{"empty-seconds", measured + "\n" + unmeasured + "\t\n"},
		{"empty-name", measured + "\n\t6\n"},
		{"no-tab", measured + "\n" + unmeasured + " 6\n"},
		{"crlf", measured + "\n" + unmeasured + "\t6\r\n"},
		{"zero-seconds", measured + "\n" + unmeasured + "\t0.00\n"},
		{"three-decimals", measured + "\n" + unmeasured + "\t1.005\n"},
		{"over-the-budget", measured + "\n" + unmeasured + "\t991\n"},
		{"unterminated-row", measured + "\n" + unmeasured + "\t4.35"},
		{"rounding-and-gaps", "# comment\n\n" + measured + "\n\n" + unmeasured + "\t0.29\n" + ps.tagged[len(ps.tagged)-2] + "\t007.01\n"},
		{"bad-name", measured + "\nTestA-b\t1\n"},
		{"example-name", measured + "\nExampleA\t1\n"},
	} {
		vs = append(vs, splitVariant{label: "weights-" + c.label, targets: []string{"providersync"}, weights: str(c.text)})
	}
	vs = append(vs, splitVariant{label: "weights-missing", targets: []string{"providersync"}, weightsMissing: true})
	for _, target := range []string{"providersync", "daily"} {
		w := "100"
		if target == "providersync" {
			w = "200"
		}
		good := "integration-test-weight\t" + w + "\nordinary-test-weight\t1\n"
		for _, c := range []struct{ label, text string }{
			{"three-fields", "shards\t3\textra\n" + good},
			{"non-numeric", "shards\tx\n" + good},
			{"empty-value", "shards\n" + good},
			{"zero", "shards\t0\n" + good},
			{"zeros", "shards\t00\n" + good},
			{"crlf", "shards\t3\r\n" + good},
			{"dup-shards", "shards\t3\nshards\t4\n" + good},
			{"dup-integration", "shards\t3\n" + good + "integration-test-weight\t5\n"},
			{"dup-ordinary", "shards\t3\n" + good + "ordinary-test-weight\t5\n"},
			{"unknown-key", "shard\t3\n" + good},
			{"no-shards", good},
			{"no-integration", "shards\t3\nordinary-test-weight\t1\n"},
			{"no-ordinary", "shards\t3\nintegration-test-weight\t" + w + "\n"},
			{"one-shard", "shards\t1\n" + good},
			{"unterminated", "shards\t8\n" + strings.TrimSuffix(good, "\n")},
			{"spaces-and-blank", "# c\n\n  shards   8 \n" + strings.ReplaceAll(good, "\t", " \t ") + "\n"},
		} {
			vs = append(vs, splitVariant{label: "manifest-" + target + "-" + c.label, targets: []string{target}, manifests: map[string]string{target: c.text}})
		}
		vs = append(vs, splitVariant{label: "manifest-" + target + "-missing", targets: []string{target}, missing: map[string]bool{target: true}})
	}
	return vs
}

// TestSplitVerbsMatchTheBash: split-manifest and split-plan print what the bash they replace prints (stdout, stderr and exit
// code, byte for byte) and leave the assignment the runners read, for every target over HEAD's tables and tests of HEAD's
// sizes and over the planted shard counts, budgets, hooks, weights rows and manifests.
func TestSplitVerbsMatchTheBash(t *testing.T) {
	in := newSplitInputs(t)
	variants := in.splitVariants()
	diffs, st := in.compare(t, variants, nil)
	for _, d := range diffs {
		t.Error(d)
	}
	if st.plans < 30 || st.assigns < 25 || st.manifestRefusals < 25 || st.weightsRefusals < 12 || st.budgetRefusals < 3 ||
		st.zeroRefusals < 2 || st.unfiltered < 3 {
		t.Errorf("the comparison no longer reaches every path: %+v", st)
	}
	t.Logf("%d variants, bash and verbs agree on every run: %+v", len(variants), st)
}

// The planted control: the head variant with the verbs given a weights file whose first row is a second heavier, or a hook
// on the daily package the bash does not see, are differences the comparison sees.
func TestSplitParitySeesAPlantedDifference(t *testing.T) {
	in := newSplitInputs(t)
	heavier := filepath.Join(t.TempDir(), "weights.tsv")
	var name, secs string
	for _, line := range strings.Split(in.weights, "\n") {
		if n, s, ok := strings.Cut(line, "\t"); ok && !strings.HasPrefix(n, "#") {
			name, secs = n, s
			break
		}
	}
	n, err := strconv.ParseFloat(secs, 64)
	if err != nil {
		t.Fatalf("the first weights row %q: %v", name, err)
	}
	if err := os.WriteFile(heavier, []byte(strings.Replace(in.weights, name+"\t"+secs+"\n", name+"\t"+strconv.FormatFloat(n+1, 'f', 2, 64)+"\n", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	head := []splitVariant{{label: "head", targets: []string{"providersync", "daily"}}}
	weighed, _ := in.compare(t, head, func(args []string) []string {
		if i := slices.Index(args, "-weights"); i > 0 {
			args[i+1] = heavier
		}
		return args
	})
	hooked, _ := in.compare(t, head, func(args []string) []string {
		if args[0] == "split-plan" && args[2] == "daily" {
			args[slices.Index(args, "-unfiltered")+1] = "internal/jobs/metrics/daily/planted_test.go init"
		}
		return args
	})
	seen := map[string]int{}
	for target, diffs := range map[string][]string{"providersync": weighed, "daily": hooked} {
		for _, d := range diffs {
			if strings.HasPrefix(d, "head "+target+": ") {
				seen[target]++
			}
		}
	}
	if seen["providersync"] == 0 || seen["daily"] == 0 {
		t.Errorf("planted differences seen: %v; want both targets", seen)
	}
	t.Logf("planted differences seen: %v", seen)
}
