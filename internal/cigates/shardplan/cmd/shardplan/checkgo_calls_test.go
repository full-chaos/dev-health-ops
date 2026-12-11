package main

import (
	"fmt"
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
)

// The recording cell (CHAOS-15235 r1 F1): the planner calls of ci/check_go.sh are captured from the script itself. Its planner
// functions run, extracted from ci/check_go.sh with the top-level settings they read, under a fake go that lists recorded
// packages and a recording stand-in for the built planner (shardplan_bin). The stand-in keeps the argv and stdin of every call
// (and a copy of each /dev/fd or temp-file argument), then prints what the awk script the verb replaced prints for the same
// values, so the callers downstream of a call (a part loop, a leg's guard) run on. Each captured call is then checked twice:
// its flags against the awk variables the script passed before PR2a (the planner wiring), and the verb (run, in this process)
// against the awk on the captured argv and stdin (the port).

const nestedModuleDir = "tests/compatibility/river/nminus1"

// plannerScript is one verb of cmd/shardplan, the awk script it replaced, and the awk variables of its flags. Every flag
// carries the name of the variable it replaced, so the list of names is the mapping; a captured flag that is not listed
// fails the cell.
type plannerScript struct {
	verb string
	awk  string
	vars string
}

var plannerScripts = []plannerScript{
	{"plan", "go_race_shard.awk", "mod shard count weights solo part pin splits tests tapart serial serialx chain rserial rk rcap apart defw cutkey cutparts cutpart restpart"},
	{"cut", "go_race_shard.awk", "cutkey cutparts cutpart restpart tests"},
	{"providersync", "go_providersync_race_shard.awk", "shard count weights defw"},
	{"missing-rows", "go_race_missing_rows.awk", "mod weights"},
	{"unweighted-slow", "go_race_unweighted_slow.awk", "weights thresh failthresh label rowprefix rowunit summary"},
}

// checkGoPlannerFunctions are the functions of ci/check_go.sh the families run, with what they call.
var checkGoPlannerFunctions = []string{
	"die", "test_leg_listed", "module_go", "auth_go", "load_quality_selection", "quality_filter", "quality_selected",
	"check_test_shard_args", "check_test_shard_plan", "test_split_listed_names", "test_split_cut_names", "test_shard_split_names",
	"race_weights_rows", "race_excluded_filter", "race_leg_weight_cap", "check_race_shard_args", "race_split_part_names",
	"race_shard_packages", "check_race_shard_plan", "go_run_name_ok", "byte_len", "go_run_name_chunks", "go_test_run_chunks",
	"check_race_shard", "check_race_weights_text", "check_race_weights_rows", "check_providersync_race_shard", "auth_leg_args",
	"auth_leg_split_weights", "auth_leg_plan", "auth_leg_units",
}

// checkGoPlannerSettings are the top-level settings of ci/check_go.sh the functions read, each one line.
var checkGoPlannerSettings = []string{
	"GO_ENV_OFF", "SERIAL_HEAVY_TEST_PACKAGE", "QUALITY_FILTER_ACTIVE", "GO_TEST_WEIGHTS", "GO_TEST_PINS", "GO_TEST_SPLITS",
	"GO_TEST_SPLIT_WEIGHTS", "GO_TEST_APART", "GO_RACE_WEIGHTS_DIR", "GO_RACE_SOLO", "GO_RACE_SPLITS", "GO_RACE_SPLIT_WEIGHTS",
	"GO_RACE_SERIAL_WEIGHTING", "GO_RACE_BATCH_OVERLAP", "GO_RACE_APART", "GO_RACE_EXCLUDED_PACKAGES", "AUTH_RACE_SPLITS",
	"AUTH_RACE_SPLIT_WEIGHTS", "AUTH_RACE_INTEGRATION_WEIGHTS", "AUTH_RACE_INTEGRATION_SPLITS", "AUTH_RACE_INTEGRATION_SPLIT_WEIGHTS",
}

// plannerStubs replace what the families do not test: the planner build (the recording stand-in instead), the security
// -count=1 split, the leg's json file, the go test runner of a race part (one passing event of 31.5 s with no row), and the
// auth leg's go flags.
const plannerStubs = `
shardplan_bin() { SHARDPLAN_BIN="${CELL_PLANNER}"; printf '%s\n' "${SHARDPLAN_BIN}"; }
security_fresh_load() { SECURITY_FRESH_SET=""; SECURITY_FRESH_FILE=/dev/null; }
security_fresh_active() { return 1; }
check_security_fresh_receipt() { :; }
leg_json_file() { printf '%s\n' "${TMPDIR}/legjson"; }
auth_leg_flags() { printf '%s\n' -count=1 -race; }
go_test_leg() {
	shift
	printf '%s\n' '{"Action":"run","Package":"p","Test":"TestZzCellPartWarn"}' '{"Action":"pass","Package":"p","Test":"TestZzCellPartWarn","Elapsed":31.5}' >>"$1"
}
`

// plannerFamilies are the drivers, one bash run each: the call of a check_go.sh entry point (or of the function a leg calls)
// that reaches each family of planner sites. The planned families run once per recorded main list.
var plannerFamilies = []struct {
	name    string
	planned bool
	driver  string
}{
	{"test-plan", true, "check_test_shard_plan 2 13 >/dev/null"},
	{"race-plan", true, "check_race_shard_plan 3 16 >/dev/null"},
	{"auth-plan", true, "(auth_leg_plan test 1 1) >/dev/null || true\n(auth_leg_plan race 2 3) >/dev/null || true\n(auth_leg_plan race-integration 3 4) >/dev/null || true"},
	{"weights-rows", true, "(check_race_weights_rows) >/dev/null || true"},
	{"test-cut", false, `test_shard_split_names "$(cat "${CELL_TEST_PLAN}")" . >/dev/null`},
	{"auth-cut", false, `auth_leg_plan() { cat "${CELL_AUTH_PLANS}/$1"; }` + "\n(auth_leg_units race 1 3) >/dev/null || true\n(auth_leg_units race-integration 1 4) >/dev/null || true"},
	{"providersync", false, "(check_providersync_race_shard 2 3) >/dev/null || true"},
	{"race-leg", false, "MODULE_DIRS=(.)\n" + `race_shard_packages() { if [ -z "${5:-}" ]; then cat "${CELL_RACE_ITEMS}"; fi; }` + "\ncheck_providersync_race_shard() { :; }\ncheck_race_shard 1 1 >/dev/null"},
}

// recordingPlanner is the stand-in for the built planner: it keeps each call and prints the replaced awk's answer.
const recordingPlanner = `#!/usr/bin/env bash
set -u
n=$(( $(cat "${RECORD_DIR}/n" 2>/dev/null || printf 0) + 1 ))
printf '%s' "${n}" >"${RECORD_DIR}/n"
call="${RECORD_DIR}/call-$(printf '%04d' "${n}")"
mkdir "${call}"
args=()
i=0
for a in "$@"; do
	i=$((i + 1))
	case "${a}" in
		/dev/fd/*|"${TMPDIR}"/*) cat -- "${a}" >"${call}/file-${i}"; a="${call}/file-${i}" ;;
	esac
	args+=("${a}")
done
printf '%s\0' "${args[@]}" >"${call}/argv"
cat >"${call}/stdin"
case "${args[0]}" in
	plan|cut) script=go_race_shard.awk ;;
	providersync) script=go_providersync_race_shard.awk ;;
	missing-rows) script=go_race_missing_rows.awk ;;
	unweighted-slow) script=go_race_unweighted_slow.awk ;;
	*) exit 2 ;;
esac
set -- "${args[@]:1}"
vars=()
while [ "$#" -gt 1 ] && [ "${1#-}" != "$1" ]; do vars+=(-v "${1#-}=$2"); shift 2; done
LC_ALL=C exec awk ${vars[@]+"${vars[@]}"} -f "${CELL_ROOT}/ci/${script}" "$@" <"${call}/stdin"
`

// fakeGo answers the go calls of the families from recorded files: the module path and package list of the root module
// and of the nested module, the auth package lists, the go test -list of a split package or of providersync, and the
// providersync run's -json stream.
const fakeGo = `#!/usr/bin/env bash
nested=0
[ "${PWD}" = "${CELL_ROOT}" ] || nested=1
case "$1" in
	list)
		if [ "$2" = "-m" ]; then
			if [ "${nested}" = 1 ]; then printf '%s\n' "${CELL_NESTED_MOD}"; else printf '%s\n' "${CELL_MOD}"; fi
			exit 0
		fi
		if [ "${nested}" = 1 ]; then printf '%s\n' "${CELL_NESTED_MOD}"; exit 0; fi
		if [ "${@: -1}" = "./..." ]; then cat "${CELL_LIST}"; exit 0; fi
		case " $* " in *"/... "*) cat "${CELL_AUTH_LIST}" ;; *) cat "${CELL_AUTH_RACE_LIST}" ;; esac
		exit 0 ;;
	test)
		case " $* " in *" -list "*)
			pkg="${@: -1}"; pkg="${pkg#./}"; pkg="${pkg#"${CELL_MOD}"/}"
			cat "${CELL_NAMES}/${pkg//\//__}.list"
			exit 0 ;;
		esac
		case " $* " in *" -json "*) cat "${CELL_PS_JSON}"; exit 0 ;; esac
		exit 0 ;;
esac
exit 0
`

// plannerCall is one captured call: its family, its recorded list, its argv (verb first; a /dev/fd or temp-file argument
// names its copy) and its stdin.
type plannerCall struct {
	family string
	label  string
	argv   []string
	stdin  string
}

// flags splits the call into its flags (name without the dash) and the arguments after them.
func (c plannerCall) flags() (map[string]string, []string, error) {
	got := map[string]string{}
	i := 1
	for i+1 < len(c.argv) && strings.HasPrefix(c.argv[i], "-") {
		name := strings.TrimPrefix(c.argv[i], "-")
		if _, dup := got[name]; dup {
			return nil, nil, fmt.Errorf("flag -%s given twice", name)
		}
		got[name] = c.argv[i+1]
		i += 2
	}
	return got, c.argv[i:], nil
}

// checkGoPlannerScript is the bash text a family runs: the settings and functions of the check_go.sh text, then the stubs.
func checkGoPlannerScript(t *testing.T, text string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString("set -euo pipefail\nROOT=\"${CELL_ROOT}\"\nLEG_TEST_GOFLAGS=\"\"\nMERGE_GROUP_FRESH=\"\"\nMODULE_DIRS=(. " + nestedModuleDir + ")\ndeclare -A QUALITY_KEYS=()\n")
	for _, name := range checkGoPlannerSettings {
		line := regexp.MustCompile("(?m)^" + regexp.QuoteMeta(name) + "=.*$").FindString(text)
		if line == "" {
			t.Fatalf("ci/check_go.sh sets no %s on a line of its own", name)
		}
		b.WriteString(line + "\n")
	}
	for _, name := range []string{"AUTH_PACKAGES", "AUTH_RACE_PACKAGES"} {
		block := regexp.MustCompile("(?ms)^" + name + "=\\(\n.*?^\\)$").FindString(text)
		if block == "" {
			t.Fatalf("ci/check_go.sh has no %s=( array", name)
		}
		b.WriteString(block + "\n")
	}
	for _, name := range checkGoPlannerFunctions {
		body := regexp.MustCompile("(?ms)^" + regexp.QuoteMeta(name) + "\\(\\) \\{\n.*?^\\}\n").FindString(text)
		if body == "" {
			t.Fatalf("ci/check_go.sh defines no %s()", name)
		}
		b.WriteString(body)
	}
	b.WriteString(plannerStubs)
	return b.String()
}

// splitItems is one line per part of each split package of a splits table, as format prints it (key, part, parts).
func splitItems(t *testing.T, path string, format func(key string, part int, parts string) string) []string {
	t.Helper()
	var items []string
	for _, f := range tableRows(t, path) {
		parts, err := strconv.Atoi(f[1])
		if err != nil {
			t.Fatal(err)
		}
		for p := 1; p <= parts; p++ {
			items = append(items, format(f[0], p, f[1]))
		}
	}
	return items
}

// plannerCellFiles writes what the fake go and the drivers read for one recorded list, and returns their environment.
func (in recordedInputs) plannerCellFiles(t *testing.T, dir string, keys []string) []string {
	t.Helper()
	ci := in.ci
	write := func(name, text string) string {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write("bin/go", fakeGo)
	write("bin/jq", "#!/usr/bin/env bash\ncat >/dev/null\n")
	planner := write("bin/shardplan", recordingPlanner)
	var auth []string
	for _, k := range keys {
		for _, pattern := range shellArray(t, ci["check_go.sh"], "AUTH_PACKAGES") {
			base := strings.TrimSuffix(pattern, "/...")
			if k == base || strings.HasPrefix(k, base+"/") {
				auth = append(auth, k)
				break
			}
		}
	}
	authRace := shellArray(t, ci["check_go.sh"], "AUTH_RACE_PACKAGES")
	names := map[string][]string{}
	for _, table := range []string{"go_test_split_weights.tsv", "go_race_split_weights.tsv", "auth_race_split_weights.tsv", "auth_race_integration_split_weights.tsv"} {
		for _, f := range tableRows(t, ci[table]) {
			names[f[0]] = append(names[f[0]], f[1])
		}
	}
	for key, listed := range names {
		listed = append(listed, "TestZzCellUnmeasuredA", "TestZzCellUnmeasuredB", "TestZzCellUnmeasuredC")
		write("names/"+strings.ReplaceAll(key, "/", "__")+".list", lineText(listed))
	}
	// internal/providersync is a test split package and the race legs' name-sliced package: its listing holds both tables' names.
	psNames := append([]string{}, names["internal/providersync"]...)
	for _, f := range tableRows(t, ci["go_providersync_race_weights.tsv"]) {
		psNames = append(psNames, f[0])
	}
	psNames = append(psNames, "TestZzCellUnweightedA", "TestZzCellUnweightedB", "TestZzCellHang")
	sort.Strings(psNames)
	psNames = slices.Compact(psNames)
	write("names/internal__providersync.list", lineText(psNames))
	stream := []string{
		`{"Action":"run","Package":"p","Test":"TestZzCellUnweightedA"}`,
		`{"Action":"pass","Package":"p","Test":"TestZzCellUnweightedA","Elapsed":31.25}`,
		`{"Action":"fail","Package":"p","Test":"TestZzCellUnweightedB","Elapsed":46}`,
		`{"Action":"pass","Package":"p","Test":"` + psNames[0] + `","Elapsed":99}`,
		`{"Action":"run","Package":"p","Test":"TestZzCellHang"}`,
	}
	testPlan := splitItems(t, ci["go_test_splits.tsv"], func(key string, part int, parts string) string {
		return ".\t" + repoModule + "/" + key + "\t" + key + "\t" + strconv.Itoa(part) + "\t" + parts
	})
	item := func(key string, part int, parts string) string {
		return repoModule + "/" + key + "\t" + strconv.Itoa(part) + "\t" + parts
	}
	raceItems := splitItems(t, ci["go_race_splits.tsv"], item)
	authRacePlan := splitItems(t, ci["auth_race_splits.tsv"], item)
	authIntegrationPlan := splitItems(t, ci["auth_race_integration_splits.tsv"], item)
	sort.Strings(authRacePlan)
	sort.Strings(authIntegrationPlan)
	write("auth-plans/race", lineText(authRacePlan))
	write("auth-plans/race-integration", lineText(authIntegrationPlan))
	tmp := filepath.Join(dir, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	return []string{
		"PATH=" + filepath.Join(dir, "bin") + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + dir, "TMPDIR=" + tmp, "GO_TEST_JSON_DIR=" + filepath.Join(tmp, "json"),
		"CELL_ROOT=" + in.root, "CELL_MOD=" + repoModule, "CELL_NESTED_MOD=" + repoModule + "/" + nestedModuleDir, "CELL_PLANNER=" + planner,
		"CELL_LIST=" + write("list.txt", lineText(importPathsOf(keys))), "CELL_AUTH_LIST=" + write("auth.txt", lineText(importPathsOf(auth))),
		"CELL_AUTH_RACE_LIST=" + write("auth-race.txt", lineText(importPathsOf(authRace))), "CELL_NAMES=" + filepath.Join(dir, "names"),
		"CELL_PS_JSON=" + write("ps.json", lineText(stream)), "CELL_TEST_PLAN=" + write("test-plan.txt", lineText(testPlan)),
		"CELL_RACE_ITEMS=" + write("race-items.txt", lineText(raceItems)), "CELL_AUTH_PLANS=" + filepath.Join(dir, "auth-plans"),
	}
}

// familyRun is one bash run of a family's driver for one recorded list.
type familyRun struct {
	family string
	label  string
	driver string
	env    []string
	record string
}

// currentWeightsLabel names the runs of the families that do not plan a recorded list: they run once, on the tree's own
// package list.
const currentWeightsLabel = "current-weights"

// currentWeightKeys is the tree's package list: the keys of the rows race_weights_rows reads (ci/go_race_weights.d). The race
// leg's missing-rows census compares a package list with those rows, so both come from one revision: a pull request that
// renames a package and its weights row keeps the census whole.
func (in recordedInputs) currentWeightKeys(t *testing.T) []string {
	t.Helper()
	var keys []string
	for _, line := range strings.Split(readFile(t, in.raceWeights), "\n") {
		if key, _, _ := strings.Cut(line, "\t"); key != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

// capturePlannerCalls runs each family of the check_go.sh text (the planned ones once per recorded list, the others once
// on the tree's current package list) and returns the captured calls of each family, in call order.
func (in recordedInputs) capturePlannerCalls(t *testing.T, text string, lists map[string][]string, only map[string]bool) map[string][]plannerCall {
	t.Helper()
	script := checkGoPlannerScript(t, text)
	var labels []string
	for label := range lists {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	var runs []familyRun
	for _, family := range plannerFamilies {
		if only != nil && !only[family.name] {
			continue
		}
		runLabels := labels
		if !family.planned {
			runLabels = []string{currentWeightsLabel}
		}
		for _, label := range runLabels {
			keys := lists[label]
			if label == currentWeightsLabel {
				keys = in.currentWeightKeys(t)
			}
			dir := filepath.Join(t.TempDir(), family.name)
			record := filepath.Join(dir, "record")
			if err := os.MkdirAll(record, 0o755); err != nil {
				t.Fatal(err)
			}
			env := append(in.plannerCellFiles(t, dir, keys), "RECORD_DIR="+record)
			runs = append(runs, familyRun{family: family.name, label: label, driver: family.driver, env: env, record: record})
		}
	}
	outputs := make([]string, len(runs))
	var wg sync.WaitGroup
	for i, r := range runs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			path := filepath.Join(filepath.Dir(r.record), "cell.sh")
			if err := os.WriteFile(path, []byte(script+r.driver+"\n"), 0o644); err != nil {
				outputs[i] = err.Error()
				return
			}
			cmd := exec.Command("bash", path)
			cmd.Dir = in.root
			cmd.Env = r.env
			out, _ := cmd.CombinedOutput()
			outputs[i] = string(out)
		}()
	}
	wg.Wait()
	calls := map[string][]plannerCall{}
	for i, r := range runs {
		entries, err := os.ReadDir(r.record)
		if err != nil {
			t.Fatal(err)
		}
		var dirs []string
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "call-") {
				dirs = append(dirs, e.Name())
			}
		}
		sort.Strings(dirs)
		if len(dirs) == 0 {
			t.Logf("%s (%s) captured no call; its run printed:\n%s", r.family, r.label, outputs[i])
		}
		for _, d := range dirs {
			argv := strings.Split(strings.TrimSuffix(readFile(t, filepath.Join(r.record, d, "argv")), "\x00"), "\x00")
			stdin := readFile(t, filepath.Join(r.record, d, "stdin"))
			calls[r.family] = append(calls[r.family], plannerCall{family: r.family, label: r.label, argv: argv, stdin: stdin})
		}
	}
	return calls
}

// sortedText is the lines of s, sorted, without empty ones.
func sortedText(s string) string {
	var lines []string
	for _, l := range strings.Split(s, "\n") {
		if l != "" {
			lines = append(lines, l)
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// wantCall is the verb and the flags (awk variable values) the awk call passed before PR2a. "@stream" is the rows of
// ci/go_race_weights.d (race_weights_rows), "@rows:<key>" the rows of one race split package (name and seconds).
type wantCall struct {
	verb  string
	flags map[string]string
}

// expectedPlannerCalls are the calls each family makes, in call order, as the awk calls passed them before PR2a.
func (in recordedInputs) expectedPlannerCalls(t *testing.T, calls map[string][]plannerCall) map[string][]wantCall {
	t.Helper()
	ci := in.ci
	nested := repoModule + "/" + nestedModuleDir
	expected := map[string][]wantCall{}
	add := func(family, verb string, flags map[string]string) {
		expected[family] = append(expected[family], wantCall{verb: verb, flags: flags})
	}
	for i := range calls["test-plan"] {
		flags := map[string]string{"mod": repoModule, "shard": "2", "count": "13", "weights": ci["go_test_weights.tsv"], "pin": ci["go_test_pins.tsv"],
			"splits": ci["go_test_splits.tsv"], "tests": ci["go_test_split_weights.tsv"], "tapart": ci["go_test_apart.tsv"], "serial": "internal/gqlgenguard",
			"chain": "1", "defw": "1"}
		if i%2 == 1 {
			flags["mod"], flags["tapart"], flags["serial"] = nested, "", repoModule+"/internal/gqlgenguard"
		}
		add("test-plan", "plan", flags)
	}
	for i := range calls["race-plan"] {
		flags := map[string]string{"mod": repoModule, "shard": "3", "count": "16", "weights": "@stream", "solo": ci["go_race_solo.tsv"], "part": "",
			"splits": ci["go_race_splits.tsv"], "tests": ci["go_race_split_weights.tsv"], "rserial": "1", "rk": "3.5", "apart": ci["go_race_apart.tsv"],
			"rcap": legWeightCap(16)}
		if i%2 == 1 {
			flags["part"] = "solo"
		}
		if i%4 >= 2 {
			flags["mod"], flags["apart"], flags["rcap"] = nested, "", "0"
		}
		add("race-plan", "plan", flags)
	}
	for i := range calls["auth-plan"] {
		switch i % 3 {
		case 0:
			add("auth-plan", "plan", map[string]string{"mod": repoModule, "shard": "1", "count": "1", "weights": ci["go_test_weights.tsv"], "splits": "",
				"tests": "", "defw": "1"})
		case 1:
			add("auth-plan", "plan", map[string]string{"mod": repoModule, "shard": "2", "count": "3", "weights": "@stream", "splits": ci["auth_race_splits.tsv"],
				"tests": ci["auth_race_split_weights.tsv"], "defw": "1"})
		default:
			add("auth-plan", "plan", map[string]string{"mod": repoModule, "shard": "3", "count": "4", "weights": ci["auth_race_integration_weights.tsv"],
				"splits": ci["auth_race_integration_splits.tsv"], "tests": ci["auth_race_integration_split_weights.tsv"], "defw": "1"})
		}
	}
	for range calls["weights-rows"] {
		add("weights-rows", "missing-rows", map[string]string{"mod": repoModule, "weights": "@stream"})
	}
	cut := func(tests string, rest bool) func(key string, part int, parts string) string {
		return func(key string, part int, parts string) string {
			flags := map[string]string{"cutkey": key, "cutparts": parts, "cutpart": strconv.Itoa(part), "tests": tests}
			if rest {
				flags["restpart"] = parts
			}
			expected["@cut"] = append(expected["@cut"], wantCall{verb: "cut", flags: flags})
			return key
		}
	}
	splitItems(t, ci["go_test_splits.tsv"], cut(ci["go_test_split_weights.tsv"], false))
	expected["test-cut"], expected["@cut"] = expected["@cut"], nil
	for _, kind := range [][2]string{{"auth_race_splits.tsv", "auth_race_split_weights.tsv"}, {"auth_race_integration_splits.tsv", "auth_race_integration_split_weights.tsv"}} {
		items := splitItems(t, ci[kind[0]], func(key string, part int, parts string) string {
			return key + "\t" + fmt.Sprintf("%04d", part) + "\t" + parts
		})
		sort.Strings(items)
		for _, it := range items {
			f := strings.Split(it, "\t")
			part, _ := strconv.Atoi(f[1])
			add("auth-cut", "cut", map[string]string{"cutkey": f[0], "cutparts": f[2], "cutpart": strconv.Itoa(part), "tests": ci[kind[1]]})
		}
	}
	for leg := 1; leg <= 3; leg++ {
		add("providersync", "providersync", map[string]string{"shard": strconv.Itoa(leg), "count": "3", "weights": ci["go_providersync_race_weights.tsv"]})
	}
	add("providersync", "unweighted-slow", map[string]string{"weights": ci["go_providersync_race_weights.tsv"], "thresh": "30", "failthresh": "45", "summary": "",
		"label": "ci/go_providersync_race_weights.tsv"})
	add("race-leg", "missing-rows", map[string]string{"mod": repoModule, "weights": "@stream"})
	splitItems(t, ci["go_race_splits.tsv"], func(key string, part int, parts string) string {
		add("race-leg", "cut", map[string]string{"cutkey": key, "cutparts": parts, "cutpart": strconv.Itoa(part), "restpart": parts,
			"tests": ci["go_race_split_weights.tsv"]})
		add("race-leg", "unweighted-slow", map[string]string{"weights": "@rows:" + key, "thresh": "30", "failthresh": "45", "summary": "",
			"rowprefix": key + "\t", "rowunit": "s", "label": "ci/go_race_split_weights.tsv (" + key + ")"})
		return key
	})
	return expected
}

// wiringProblems checks each captured call against the awk call of the same site before PR2a: the same verb, the same
// flags (awk variables) with the same values, and the -json file argument of a guard.
func (in recordedInputs) wiringProblems(t *testing.T, calls map[string][]plannerCall, families []string) []string {
	t.Helper()
	stream := sortedText(readFile(t, in.raceWeights))
	keyRows := func(key string) string {
		var b strings.Builder
		for _, f := range tableRows(t, in.ci["go_race_split_weights.tsv"]) {
			if f[0] == key && len(f) > 2 {
				b.WriteString(f[1] + "\t" + f[2] + "\n")
			}
		}
		return b.String()
	}
	expected := in.expectedPlannerCalls(t, calls)
	var problems []string
	for _, family := range families {
		got, wants := calls[family], expected[family]
		if len(got) == 0 || len(got) != len(wants) {
			problems = append(problems, fmt.Sprintf("%s: %d call(s) captured, want %d (a family the cell does not see would pass vacuously)", family, len(got), len(wants)))
			continue
		}
		for i, c := range got {
			w := wants[i]
			name := fmt.Sprintf("%s (%s) call %d", family, c.label, i+1)
			flags, rest, err := c.flags()
			if err != nil || c.argv[0] != w.verb {
				problems = append(problems, fmt.Sprintf("%s: verb %q, want %q (%v)", name, c.argv[0], w.verb, err))
				continue
			}
			for flag, value := range flags {
				expect, ok := w.flags[flag]
				switch {
				case !ok:
					problems = append(problems, fmt.Sprintf("%s: -%s %q, which the awk call did not pass", name, flag, value))
				case expect == "@stream":
					if sortedText(readFile(t, value)) != stream {
						problems = append(problems, fmt.Sprintf("%s: -%s is not the rows of ci/go_race_weights.d", name, flag))
					}
				case strings.HasPrefix(expect, "@rows:"):
					if readFile(t, value) != keyRows(strings.TrimPrefix(expect, "@rows:")) {
						problems = append(problems, fmt.Sprintf("%s: -%s is not the rows of %s", name, flag, strings.TrimPrefix(expect, "@rows:")))
					}
				case value != expect:
					problems = append(problems, fmt.Sprintf("%s: -%s %q, the awk call passed %q", name, flag, value, expect))
				}
			}
			for flag, value := range w.flags {
				if _, ok := flags[flag]; !ok {
					problems = append(problems, fmt.Sprintf("%s: no -%s, the awk call passed %q", name, flag, value))
				}
			}
			if (w.verb == "unweighted-slow") != (len(rest) == 1) {
				problems = append(problems, fmt.Sprintf("%s: %d argument(s) after the flags", name, len(rest)))
			}
		}
	}
	sort.Strings(problems)
	return problems
}

// portDifference runs a captured call through the verb (run, in this process) and through the awk script it replaced,
// each flag as the awk variable of the same name (plannerScripts), and names how they differ.
func (in recordedInputs) portDifference(c plannerCall) (string, error) {
	var script plannerScript
	for _, s := range plannerScripts {
		if s.verb == c.argv[0] {
			script = s
		}
	}
	if script.verb == "" {
		return "", fmt.Errorf("no awk script for verb %q", c.argv[0])
	}
	_, rest, err := c.flags()
	if err != nil {
		return "", err
	}
	allowed := map[string]bool{}
	for _, v := range strings.Fields(script.vars) {
		allowed[v] = true
	}
	var args []string
	for i := 1; i+1 < len(c.argv) && strings.HasPrefix(c.argv[i], "-"); i += 2 {
		name := strings.TrimPrefix(c.argv[i], "-")
		if !allowed[name] {
			return "", fmt.Errorf("flag -%s of %s maps to no variable of %s", name, script.verb, script.awk)
		}
		args = append(args, "-v", name+"="+c.argv[i+1])
	}
	args = append(args, "-f", in.ci[script.awk])
	args = append(args, rest...)
	cmd := exec.Command("awk", args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C"}
	cmd.Stdin = strings.NewReader(c.stdin)
	var stdout, stderr, gout, gerr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	a := legOutput{}
	if err := cmd.Run(); err != nil {
		exit, ok := err.(*exec.ExitError)
		if !ok {
			return "", err
		}
		a.code = exit.ExitCode()
	}
	a.stdout = stdout.String()
	a.stderr = stderr.String()
	g := legOutput{code: run(c.argv, strings.NewReader(c.stdin), &gout, &gerr)}
	g.stdout = gout.String()
	g.stderr = gerr.String()
	if script.verb == "unweighted-slow" {
		a.stderr = sortedText(a.stderr)
		g.stderr = sortedText(g.stderr)
	}
	return legDifference(a, g), nil
}

func plannerFamilyNames() []string {
	var names []string
	for _, f := range plannerFamilies {
		names = append(names, f.name)
	}
	return names
}

// TestCheckGoPlannerCallsMatchTheAwk: every planner call ci/check_go.sh makes, captured from the script (the test plan and
// the race plan of the root and the nested module, the auth plans, the missing-rows census of the race leg and of
// race-weights-rows, the test, race and auth split cuts, the providersync slices, and both unweighted-slow guards), passes
// the values the awk call passed before PR2a, and the verb answers it as the awk does: the same stdout, stderr (sorted for
// the guard, whose for-in order is the awk's own) and exit code.
func TestCheckGoPlannerCallsMatchTheAwk(t *testing.T) {
	in := newRecordedInputs(t)
	calls := in.capturePlannerCalls(t, readFile(t, in.ci["check_go.sh"]), recordedLists(t), nil)
	for _, p := range in.wiringProblems(t, calls, plannerFamilyNames()) {
		t.Error(p)
	}
	total := 0
	var counts []string
	for _, family := range plannerFamilyNames() {
		counts = append(counts, fmt.Sprintf("%s %d", family, len(calls[family])))
		for i, c := range calls[family] {
			total++
			d, err := in.portDifference(c)
			if err != nil {
				t.Errorf("%s (%s) call %d: %v", family, c.label, i+1, err)
			} else if d != "" {
				t.Errorf("%s (%s) call %d %q: %s", family, c.label, i+1, c.argv, d)
			}
		}
	}
	t.Logf("captured %d planner calls from ci/check_go.sh (%s): each passes the awk call's values and answers as the awk", total, strings.Join(counts, ", "))
}

// The planted control: a flag edited in the extracted check_go.sh text (the race plan's -rk, the nested race plan's -rcap,
// the -cutpart of the cut the auth legs run) is a difference the recording cell names.
func TestCheckGoPlannerCallsSeeAPlantedWiringEdit(t *testing.T) {
	in := newRecordedInputs(t)
	text := readFile(t, in.ci["check_go.sh"])
	lists := recordedLists(t)
	one := map[string][]string{"main-b5b4b8b0836e": lists["main-b5b4b8b0836e"]}
	for _, plant := range []struct {
		name, from, to, family, flag string
	}{
		{"race plan -rk", `-rk "${GO_RACE_BATCH_OVERLAP}"`, "-rk 1.7", "race-plan", "-rk"},
		{"nested race plan -rcap", `else printf '0\n'; fi)"`, `else printf '7\n'; fi)"`, "race-plan", "-rcap"},
		{"auth cut -cutpart", `-cutpart "${part}" -tests "${tests}"`, `-cutpart "${parts}" -tests "${tests}"`, "auth-cut", "-cutpart"},
	} {
		if strings.Count(text, plant.from) != 1 {
			t.Fatalf("%s: ci/check_go.sh holds %q %d times, not once: update this plant", plant.name, plant.from, strings.Count(text, plant.from))
		}
		planted := strings.Replace(text, plant.from, plant.to, 1)
		calls := in.capturePlannerCalls(t, planted, one, map[string]bool{plant.family: true})
		found := false
		for _, p := range in.wiringProblems(t, calls, []string{plant.family}) {
			if strings.Contains(p, ": "+plant.flag+" ") {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: the cell saw no %s difference in the %s calls of the planted check_go.sh", plant.name, plant.flag, plant.family)
		}
	}
}
