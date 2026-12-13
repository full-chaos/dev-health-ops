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
// (and a copy of each /dev/fd or temp-file argument), then runs the verb through this test binary (run, as the built planner
// runs it), so the callers downstream of a call (a part loop, a leg's guard) run on. Each captured call is then checked against
// the verb and flags its site passes (the planner wiring, as PR2a proved them equal to the awk calls they replaced).

const nestedModuleDir = "tests/compatibility/river/nminus1"

// cellVerbEnv set to 1 makes this test binary the planner: the recording stand-in runs a captured call through it.
const cellVerbEnv = "SHARDPLAN_CELL_VERB"

func TestMain(m *testing.M) {
	if os.Getenv(cellVerbEnv) == "1" {
		os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// checkGoPlannerFunctions are the functions of ci/check_go.sh the families run, with what they call.
var checkGoPlannerFunctions = []string{
	"die", "test_leg_listed", "module_go", "auth_go", "load_quality_selection", "quality_filter", "quality_selected",
	"check_test_shard_args", "check_test_shard_plan", "check_test_shard_unweighted_guard", "test_split_listed_names", "test_split_cut_names",
	"test_shard_split_names",
	"race_weights_rows", "race_excluded_filter", "race_leg_weight_cap", "check_race_shard_args", "race_split_part_names",
	"race_shard_packages", "race_providersync_off_rows", "race_providersync_off_legs", "providersync_race_slice", "check_race_shard_plan",
	"go_run_name_ok", "byte_len", "go_run_name_chunks", "go_test_run_chunks",
	"check_race_shard", "check_race_weights_text", "check_race_weights_rows", "check_providersync_race_shard", "auth_leg_args",
	"auth_leg_split_weights", "auth_leg_plan", "auth_leg_units",
	"split_target_prefix", "go_test_name_ok", "discover_providersync_tests", "discover_split_tests", "split_plan_read",
	"plan_providersync_test_shards", "plan_split_test_shards", "integration_package_records", "integration_split_names", "plan_integration_shards",
	"check_integration_shard_plan",
}

// checkGoPlannerSettings are the top-level settings of ci/check_go.sh the functions read, each one line.
var checkGoPlannerSettings = []string{
	"GO_ENV_OFF", "SERIAL_HEAVY_TEST_PACKAGE", "QUALITY_FILTER_ACTIVE", "GO_TEST_WEIGHTS", "GO_TEST_PINS", "GO_TEST_SPLITS",
	"GO_TEST_SPLIT_WEIGHTS", "GO_TEST_APART", "GO_RACE_WEIGHTS_DIR", "GO_RACE_SOLO", "GO_RACE_SPLITS", "GO_RACE_SPLIT_WEIGHTS",
	"GO_RACE_SERIAL_WEIGHTING", "GO_RACE_BATCH_OVERLAP", "GO_RACE_APART", "GO_RACE_EXCLUDED_PACKAGES", "GO_RACE_PROVIDERSYNC_OFF", "AUTH_RACE_SPLITS",
	"AUTH_RACE_SPLIT_WEIGHTS", "AUTH_RACE_INTEGRATION_WEIGHTS", "AUTH_RACE_INTEGRATION_SPLITS", "AUTH_RACE_INTEGRATION_SPLIT_WEIGHTS",
	"SHARD_WEIGHTS_READ", "TEST_DEFW", "GO_TEST_LAX", "GO_RACE_LAX",
	"DEV_HEALTH_GO_PROVIDER_TEST_SHARD_MANIFEST", "DEV_HEALTH_GO_PROVIDER_TEST_WEIGHTS", "DEV_HEALTH_GO_PROVIDER_SHARD_BUDGET",
	"DEV_HEALTH_GO_DAILY_TEST_SHARD_MANIFEST", "DEV_HEALTH_GO_DAILY_TEST_WEIGHTS", "DEV_HEALTH_GO_DAILY_SHARD_BUDGET",
	"DEV_HEALTH_GO_WORKERSERVICE_TEST_SHARD_MANIFEST", "DEV_HEALTH_GO_QAPISERVER_TEST_SHARD_MANIFEST",
	"DEV_HEALTH_GO_REMAINING_TEST_SHARD_MANIFEST", "PROVIDER_INTEGRATION_PACKAGE_KEY", "DAILY_INTEGRATION_PACKAGE_KEY",
	"WORKERSERVICE_INTEGRATION_PACKAGE_KEY", "QAPISERVER_INTEGRATION_PACKAGE_KEY", "REMAINING_INTEGRATION_PACKAGE_KEY", "SPLIT_TEST_TARGETS",
	"DEV_HEALTH_GO_INTEGRATION_SHARD_MANIFEST", "INTEGRATION_ISOLATED_PACKAGE_KEYS",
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
	{"test-guard", false, "printf 'ok  \\tx\\t1s\\n' >\"${TMPDIR}/test.log\"\n(check_test_shard_unweighted_guard 2 13 \"${TMPDIR}/test.log\") >/dev/null 2>&1 || true"},
	{"auth-cut", false, `auth_leg_plan() { cat "${CELL_AUTH_PLANS}/$1"; }` + "\n(auth_leg_units race 1 3) >/dev/null || true\n(auth_leg_units race-integration 1 4) >/dev/null || true"},
	{"providersync", false, "(check_providersync_race_shard 2 3) >/dev/null || true\n(check_providersync_race_shard 4 7 2) >/dev/null || true\n(check_providersync_race_shard 2 7 2) >/dev/null || true"},
	{"race-leg", false, "MODULE_DIRS=(.)\n" + `race_shard_packages() { if [ -z "${5:-}" ]; then cat "${CELL_RACE_ITEMS}"; fi; }` + "\ncheck_providersync_race_shard() { :; }\ncheck_race_shard 1 1 >/dev/null"},
	{"split", false, splitDriver},
	{"integration", false, integrationDriver},
}

// splitDriver plans providersync and each split target (CHAOS-15237) with their discovery I/O stubbed: a package's
// integration build lists plain_test.go and tag_test.go (tag_test.go integration-only), whose top-level tests and tag-only hook
// are the split fixtures (splitFixtures). Each target runs in its own subshell: the recording stand-in keeps a copy of the
// -assign temp file, so split_plan_read finds no assignment and stops the target after its two calls.
const splitDriver = `integration_test_files() {
	declare -gA TEST_FILES_TAGGED=() TEST_FILE_TAG_ONLY=()
	TEST_FILES_TAGGED["$2"]="plain_test.go"$'\n'"tag_test.go"$'\n'
	TEST_FILE_TAG_ONLY["${ROOT}/${2#./}/tag_test.go"]=1
}
scan_listed_go_tests() {
	local k="${2#"${ROOT}/"}"
	k="${k//\//__}"
	declare -gA SCAN_TESTS=() SCAN_RUNS=() SCAN_HOOK=()
	SCAN_TESTS["$2/plain_test.go"]="$(cat "${CELL_SPLIT}/${k}.plain")"$'\n'
	SCAN_TESTS["$2/tag_test.go"]="$(cat "${CELL_SPLIT}/${k}.tag")"$'\n'
}
split_package_hook() { cat "${CELL_SPLIT}/${1//\//__}.hook"; }
(plan_providersync_test_shards) >/dev/null 2>&1 || true
for t in "${SPLIT_TEST_TARGETS[@]}"; do
	(plan_split_test_shards "${t}") >/dev/null 2>&1 || true
done`

// integrationDriver plans and prints the integration shards (CHAOS-15236) with their discovery stubbed: the packages are the keys
// of ci/go_integration_shards.d, a split package runs the test rows of its manifest file and twelve more names, the
// providersync and split-target plans are stubbed to fixed shard counts, and the state reader is a no-op (the recording
// stand-in keeps a copy of the -state temp file, so the state the plan wrote is not the real file). The matrix call still runs.
const integrationDriver = `check_integration_coverage() {
	local f LC_ALL=C
	declare -ga INTEGRATION_PACKAGE_MODULES=() INTEGRATION_PACKAGES=()
	for f in "${ROOT}"/ci/go_integration_shards.d/*.tsv; do
		f="${f##*/}"
		[ "${f}" != "_shards.tsv" ] || continue
		f="${f%.tsv}"
		INTEGRATION_PACKAGE_MODULES+=(.)
		INTEGRATION_PACKAGES+=("./${f//__//}")
	done
}
discover_integration_tagged_tests() {
	local pkg key names
	shift
	declare -gA INTEGRATION_TAGGED_TESTS=() INTEGRATION_UNTAGGED_TESTS=() INTEGRATION_HOOK=()
	for pkg in "$@"; do
		key="${pkg#./}"
		names="$(awk -F'\t' '$1 ~ /^Test/ {print $1}' "${ROOT}/ci/go_integration_shards.d/${key//\//__}.tsv"; printf 'TestZzCell%02d\n' 1 2 3 4 5 6 7 8 9 10 11 12)"
		INTEGRATION_TAGGED_TESTS["${pkg}"]="${names}"$'\n'
	done
}
integration_plan_read() { :; }
plan_providersync_test_shards() { PROVIDER_TEST_SHARD_COUNT=2; }
plan_all_split_test_shards() { DAILY_TEST_SHARD_COUNT=3; WORKERSERVICE_TEST_SHARD_COUNT=4; QAPISERVER_TEST_SHARD_COUNT=5; REMAINING_TEST_SHARD_COUNT=6; }
INTEGRATION_AFFECTED_FILE=/cell/selection.txt
GITHUB_OUTPUT=/cell/github-output
(check_integration_shard_plan) >/dev/null 2>&1 || true`

// recordingPlanner is the stand-in for the built planner: it keeps each call and answers it with the verb (this test binary).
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
	printf '%s\0' "${a}" >>"${call}/orig"
	case "${a}" in
		/dev/fd/*|"${TMPDIR}"/*) cat -- "${a}" >"${call}/file-${i}"; a="${call}/file-${i}" ;;
	esac
	args+=("${a}")
done
printf '%s\0' "${args[@]}" >"${call}/argv"
cat >"${call}/stdin"
SHARDPLAN_CELL_VERB=1 exec "${CELL_SELF}" "${args[@]}" <"${call}/stdin"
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
	orig   []string
	stdin  string
}

// origFlag is the value of a flag as the script passed it, before the stand-in replaced a temp file by its copy.
func (c plannerCall) origFlag(name string) string {
	for i := 1; i+1 < len(c.orig); i++ {
		if c.orig[i] == "-"+name {
			return c.orig[i+1]
		}
	}
	return ""
}

// flags splits the call into its flags (name without the dash) and the arguments after them.
func (c plannerCall) flags() (map[string]string, []string, error) {
	got := map[string]string{}
	i := 1
	for i+1 < len(c.argv) && strings.HasPrefix(c.argv[i], "-") {
		name := strings.TrimPrefix(c.argv[i], "-")
		if _, dup := got[name]; dup && name != "target" && name != "split" {
			return nil, nil, fmt.Errorf("flag -%s given twice", name)
		}
		if _, dup := got[name]; dup {
			got[name] += "\n" + c.argv[i+1]
		} else {
			got[name] = c.argv[i+1]
		}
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
	// The split targets' state (CHAOS-15237): the PREFIX_* declarations the split wrappers and split_plan_read fill.
	declares := regexp.MustCompile("(?ms)^for split_declare_target in .*?^PROVIDER_TEST_SHARD_COUNT=0$").FindString(text)
	if declares == "" {
		t.Fatal("ci/check_go.sh has no split target declarations from the split_declare_target loop to PROVIDER_TEST_SHARD_COUNT=0")
	}
	b.WriteString(declares + "\n")
	denylist := regexp.MustCompile("(?m)^declare -A INTEGRATION_DENYLIST=\\(\\)$").FindString(text)
	if denylist == "" {
		t.Fatal("ci/check_go.sh has no declare -A INTEGRATION_DENYLIST=() line")
	}
	b.WriteString(denylist + "\n")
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
	for _, f := range in.splitFixtures(t) {
		key := strings.ReplaceAll(f.pkg, "/", "__")
		write("split/"+key+".plain", strings.Join(f.plain, "\n"))
		write("split/"+key+".tag", strings.Join(f.tagged, "\n"))
		write("split/"+key+".hook", f.hook)
	}
	tmp := filepath.Join(dir, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	return []string{
		"PATH=" + filepath.Join(dir, "bin") + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + dir, "TMPDIR=" + tmp, "GO_TEST_JSON_DIR=" + filepath.Join(tmp, "json"),
		"CELL_ROOT=" + in.root, "CELL_SELF=" + in.self, "CELL_MOD=" + repoModule, "CELL_NESTED_MOD=" + repoModule + "/" + nestedModuleDir, "CELL_PLANNER=" + planner,
		"CELL_LIST=" + write("list.txt", lineText(importPathsOf(keys))), "CELL_AUTH_LIST=" + write("auth.txt", lineText(importPathsOf(auth))),
		"CELL_AUTH_RACE_LIST=" + write("auth-race.txt", lineText(importPathsOf(authRace))), "CELL_NAMES=" + filepath.Join(dir, "names"),
		"CELL_PS_JSON=" + write("ps.json", lineText(stream)), "CELL_TEST_PLAN=" + write("test-plan.txt", lineText(testPlan)),
		"CELL_RACE_ITEMS=" + write("race-items.txt", lineText(raceItems)), "CELL_AUTH_PLANS=" + filepath.Join(dir, "auth-plans"),
		"CELL_SPLIT=" + filepath.Join(dir, "split"),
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
			orig := strings.Split(strings.TrimSuffix(readFile(t, filepath.Join(r.record, d, "orig")), "\x00"), "\x00")
			stdin := readFile(t, filepath.Join(r.record, d, "stdin"))
			calls[r.family] = append(calls[r.family], plannerCall{family: r.family, label: r.label, argv: argv, orig: orig, stdin: stdin})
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

// wantCall is the verb and the flags a site passes (each named like the awk variable it replaced in PR2a). "@stream" is the rows of
// ci/go_race_weights.d (race_weights_rows), "@rows:<key>" the rows of one race split package (name and seconds).
type wantCall struct {
	verb  string
	flags map[string]string
	stdin string
}

// expectedPlannerCalls are the calls each family makes, in call order, with the values the awk calls passed before PR2a.
func (in recordedInputs) expectedPlannerCalls(t *testing.T, calls map[string][]plannerCall) map[string][]wantCall {
	t.Helper()
	ci := in.ci
	nested := repoModule + "/" + nestedModuleDir
	expected := map[string][]wantCall{}
	add := func(family, verb string, flags map[string]string) {
		expected[family] = append(expected[family], wantCall{verb: verb, flags: flags})
	}
	// CHAOS-15234: the test plan is one test-plan call over the modules' listings, framed by "#module" lines.
	testPlan := func(label string) wantCall {
		keys := recordedLists(t)[label]
		if label == currentWeightsLabel {
			keys = in.currentWeightKeys(t)
		}
		return wantCall{verb: "test-plan", flags: map[string]string{"shard": "2", "count": "13", "weights": ci["go_test_weights.tsv"],
			"pin": ci["go_test_pins.tsv"], "splits": ci["go_test_splits.tsv"], "tests": ci["go_test_split_weights.tsv"], "tapart": ci["go_test_apart.tsv"],
			"serial": repoModule + "/internal/gqlgenguard", "defw": "1", "filtered": "0"},
			stdin: "#module\t.\t" + repoModule + "\n" + lineText(importPathsOf(keys)) + "#module\t" + nestedModuleDir + "\t" + nested + "\n" + nested + "\n"}
	}
	for _, c := range calls["test-plan"] {
		expected["test-plan"] = append(expected["test-plan"], testPlan(c.label))
	}
	guard := wantCall{verb: "test-unweighted-slow", flags: map[string]string{"weights": ci["go_test_weights.tsv"], "thresh": "30",
		"failthresh": "45", "label": "ci/go_test_weights.tsv", "partial": "", "warnonly": ""}}
	expected["test-guard"] = []wantCall{testPlan(currentWeightsLabel), guard}
	raceFlags := func(shard int, part string, nestedPlan bool) map[string]string {
		flags := map[string]string{"mod": repoModule, "shard": strconv.Itoa(shard), "count": "16", "weights": "@stream", "solo": ci["go_race_solo.tsv"],
			"part": part, "legs": "0", "splits": ci["go_race_splits.tsv"], "tests": ci["go_race_split_weights.tsv"], "rserial": "1", "rk": "3.5",
			"apart": ci["go_race_apart.tsv"], "rcap": legWeightCap(16)}
		if nestedPlan {
			flags["mod"], flags["apart"], flags["rcap"] = nested, "", "0"
		}
		return flags
	}
	// Per recorded list: leg 3's root plan and solo plan, the providersync off-leg scan (one root plan of all 16 legs, -legs 1,
	// while ci/go_race_providersync_off.tsv has a row), then leg 3's nested plan and solo plan.
	scan := len(tableRows(t, ci["go_race_providersync_off.tsv"])) > 0
	for i, c := range calls["race-plan"] {
		if i > 0 && calls["race-plan"][i-1].label == c.label {
			continue
		}
		add("race-plan", "plan", raceFlags(3, "", false))
		add("race-plan", "plan", raceFlags(3, "solo", false))
		if scan {
			flags := raceFlags(0, "", false)
			flags["legs"] = "1"
			add("race-plan", "plan", flags)
		}
		add("race-plan", "plan", raceFlags(3, "", true))
		add("race-plan", "plan", raceFlags(3, "solo", true))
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
	// The part rows: a first test-split-rows with an empty set, then one with the security set (the stub's empty one).
	rows := []wantCall{
		{verb: "test-split-rows", flags: map[string]string{"module": ".", "fresh": "/dev/null"}},
		{verb: "test-split-rows", flags: map[string]string{"module": ".", "fresh": "@text:\n", "freshlabel": "/dev/null"}},
	}
	expected["test-cut"], expected["@cut"] = append(rows, expected["@cut"]...), nil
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
	// Leg 2 of 3 plans 3 slices; leg 4 of 7 with leg 2 off plans the 6 slices of the other legs; leg 2 of 7, off, plans none.
	for _, n := range []int{3, 6} {
		for s := 1; s <= n; s++ {
			add("providersync", "providersync", map[string]string{"shard": strconv.Itoa(s), "count": strconv.Itoa(n), "weights": ci["go_providersync_race_weights.tsv"]})
		}
		add("providersync", "unweighted-slow", map[string]string{"weights": ci["go_providersync_race_weights.tsv"], "thresh": "30", "failthresh": "45", "summary": "",
			"label": "ci/go_providersync_race_weights.tsv"})
	}
	add("race-leg", "missing-rows", map[string]string{"mod": repoModule, "weights": "@stream"})
	splitItems(t, ci["go_race_splits.tsv"], func(key string, part int, parts string) string {
		add("race-leg", "cut", map[string]string{"cutkey": key, "cutparts": parts, "cutpart": strconv.Itoa(part), "restpart": parts,
			"tests": ci["go_race_split_weights.tsv"]})
		add("race-leg", "unweighted-slow", map[string]string{"weights": "@rows:" + key, "thresh": "30", "failthresh": "45", "summary": "",
			"rowprefix": key + "\t", "rowunit": "s", "label": "ci/go_race_split_weights.tsv (" + key + ")"})
		return key
	})
	for _, f := range in.splitFixtures(t) {
		add("split", "split-manifest", map[string]string{"target": f.target, "manifest": f.manifest})
		flags := map[string]string{"target": f.target, "prefix": f.prefix, "manifest": f.manifest, "unfiltered": f.hook, "assign": "@any"}
		switch f.target {
		case "providersync":
			flags["weights"], flags["budget"] = filepath.Join(in.root, "ci", "go_providersync_test_weights.tsv"), "99000"
		case "daily":
			flags["weights"], flags["budget"] = filepath.Join(in.root, "ci", "go_daily_test_weights.tsv"), "99000"
		}
		var records []string
		for _, n := range f.plain {
			records = append(records, n+"\tordinary")
		}
		for _, n := range f.tagged {
			records = append(records, n+"\tintegration")
		}
		sort.Strings(records)
		expected["split"] = append(expected["split"], wantCall{verb: "split-plan", flags: flags, stdin: lineText(records)})
	}
	// CHAOS-15236: the integration shard plan is three calls: the check, the plan (the names of the split packages and the
	// state file it writes) and the matrix (the same state file, the split shard counts, the selection and GITHUB_OUTPUT).
	packages, names := in.integrationFixture(t)
	manifest := filepath.Join(in.root, "ci", "go_integration_shards.d")
	targets := "providersync=internal/providersync\ndaily=internal/jobs/metrics/daily\nworkerservice=internal/workerservice\nqueryapiserver=internal/queryapi/server\nremaining=internal/jobs/metrics/remaining"
	isolated := " internal/workerservice internal/queryapi/server internal/jobs/metrics/remaining "
	expected["integration"] = []wantCall{
		{verb: "integration-check", flags: map[string]string{"manifest": manifest, "isolated": isolated, "deny": "", "target": targets}, stdin: packages},
		{verb: "integration-plan", flags: map[string]string{"manifest": manifest, "isolated": isolated, "deny": "", "target": targets, "names": "@text:" + names, "state": "@any"}, stdin: packages},
		{verb: "integration-matrix", flags: map[string]string{"state": "@any", "split": "providersync=2\ndaily=3\nworkerservice=4\nqueryapiserver=5\nremaining=6",
			"selection": "/cell/selection.txt", "github-output": "/cell/github-output"}},
	}
	return expected
}

// integrationFixture is what the integration driver feeds the plan: the package records (one "module<TAB>./dir" line a file of
// ci/go_integration_shards.d, in file name order, as the driver's glob lists them) and the names of the split packages (one
// "key<TAB>name" line each: the test rows of the package file, then the twelve names the stub adds).
func (in recordedInputs) integrationFixture(t *testing.T) (string, string) {
	t.Helper()
	dir := filepath.Join(in.root, "ci", "go_integration_shards.d")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var packages, names []string
	for _, e := range entries {
		file, ok := strings.CutSuffix(e.Name(), ".tsv")
		if !ok || file == "_shards" {
			continue
		}
		key := strings.ReplaceAll(file, "__", "/")
		packages = append(packages, ".\t./"+key)
		split := false
		var rows []string
		for _, f := range tableRows(t, filepath.Join(dir, e.Name())) {
			split = split || f[0] == "split-by-test"
			if strings.HasPrefix(f[0], "Test") {
				rows = append(rows, f[0])
			}
		}
		if !split {
			continue
		}
		for i := 1; i <= 12; i++ {
			rows = append(rows, fmt.Sprintf("TestZzCell%02d", i))
		}
		for _, n := range rows {
			names = append(names, key+"\t"+n)
		}
	}
	return lineText(packages), lineText(names)
}

// splitFixture is the discovered tests of one target the split family plans: its untagged and integration-tagged top-level
// tests and its tag-only hook.
type splitFixture struct {
	target   string
	prefix   string
	pkg      string
	manifest string
	hook     string
	plain    []string
	tagged   []string
}

// splitFixtures are the targets in the order check_go.sh plans them. The tagged tests of providersync and daily are the rows
// of their measured weights plus four unmeasured ones, so each plan stays under its budget and every row names a discovered test.
func (in recordedInputs) splitFixtures(t *testing.T) []splitFixture {
	t.Helper()
	var measured, daily []string
	for _, f := range tableRows(t, filepath.Join(in.root, "ci", "go_providersync_test_weights.tsv")) {
		measured = append(measured, f[0])
	}
	for _, f := range tableRows(t, filepath.Join(in.root, "ci", "go_daily_test_weights.tsv")) {
		daily = append(daily, f[0])
	}
	names := func(kind string, n int) []string {
		var out []string
		for i := 0; i < n; i++ {
			out = append(out, fmt.Sprintf("TestZzSplit%s%02d", kind, i))
		}
		return out
	}
	return []splitFixture{
		{"providersync", "PROVIDER", "internal/providersync", filepath.Join(in.root, "ci", "go_providersync_test_shards.tsv"), "internal/providersync/zz_integration_test.go TestMain", names("Plain", 3), append(measured, names("Tagged", 4)...)},
		{"daily", "DAILY", "internal/jobs/metrics/daily", filepath.Join(in.root, "ci", "go_daily_test_shards.tsv"), "", names("Plain", 3), append(daily, names("Tagged", 4)...)},
		{"workerservice", "WORKERSERVICE", "internal/workerservice", filepath.Join(in.root, "ci", "go_workerservice_test_shards.tsv"), "", names("Plain", 2), names("Tagged", 6)},
		{"queryapiserver", "QAPISERVER", "internal/queryapi/server", filepath.Join(in.root, "ci", "go_queryapi_server_test_shards.tsv"), "", names("Plain", 2), names("Tagged", 6)},
		{"remaining", "REMAINING", "internal/jobs/metrics/remaining", filepath.Join(in.root, "ci", "go_remaining_test_shards.tsv"), "internal/jobs/metrics/remaining/zz_integration_test.go init", names("Plain", 2), names("Tagged", 6)},
	}
}

// wiringProblems checks each captured call against the expected call of its site: the same verb, the same flags with the
// same values, and the -json file argument of a guard.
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
			if len(got) == 0 {
				continue
			}
			got, wants = got[:min(len(got), len(wants))], wants[:min(len(got), len(wants))]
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
					problems = append(problems, fmt.Sprintf("%s: -%s %q, which the site does not pass", name, flag, value))
				case expect == "@any":
					// A temp file the site makes (split-plan -assign): the recording stand-in keeps a copy, so only its presence is checked.
				case expect == "@stream":
					if sortedText(readFile(t, value)) != stream {
						problems = append(problems, fmt.Sprintf("%s: -%s is not the rows of ci/go_race_weights.d", name, flag))
					}
				case strings.HasPrefix(expect, "@text:"):
					if readFile(t, value) != strings.TrimPrefix(expect, "@text:") {
						problems = append(problems, fmt.Sprintf("%s: -%s %q does not hold %q", name, flag, value, strings.TrimPrefix(expect, "@text:")))
					}
				case strings.HasPrefix(expect, "@rows:"):
					if readFile(t, value) != keyRows(strings.TrimPrefix(expect, "@rows:")) {
						problems = append(problems, fmt.Sprintf("%s: -%s is not the rows of %s", name, flag, strings.TrimPrefix(expect, "@rows:")))
					}
				case value != expect:
					problems = append(problems, fmt.Sprintf("%s: -%s %q, the site passes %q", name, flag, value, expect))
				}
			}
			for flag, value := range w.flags {
				if _, ok := flags[flag]; !ok {
					problems = append(problems, fmt.Sprintf("%s: no -%s, the site passes %q", name, flag, value))
				}
			}
			if want := map[string]int{"unweighted-slow": 1, "test-unweighted-slow": 2}[w.verb]; len(rest) != want {
				problems = append(problems, fmt.Sprintf("%s: %d argument(s) after the flags, want %d", name, len(rest), want))
			}
			if w.stdin != "" && c.stdin != w.stdin {
				problems = append(problems, fmt.Sprintf("%s: stdin is not the records the site feeds (%d bytes, want %d; first difference %s)", name, len(c.stdin), len(w.stdin), firstDifference(c.stdin, w.stdin)))
			}
		}
		if family == "integration" && len(got) == 3 {
			if plan, matrix := got[1].origFlag("state"), got[2].origFlag("state"); plan == "" || plan != matrix {
				problems = append(problems, fmt.Sprintf("integration: -state of the matrix %q is not the state file %q the plan writes", matrix, plan))
			}
		}
	}
	sort.Strings(problems)
	return problems
}

// firstDifference names where two texts first differ: the byte offset and what each holds there.
func firstDifference(got, want string) string {
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	cut := func(s string) string { return strconv.Quote(s[i:min(len(s), i+60)]) }
	return fmt.Sprintf("at %d: %s, want %s", i, cut(got), cut(want))
}

func plannerFamilyNames() []string {
	var names []string
	for _, f := range plannerFamilies {
		names = append(names, f.name)
	}
	return names
}

// TestCheckGoPlannerCallsPassTheWiredValues: every planner call ci/check_go.sh makes, captured from the script (the test plan
// over the framed module listings, the race plan of the root and the nested module, the auth plans, the missing-rows census of
// the race leg and of race-weights-rows, the integration check, plan and matrix, the test split rows, the test, race and auth split cuts, the providersync slices, both
// unweighted-slow guards of the race legs and the test-unweighted-slow guard of the test legs), is the verb its site calls with
// the values the awk call passed before PR2a (CHAOS-15234: the test-leg verbs with the values the bash used).
func TestCheckGoPlannerCallsPassTheWiredValues(t *testing.T) {
	t.Parallel()
	in := newRecordedInputs(t)
	calls := in.capturePlannerCalls(t, readFile(t, in.ci["check_go.sh"]), recordedLists(t), nil)
	for _, p := range in.wiringProblems(t, calls, plannerFamilyNames()) {
		t.Error(p)
	}
	total := 0
	var counts []string
	for _, family := range plannerFamilyNames() {
		counts = append(counts, fmt.Sprintf("%s %d", family, len(calls[family])))
		total += len(calls[family])
	}
	t.Logf("captured %d planner calls from ci/check_go.sh (%s): each passes its site's values", total, strings.Join(counts, ", "))
}

// The planted control: a flag edited in the extracted check_go.sh text (the race plan's -rk, the nested race plan's -rcap,
// the -cutpart of the cut the auth legs run, the test plan's -filtered, -defw and frame, the security set of the test split rows,
// the test guard's -failthresh and -warnonly) is a difference the recording cell names.
func TestCheckGoPlannerCallsSeeAPlantedWiringEdit(t *testing.T) {
	t.Parallel()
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
		{"test plan -filtered", `-filtered "${QUALITY_FILTER_ACTIVE}"`, "-filtered 1", "test-plan", "-filtered"},
		{"test plan frame", `"${listing}"$'\n'`, `"${listing}"`, "test-plan", "stdin"},
		{"test split rows -fresh", `-fresh <(printf '%s\n' "${SECURITY_FRESH_SET}")`, "-fresh /dev/null", "test-cut", "-fresh"},
		{"test guard -failthresh", `-failthresh "${DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS:-45}"`, "-failthresh 46", "test-guard", "-failthresh"},
		{"test plan -defw", `-defw "${TEST_DEFW:-1}"`, "-defw 7", "test-plan", "-defw"},
		{"test guard -warnonly", `-warnonly "${SHARD_WEIGHTS_READ:-}"`, "-warnonly 1", "test-guard", "-warnonly"},
		{"providersync -budget", `-budget "${DEV_HEALTH_GO_PROVIDER_SHARD_BUDGET}"`, "-budget 99001", "split", "-budget"},
		{"daily -weights", `-weights "${DEV_HEALTH_GO_DAILY_TEST_WEIGHTS}"`, "-weights /dev/null", "split", "-weights"},
		{"daily -budget", `-budget "${DEV_HEALTH_GO_DAILY_SHARD_BUDGET}"`, "-budget 99001", "split", "-budget"},
		{"providersync -unfiltered", `-unfiltered "${PROVIDER_UNFILTERED}"`, `-unfiltered ""`, "split", "-unfiltered"},
		{"split -prefix", `-prefix "${prefix}"`, "-prefix DAILY", "split", "-prefix"},
		{"split plan -manifest", `-manifest "${!manifest_var}" -unfiltered`, `-manifest "${DEV_HEALTH_GO_DAILY_TEST_SHARD_MANIFEST}" -unfiltered`, "split", "-manifest"},
		{"providersync records", `"${PROVIDER_TEST_CLASS[${test_name}]}"`, `"integration"`, "split", "stdin"},
		{"integration -manifest", `-manifest "${DEV_HEALTH_GO_INTEGRATION_SHARD_MANIFEST}"`, `-manifest "${ROOT}/ci"`, "integration", "-manifest"},
		{"integration -isolated", `-isolated "${INTEGRATION_ISOLATED_PACKAGE_KEYS}"`, `-isolated ""`, "integration", "-isolated"},
		{"integration -deny", `-deny "${!INTEGRATION_DENYLIST[*]}"`, `-deny "x"`, "integration", "-deny"},
		{"integration -target", `-target "daily=${DAILY_INTEGRATION_PACKAGE_KEY}"`, `-target "daily=${WORKERSERVICE_INTEGRATION_PACKAGE_KEY}"`, "integration", "-target"},
		{"integration -names", `-names "${names}"`, `-names /dev/null`, "integration", "-names"},
		{"integration records", `printf '%s\t%s\n' "${INTEGRATION_PACKAGE_MODULES[${index}]}"`, `printf '%s %s\n' "${INTEGRATION_PACKAGE_MODULES[${index}]}"`, "integration", "stdin"},
		{"integration -state hand-off", `-state "${INTEGRATION_PLAN_STATE}"`, `-state "${TMPDIR}/zz-state"`, "integration", "-state"},
		{"integration plan -state", `-state "${state}"`, `-state "${TMPDIR}/zz-state"`, "integration", "-state"},
		{"integration -split", `-split "daily=${DAILY_TEST_SHARD_COUNT}"`, `-split "daily=${REMAINING_TEST_SHARD_COUNT}"`, "integration", "-split"},
		{"integration -selection", `-selection "${INTEGRATION_AFFECTED_FILE}"`, `-selection "${GITHUB_OUTPUT}"`, "integration", "-selection"},
		{"integration -github-output", `-github-output "${GITHUB_OUTPUT}"`, `-github-output "${INTEGRATION_AFFECTED_FILE}"`, "integration", "-github-output"},
	} {
		// Each plant is its own capture: the plants run side by side.
		t.Run(plant.name, func(t *testing.T) {
			t.Parallel()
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
		})
	}
}

// CHAOS-15209 S3b: when the artifact was read (SHARD_WEIGHTS_READ=1) the test plan passes -defw 20 (test-plan gives it to the
// root module only; a nested module keeps 1), the split cuts of the test and race legs pass the artifact-origin rows file as
// -lax-tests, the race part guard passes -warn-only 1, and the test guard passes -warnonly 1 and the artifact label. The settings are planted in the extracted check_go.sh text, as the wiring plants above.
func TestCheckGoPlannerCallsPassTheArtifactValuesWhenTheArtifactIsRead(t *testing.T) {
	t.Parallel()
	in := newRecordedInputs(t)
	text := readFile(t, in.ci["check_go.sh"])
	for from, to := range map[string]string{
		"\nSHARD_WEIGHTS_READ=\"\"\n": "\nSHARD_WEIGHTS_READ=1\n",
		"\nTEST_DEFW=1\n":             "\nTEST_DEFW=20\n",
		"\nGO_TEST_LAX=\"\"\n":        "\nGO_TEST_LAX=/cell/test-lax.tsv\n",
		"\nGO_RACE_LAX=\"\"\n":        "\nGO_RACE_LAX=/cell/race-lax.tsv\n",
	} {
		if strings.Count(text, from) != 1 {
			t.Fatalf("ci/check_go.sh holds the line %q %d times, not once", strings.TrimSpace(from), strings.Count(text, from))
		}
		text = strings.Replace(text, from, to, 1)
	}
	lists := recordedLists(t)
	one := map[string][]string{"main-b5b4b8b0836e": lists["main-b5b4b8b0836e"]}
	calls := in.capturePlannerCalls(t, text, one, map[string]bool{"test-plan": true, "test-cut": true, "race-leg": true, "test-guard": true})
	for i, c := range calls["test-plan"] {
		if flags, _, err := c.flags(); err != nil || flags["defw"] != "20" {
			t.Errorf("test-plan call %d: -defw %q (%v), want 20", i+1, flags["defw"], err)
		}
	}
	if len(calls["test-plan"]) == 0 || len(calls["test-cut"]) == 0 || len(calls["race-leg"]) == 0 || len(calls["test-guard"]) == 0 {
		t.Fatalf("a family captured no call: test-plan %d, test-cut %d, race-leg %d, test-guard %d", len(calls["test-plan"]), len(calls["test-cut"]),
			len(calls["race-leg"]), len(calls["test-guard"]))
	}
	guards := 0
	for _, c := range calls["test-guard"] {
		if c.argv[0] != "test-unweighted-slow" {
			continue
		}
		guards++
		flags, _, err := c.flags()
		if err != nil || flags["warnonly"] != "1" || flags["label"] != "ci/go_test_weights.tsv (the shard-weights artifact over it)" {
			t.Errorf("test guard %v: -warnonly %q, -label %q (%v), want 1 and the artifact label", c.argv, flags["warnonly"], flags["label"], err)
		}
	}
	if guards != 1 {
		t.Errorf("the test-guard family made %d test-unweighted-slow call(s), want 1", guards)
	}
	for _, c := range calls["test-cut"] {
		if c.argv[0] != "cut" {
			continue
		}
		if flags, _, err := c.flags(); err != nil || flags["lax-tests"] != "/cell/test-lax.tsv" {
			t.Errorf("test cut %v: -lax-tests %q (%v), want the artifact-origin rows file", c.argv, flags["lax-tests"], err)
		}
	}
	for _, c := range calls["race-leg"] {
		flags, _, err := c.flags()
		switch c.argv[0] {
		case "cut":
			if err != nil || flags["lax-tests"] != "/cell/race-lax.tsv" {
				t.Errorf("race cut %v: -lax-tests %q (%v), want the artifact-origin rows file", c.argv, flags["lax-tests"], err)
			}
		case "unweighted-slow":
			if err != nil || flags["warn-only"] != "1" {
				t.Errorf("race part guard %v: -warn-only %q (%v), want 1", c.argv, flags["warn-only"], err)
			}
		}
	}
}
