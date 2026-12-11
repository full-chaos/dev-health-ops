package checkgo_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/cienv"
)

// CHAOS-10289: a package listed in ci/go_race_solo.tsv is left out of the weight-balanced split of the race plan (shardplan),
// and ci/check_go.sh runs it last, in its own `go test -race`, in the leg that is lightest after the split. The committed
// file has no row now. These guards drive the real planner and the real check_go.sh (a stand-in `go test` records its calls).

func soloExec(t *testing.T, dir string, env []string, stdin string, name string, args ...string) (string, string, error) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = cienv.Scrubbed(env...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	return out.String(), errb.String(), err
}

func soloRows(t *testing.T, path string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]string{}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.TrimSpace(l) == "" || strings.HasPrefix(l, "#") {
			continue
		}
		k, v, _ := strings.Cut(l, "\t")
		rows[k] = v
	}
	return rows
}

// raceModulePackages is `go list ./...` of the root module without internal/providersync, the set the race legs split.
func raceModulePackages(t *testing.T, root string) (string, []string) {
	t.Helper()
	env := []string{"GOWORK=off", "GOFLAGS=-mod=readonly"}
	mod, errs, err := soloExec(t, root, env, "", "go", "list", "-m")
	if err != nil {
		t.Fatalf("go list -m: %v\n%s", err, errs)
	}
	mod = strings.TrimSpace(mod)
	out, errs, err := soloExec(t, root, env, "", "go", "list", "./...")
	if err != nil {
		t.Fatalf("go list ./...: %v\n%s", err, errs)
	}
	var pkgs []string
	for _, p := range strings.Fields(out) {
		if p != mod+"/internal/providersync" {
			pkgs = append(pkgs, p)
		}
	}
	return mod, pkgs
}

// shardPlan is the race plan of shard of count over pkgs (shardplan.Plan, the planner check_go.sh runs); part "solo" is the
// solo part. weights and solo name files: "" is no file, a missing file reads as empty, as cmd/shardplan reads a table flag.
func shardPlan(t *testing.T, mod string, pkgs []string, shard, count int, weights, solo, part string) []string {
	t.Helper()
	r := shardplan.Plan(shardplan.Config{Mod: mod, Shard: fmt.Sprint(shard), Count: fmt.Sprint(count), Part: part,
		Weights: planTable(t, weights), Solo: planTable(t, solo)}, strings.Join(pkgs, "\n")+"\n")
	if r.Code != 0 {
		t.Fatalf("shardplan plan %d/%d: exit %d\n%s", shard, count, r.Code, r.Stderr)
	}
	return strings.Fields(r.Stdout)
}

// planTable is the table a planner flag names, read as cmd/shardplan reads it.
func planTable(t *testing.T, path string) shardplan.Table {
	t.Helper()
	if path == "" {
		return shardplan.Table{}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return shardplan.Table{Path: path}
	}
	return shardplan.Table{Path: path, Text: string(b)}
}

func TestFixturescliSharesTheRaceSplit(t *testing.T) {
	root := repoRoot(t)
	solo := filepath.Join(root, "ci", "go_race_solo.tsv")
	if _, ok := soloRows(t, solo)["internal/fixturescli"]; ok {
		t.Fatalf("ci/go_race_solo.tsv still pins internal/fixturescli: its race time no longer depends on its co-tenants")
	}
	weightsPath := mergedWeights(t, root)
	if _, ok := soloRows(t, weightsPath)["internal/fixturescli"]; !ok {
		t.Fatalf("ci/go_race_weights.d has no internal/fixturescli file")
	}
	mod, pkgs := raceModulePackages(t, root)
	target := mod + "/internal/fixturescli"
	if !contains(pkgs, target) {
		t.Fatalf("%s is not a package of the module", target)
	}
	for count := 1; count <= 4; count++ {
		var shared, alone []string
		for k := 1; k <= count; k++ {
			shared = append(shared, shardPlan(t, mod, pkgs, k, count, weightsPath, solo, "")...)
			alone = append(alone, shardPlan(t, mod, pkgs, k, count, weightsPath, solo, "solo")...)
		}
		if contains(alone, target) {
			t.Fatalf("count %d: solo parts %v hold %s, want it in the shared split", count, alone, target)
		}
		if !contains(shared, target) {
			t.Fatalf("count %d: %s is not in a shared split", count, target)
		}
		if !sameMultiset(append(append([]string{}, shared...), alone...), pkgs) {
			t.Fatalf("count %d: the shared and solo parts are not a partition of the package list", count)
		}
	}
}

func TestRaceShardWithoutASoloFileSplitsEveryPackageAsBefore(t *testing.T) {
	root := repoRoot(t)
	weights := mergedWeights(t, root)
	mod, pkgs := raceModulePackages(t, root)
	missing := filepath.Join(t.TempDir(), "none.tsv")
	for _, count := range []int{2, 3} {
		for k := 1; k <= count; k++ {
			with := shardPlan(t, mod, pkgs, k, count, weights, missing, "")
			without := shardPlan(t, mod, pkgs, k, count, weights, "", "")
			if !reflect.DeepEqual(with, without) {
				t.Fatalf("count %d shard %d: a missing solo file changes the split", count, k)
			}
			if got := shardPlan(t, mod, pkgs, k, count, weights, missing, "solo"); len(got) != 0 {
				t.Fatalf("count %d shard %d: solo part %v with no solo rows", count, k, got)
			}
		}
	}
}

func TestSoloSplitIsAPartitionWhateverTheRowsAndWeightsSay(t *testing.T) {
	dir := t.TempDir()
	var pkgs []string
	for i := 0; i < 23; i++ {
		pkgs = append(pkgs, fmt.Sprintf("m/p%d", i))
	}
	solo := filepath.Join(dir, "solo.tsv")
	weights := filepath.Join(dir, "w.tsv")
	if err := os.WriteFile(solo, []byte("# c\np3\tr\np4\tr\np22\tr\nnot-a-package\tr\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(weights, []byte("p3\t100000\np4\t0\np5\t-7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, count := range []int{1, 2, 4, 7} {
		var shared, alone []string
		for k := 1; k <= count; k++ {
			shared = append(shared, shardPlan(t, "m", pkgs, k, count, weights, solo, "")...)
			alone = append(alone, shardPlan(t, "m", pkgs, k, count, weights, solo, "solo")...)
		}
		sort.Strings(alone)
		if !reflect.DeepEqual(alone, []string{"m/p22", "m/p3", "m/p4"}) {
			t.Fatalf("count %d: solo parts %v", count, alone)
		}
		if !sameMultiset(append(append([]string{}, shared...), alone...), pkgs) {
			t.Fatalf("count %d: not a partition", count)
		}
	}
}

// soloStandInGo records every `go test` of check_go.sh and answers `go test -list` with the providersync weights file's
// test names; every other go subcommand is the real go.
const soloStandInGo = `#!/usr/bin/env bash
if [ "$1" != "test" ]; then exec "%s" "$@"; fi
case " $* " in *" -list "*)
  cat "${FAKE_GO_LISTING}"
  exit 0 ;;
esac
printf '%%s\t%%s\n' "$PWD" "$*" >> "${FAKE_GO_LOG}"
case " $* " in *" -json "*) printf '{"Action":"pass","Package":"p","Test":"TestFake","Elapsed":0.01}\n' ;; esac
exit 0
`

func TestRaceLegRunsItsSoloPackageLastAndInItsOwnGoTest(t *testing.T) {
	root := repoRoot(t)
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	mod, _ := raceModulePackages(t, root)
	target := mod + "/internal/fixturescli"
	soloFile := filepath.Join(t.TempDir(), "solo.tsv")
	if err := os.WriteFile(soloFile, []byte("internal/fixturescli\tstand-in solo row\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	weights, err := os.ReadFile(filepath.Join(root, "ci", "go_providersync_race_weights.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	var listing []string
	for _, l := range strings.Split(string(weights), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			listing = append(listing, strings.SplitN(l, "\t", 2)[0])
		}
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(fmt.Sprintf(soloStandInGo, realGo)), 0o755); err != nil {
		t.Fatal(err)
	}
	// CHAOS-13833: a race leg cuts its race split packages by ci/go_race_split_weights.tsv; the listing names their rows too.
	listing = append(listing, raceSplitRowNames(t, root)...)
	listPath := filepath.Join(dir, "listing.txt")
	if err := os.WriteFile(listPath, []byte(strings.Join(listing, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	owners := 0
	for shard := 1; shard <= 3; shard++ {
		log := filepath.Join(dir, fmt.Sprintf("calls-%d.log", shard))
		if err := os.WriteFile(log, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		env := []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "FAKE_GO_LOG=" + log, "FAKE_GO_LISTING=" + listPath, "TMPDIR=" + dir, "GO_RACE_SOLO=" + soloFile, "GO_TEST_JSON_DIR=" + filepath.Join(dir, "json")}
		stdout, errs, err := soloExec(t, root, env, "", "bash", "ci/check_go.sh", "ci-leg", "race", fmt.Sprint(shard), "3")
		if err != nil {
			t.Fatalf("race leg %d/3 failed: %v\n%s\n%s", shard, err, stdout, errs)
		}
		b, _ := os.ReadFile(log)
		var calls, cwds []string
		for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			cwd, args, _ := strings.Cut(l, "\t")
			cwds, calls = append(cwds, cwd), append(calls, args)
		}
		var carrying []int
		for i, c := range calls {
			if contains(strings.Fields(c), target) {
				carrying = append(carrying, i)
			}
		}
		if len(carrying) == 0 {
			continue
		}
		owners++
		if len(carrying) != 1 {
			t.Fatalf("shard %d: %s runs %d times in one leg: %v", shard, target, len(carrying), calls)
		}
		soloAt := carrying[0]
		if err := soloComesLast(soloAt, calls, cwds, root); err != nil {
			t.Fatalf("shard %d: %v", shard, err)
		}
		var pkgsOfCall []string
		for _, w := range strings.Fields(calls[soloAt]) {
			if strings.HasPrefix(w, mod) {
				pkgsOfCall = append(pkgsOfCall, w)
			}
		}
		if !reflect.DeepEqual(pkgsOfCall, []string{target}) {
			t.Fatalf("shard %d: the solo go test names %v, want only %s", shard, pkgsOfCall, target)
		}
		if !strings.Contains(" "+calls[soloAt]+" ", " -race ") {
			t.Fatalf("shard %d: the solo go test is not a -race run: %s", shard, calls[soloAt])
		}
		if !strings.Contains(stdout, "solo, alone") {
			t.Fatalf("shard %d: the leg log does not say it ran a solo package: %s", shard, stdout)
		}
	}
	if owners != 1 {
		t.Fatalf("exactly one race leg of three runs the solo package, got %d", owners)
	}
}

func TestRaceSoloCensusNamesEachDefect(t *testing.T) {
	root := repoRoot(t)
	census := func(text string, absent bool) (string, error) {
		path := filepath.Join(t.TempDir(), "solo.tsv")
		if !absent {
			if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		_, errs, err := soloExec(t, root, []string{"GO_RACE_SOLO=" + path}, "", "bash", "ci/check_go.sh", "race-weights-rows")
		return errs, err
	}
	green, err := os.ReadFile(filepath.Join(root, "ci", "go_race_solo.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	if errs, err := census(string(green), false); err != nil {
		t.Fatalf("the committed solo file fails the census: %v\n%s", err, errs)
	}
	if errs, err := census("# comments only\n\n", false); err != nil {
		t.Fatalf("a comments-only solo file fails the census: %v\n%s", err, errs)
	}
	for _, c := range []struct{ name, text, want string }{
		{"no weights row", "internal/zz-no-weights-row\treason\n", "no file in ci/go_race_weights.d"},
		{"listed twice", "internal/fixturescli\ta\ninternal/fixturescli\tb\n", "twice"},
		{"unsorted", "internal/storage/clickhouse\ta\ninternal/fixturescli\tb\n", "not sorted"},
		{"providersync", "internal/providersync\ta\n", "cannot be solo"},
	} {
		errs, err := census(c.text, false)
		if err == nil || !strings.Contains(errs, c.want) {
			t.Errorf("%s: want a failure containing %q, got err=%v\n%s", c.name, c.want, err, errs)
		}
	}
	errs, err := census("", true)
	if err == nil || !strings.Contains(errs, "race solo file missing") {
		t.Errorf("a missing solo file must fail the census, got err=%v\n%s", err, errs)
	}
}

func sameMultiset(a, b []string) bool {
	x := append([]string{}, a...)
	y := append([]string{}, b...)
	sort.Strings(x)
	sort.Strings(y)
	return reflect.DeepEqual(x, y)
}

// soloComesLast: the solo call runs after EVERY other root-module `go test` call of its leg (the shared call, every split
// slice, the providersync slice), and at least one such call exists so the check cannot pass vacuously.
func soloComesLast(soloAt int, calls, cwds []string, root string) error {
	others, providerSeen := 0, false
	for i, c := range calls {
		if i == soloAt || cwds[i] != root {
			continue
		}
		others++
		if strings.HasSuffix(c, "./internal/providersync") {
			providerSeen = true
		}
		if i > soloAt {
			return fmt.Errorf("the solo go test (call %d) runs before the other go test call %d: %v", soloAt, i, calls)
		}
	}
	if others == 0 || !providerSeen {
		return fmt.Errorf("the leg has no other go test call (%d) or no providersync slice (%v): the order cannot be proved: %v", others, providerSeen, calls)
	}
	return nil
}

func TestSoloOrderGuardFiresOnAMisorderedLeg(t *testing.T) {
	const root = "/r"
	prov := "test -race -run ^(A)$ ./internal/providersync"
	shared := "test -race m/a m/b"
	solo := "test -race m/fixturescli"
	for _, c := range []struct {
		name  string
		calls []string
		cwds  []string
		want  string
	}{
		{"green", []string{prov, shared, solo}, []string{root, root, root}, ""},
		{"nested-module-after-solo-is-allowed", []string{prov, shared, solo, "test -race n/x"}, []string{root, root, root, "/r/nested"}, ""},
		{"one-package-call-after-solo", []string{prov, shared, solo, "test -race m/c"}, []string{root, root, root, root}, "runs before the other go test call 3"},
		{"split-slice-after-solo", []string{prov, solo, shared}, []string{root, root, root}, "runs before the other go test call 2"},
		{"providersync-after-solo", []string{shared, solo, prov}, []string{root, root, root}, "runs before the other go test call 2"},
		{"no-other-call", []string{solo}, []string{root}, "cannot be proved"},
		{"no-providersync-slice", []string{shared, solo}, []string{root, root}, "cannot be proved"},
	} {
		err := soloComesLast(slices.IndexFunc(c.calls, func(x string) bool { return x == solo }), c.calls, c.cwds, root)
		if c.want == "" && err != nil {
			t.Fatalf("%s: unexpected failure: %v", c.name, err)
		}
		if c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Fatalf("%s: want an error containing %q, got %v", c.name, c.want, err)
		}
	}
}

func contains(l []string, s string) bool { return slices.Contains(l, s) }

// raceSplitRowNames: the test names of ci/go_race_split_weights.tsv (CHAOS-13833), so a stand-in listing holds every race part's rows.
func raceSplitRowNames(t *testing.T, repo string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repo, "ci", "go_race_split_weights.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Split(l, "\t"); len(f) == 3 && !strings.HasPrefix(l, "#") {
			names = append(names, f[1])
		}
	}
	return names
}
