package shardplan

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

func singleManifest(text string) IntegrationManifestSource {
	return IntegrationManifestSource{Path: "m.tsv", Found: true, Files: []Table{{Path: "m.tsv", Text: text}}}
}

func dirManifest(files ...string) IntegrationManifestSource {
	src := IntegrationManifestSource{Path: "d", Dir: true}
	for i := 0; i+1 < len(files); i += 2 {
		src.Files = append(src.Files, Table{Path: "d/" + files[i], Text: files[i+1]})
	}
	return src
}

func wantDie(t *testing.T, r Result, msg string) {
	t.Helper()
	if r.Code != 2 || r.Stderr != "ERROR: "+msg+"\n" {
		t.Errorf("got exit %d and stderr %q, want exit 2 and %q", r.Code, r.Stderr, "ERROR: "+msg+"\n")
	}
}

func testTargets() map[string]string {
	m := map[string]string{}
	m["providersync"] = "internal/providersync"
	m["daily"] = "internal/jobs/metrics/daily"
	m["workerservice"] = "internal/workerservice"
	m["queryapiserver"] = "internal/queryapi/server"
	m["remaining"] = "internal/jobs/metrics/remaining"
	return m
}

// testSetup is a setup of root-module packages (keys) with their weights; split maps a split package to its parts.
func testSetup(shards int64, weights map[string]int64, split map[string]int64, keys ...string) IntegrationSetup {
	m := IntegrationManifest{Shards: shards, Weights: weights, SplitParts: split, SplitSeconds: map[string]map[string]int64{}}
	s := IntegrationSetup{Manifest: m, Isolated: " ", Targets: testTargets()}
	for _, k := range keys {
		s.Packages = append(s.Packages, IntegrationPackage{Module: ".", Pkg: "./" + k})
	}
	return s
}

func TestIntegrationManifestReadsADirectoryAndASingleFile(t *testing.T) {
	t.Parallel()
	body := "# comment\ninternal/b\t20\nsplit-by-test\t2\nTestX\t5\nFuzzY\t6\nExampleZ\t7\n"
	for name, src := range map[string]IntegrationManifestSource{
		"dir":    dirManifest("_shards.tsv", "shards\t3\n", "internal__a.tsv", "internal/a\t10\n", "internal__b.tsv", body),
		"single": singleManifest("shards\t3\ninternal/a\t10\n" + body),
	} {
		m, r := ReadIntegrationManifest(src)
		if r.Code != 0 {
			t.Fatalf("%s: %+v", name, r)
		}
		if m.Shards != 3 || m.Weights["internal/a"] != 10 || m.Weights["internal/b"] != 20 || len(m.Weights) != 2 {
			t.Errorf("%s: shards %d weights %v", name, m.Shards, m.Weights)
		}
		if m.SplitParts["internal/b"] != 2 || len(m.SplitParts) != 1 {
			t.Errorf("%s: parts %v", name, m.SplitParts)
		}
		seconds := m.SplitSeconds["internal/b"]
		if len(seconds) != 3 || seconds["TestX"] != 5 || seconds["FuzzY"] != 6 || seconds["ExampleZ"] != 7 {
			t.Errorf("%s: seconds %v", name, seconds)
		}
	}
}

func TestIntegrationManifestRefusalsNameTheBashTextAndRow(t *testing.T) {
	t.Parallel()
	shards := "shards\t3\n"
	cases := []struct {
		name string
		src  IntegrationManifestSource
		msg  string
	}{
		{"no tsv files", IntegrationManifestSource{Path: "d", Dir: true}, "integration shard manifest directory has no *.tsv files: d"},
		{"not found", IntegrationManifestSource{Path: "x"}, "integration shard manifest not found: x"},
		{"three fields", dirManifest("_shards.tsv", shards, "internal__a.tsv", "internal/a\t1\tx\n"), "integration shard manifest d/internal__a.tsv:1 must contain exactly two fields"},
		{"non-numeric", dirManifest("_shards.tsv", shards, "internal__a.tsv", "internal/a\tx\n"), "integration shard manifest d/internal__a.tsv:1 has non-numeric value 'x'"},
		{"no value", singleManifest("internal/a\n"), "integration shard manifest m.tsv:1 has non-numeric value ''"},
		{"zero", dirManifest("_shards.tsv", shards, "internal__a.tsv", "internal/a\t0\n"), "integration shard manifest d/internal__a.tsv:1 values must be positive"},
		{"shards outside _shards.tsv", dirManifest("internal__a.tsv", shards), "integration shard manifest d/internal__a.tsv:1: the 'shards' row belongs in _shards.tsv"},
		{"shards twice", singleManifest("shards\t3\nshards\t4\n"), "integration shard manifest declares 'shards' more than once"},
		{"test row in _shards.tsv", dirManifest("_shards.tsv", shards+"TestA\t1\n"), "integration shard manifest d/_shards.tsv:2: _shards.tsv holds only the 'shards' row"},
		{"package row in _shards.tsv", dirManifest("_shards.tsv", "internal/a\t1\n"), "integration shard manifest d/_shards.tsv:1: _shards.tsv holds only the 'shards' row"},
		{"split row with no package row", singleManifest("split-by-test\t2\n"), "integration shard manifest m.tsv:1: a 'split-by-test' row belongs below its package row"},
		{"one part", singleManifest("internal/a\t5\nsplit-by-test\t1\n"), "integration shard manifest m.tsv:2: split-by-test needs at least 2 parts, got '1'"},
		{"split twice", singleManifest("internal/a\t5\nsplit-by-test\t2\nsplit-by-test\t3\n"), "integration shard manifest m.tsv:3: split-by-test more than once for 'internal/a'"},
		{"test row with no split row", singleManifest("internal/a\t5\nTestA\t1\n"), "integration shard manifest m.tsv:2: test rows need a split-by-test row above them"},
		{"test row twice", singleManifest("internal/a\t5\nsplit-by-test\t2\nTestA\t1\nTestA\t2\n"), "integration shard manifest m.tsv:4: test 'TestA' more than once for 'internal/a'"},
		{"row in another key's file", dirManifest("_shards.tsv", shards, "internal__b.tsv", "internal/a\t1\n"), "integration shard manifest d/internal__b.tsv:1: the row for 'internal/a' must live in internal__a.tsv"},
		{"two package rows in a file", dirManifest("_shards.tsv", shards, "internal__a.tsv", "internal/a\t1\ninternal/a\t2\n"), "integration shard manifest d/internal__a.tsv:2: one package row per file"},
		{"package twice", singleManifest("internal/a\t1\ninternal/a\t2\n"), "integration shard manifest lists 'internal/a' more than once"},
		{"file with no package row", dirManifest("_shards.tsv", shards, "internal__a.tsv", "# only\n"), "integration shard manifest d/internal__a.tsv holds no package row"},
		{"no shards row", singleManifest("internal/a\t1\n"), "integration shard manifest must declare one 'shards' row"},
		{"one shard", singleManifest("shards\t1\n"), "integration shard manifest must declare at least two shards"},
	}
	for _, c := range cases {
		_, r := ReadIntegrationManifest(c.src)
		t.Run(c.name, func(t *testing.T) { wantDie(t, r, c.msg) })
	}
}

func TestIntegrationManifestKeepsTheBashReadingRules(t *testing.T) {
	t.Parallel()
	m, r := ReadIntegrationManifest(singleManifest(" \tshards \t 3 \t\ninternal/a\t5"))
	if r.Code != 0 || m.Shards != 3 || len(m.Weights) != 0 {
		t.Errorf("a final row with no newline is read, or white space split a field: %+v %+v", m, r)
	}
	_, r = ReadIntegrationManifest(singleManifest("shards\t08\n"))
	wantDie(t, r, "integration shard manifest m.tsv:1 has non-numeric value '08'")
	_, r = ReadIntegrationManifest(singleManifest("shards\t00\n"))
	wantDie(t, r, "integration shard manifest m.tsv:1 values must be positive")
	_, r = ReadIntegrationManifest(singleManifest("shards\t99999999999999999999\n"))
	wantDie(t, r, "integration shard manifest m.tsv:1 has non-numeric value '99999999999999999999'")
	m, r = ReadIntegrationManifest(singleManifest("shards\t2\nTestÄ\t1\n"))
	if r.Code != 0 || m.Weights["TestÄ"] != 1 {
		t.Errorf("a non-ASCII test row is a package row (ASCII reading in both modes): %+v %+v", m, r)
	}
}

func TestIntegrationCheckRefusals(t *testing.T) {
	t.Parallel()
	w := func(keys ...string) map[string]int64 {
		out := map[string]int64{}
		for _, k := range keys {
			out[k] = 1
		}
		return out
	}
	mod := func(s IntegrationSetup, f func(*IntegrationSetup)) IntegrationSetup {
		f(&s)
		return s
	}
	cases := []struct {
		name string
		s    IntegrationSetup
		msg  string
	}{
		{"missing package", testSetup(2, w("a"), nil, "a", "b"), "integration shard manifest is missing discovered package 'b'"},
		{"undiscovered package", testSetup(2, w("a", "b", "c"), nil, "a", "b"), "integration shard manifest names undiscovered or denylisted package 'c'"},
		{"first undiscovered key in byte order", testSetup(2, w("a", "b", "z", "y"), nil, "a", "b"), "integration shard manifest names undiscovered or denylisted package 'y'"},
		{"denylisted package", mod(testSetup(2, w("a", "b"), nil, "a", "b"), func(s *IntegrationSetup) { s.Denied = []string{"b"} }), "integration shard manifest names undiscovered or denylisted package 'b'"},
		{"count mismatch", testSetup(2, w("a"), nil, "a", "a"), "integration shard manifest/package count mismatch after equality validation"},
		{"more shards than packages", testSetup(3, w("a", "b"), nil, "a", "b"), "integration shard manifest declares more shards than runnable packages"},
		{"isolated key matches nothing", mod(testSetup(2, w("a", "b"), nil, "a", "b"), func(s *IntegrationSetup) { s.Isolated = " a c " }), "isolated integration package 'c' matches no discovered package"},
		{"split package not discovered", testSetup(2, w("a", "b"), map[string]int64{"zz": 2}, "a", "b"), "split-by-test package 'zz' matches no discovered integration package"},
		{"split package of its own test shards", testSetup(2, w("internal/providersync", "b"), map[string]int64{"internal/providersync": 2}, "internal/providersync", "b"), "split-by-test package 'internal/providersync' already runs as its own test shards"},
		{"isolated split package", mod(testSetup(2, w("a", "b"), map[string]int64{"a": 2}, "a", "b"), func(s *IntegrationSetup) { s.Isolated = " a " }), "split-by-test package 'a' is an isolated package"},
	}
	for _, c := range cases {
		_, r := IntegrationCheck(c.s)
		t.Run(c.name, func(t *testing.T) { wantDie(t, r, c.msg) })
	}
}

func TestIntegrationCheckListsTheSplitPackagesModuleByModule(t *testing.T) {
	t.Parallel()
	s := testSetup(2, map[string]int64{"tests/b/x": 1, "z": 1, "y": 1, "k": 1}, map[string]int64{"tests/b/x": 2, "z": 2, "y": 2})
	s.Packages = []IntegrationPackage{{"tests/b", "./x"}, {".", "./z"}, {".", "./k"}, {".", "./y"}}
	got, r := IntegrationCheck(s)
	want := []IntegrationPackage{{".", "./z"}, {".", "./y"}, {"tests/b", "./x"}}
	if r.Code != 0 || !slices.Equal(got, want) {
		t.Errorf("got %v (%+v), want %v", got, r, want)
	}
	if k := (IntegrationPackage{".", "./z"}).Key(); k != "z" {
		t.Errorf("key %q", k)
	}
	if k := (IntegrationPackage{"tests/b", "./x"}).Key(); k != "tests/b/x" {
		t.Errorf("key %q", k)
	}
}

// planSplit plans one split package p (weight, parts, measured rows) over the names, on the given number of shards.
func planSplit(shards, weight, parts int64, seconds map[string]int64, names ...string) (Result, IntegrationState) {
	s := testSetup(shards, map[string]int64{"p": weight}, map[string]int64{"p": parts}, "p")
	s.Manifest.SplitSeconds["p"] = seconds
	return IntegrationPlan(s, map[string][]string{"p": names})
}

func TestIntegrationSplitUnitsCutLongestFirstAndPlaceTheParts(t *testing.T) {
	t.Parallel()
	r, st := planSplit(2, 100, 2, map[string]int64{"A": 40}, "A", "B", "C", "D", "E")
	want := "integration split package p: 5 test(s) in 2 part(s), 1 measured, weight 100s, unmeasured test weight 15s\n" +
		"integration shard plan: 2 shard(s), 1 package(s)\n" +
		"integration shard 1: estimated 55s, 1 package(s)\n" +
		"  SHARD-SPLIT-PACKAGE 1 p weight=55s\n  SHARD-SPLIT-UNIT 1 p A\n  SHARD-SPLIT-UNIT 1 p E\n" +
		"integration shard 2: estimated 45s, 1 package(s)\n" +
		"  SHARD-SPLIT-PACKAGE 2 p weight=45s\n  SHARD-SPLIT-UNIT 2 p B\n  SHARD-SPLIT-UNIT 2 p C\n  SHARD-SPLIT-UNIT 2 p D\n"
	if r.Code != 0 || r.Stdout != want {
		t.Errorf("got %+v, want\n%s", r, want)
	}
	if st.NonProvider[1] != 1 || st.NonProvider[2] != 1 || !slices.Equal(st.SplitShards["p"], []int{1, 2}) {
		t.Errorf("state %+v", st)
	}
}

func TestIntegrationSplitShareRoundsUpAndIsAtLeastOne(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		weight int64
		share  string
	}{{10, "3"}, {4, "1"}, {3, "1"}, {1, "1"}} {
		r, _ := planSplit(2, c.weight, 2, nil, "A", "B", "C", "D")
		if want := "unmeasured test weight " + c.share + "s\n"; !strings.Contains(r.Stdout, want) {
			t.Errorf("weight %d: got %q, want %q in it", c.weight, r.Stdout, want)
		}
	}
	r, _ := planSplit(2, 5, 2, map[string]int64{"A": 9}, "A", "B", "C")
	if !strings.Contains(r.Stdout, "1 measured, weight 5s, unmeasured test weight 1s") {
		t.Errorf("a measured row past the package weight leaves a share of 1: %q", r.Stdout)
	}
}

func TestIntegrationSplitUnitsRefuseWhatTheBashRefuses(t *testing.T) {
	t.Parallel()
	r, _ := planSplit(2, 10, 2, nil)
	wantDie(t, r, "split-by-test package 'p' selects no test")
	r, _ = planSplit(2, 10, 3, nil, "A", "B")
	wantDie(t, r, "split-by-test package 'p' declares 3 parts but its shards run 2 test(s)")
	r, _ = planSplit(2, 10, 2, map[string]int64{"TestGone": 3}, "A", "B")
	wantDie(t, r, "integration shard manifest: 'p' has a test row for 'TestGone', which its shards do not run")
	r, _ = planSplit(2, 10, 2, map[string]int64{"TestZ": 3, "TestA": 3}, "A", "B")
	wantDie(t, r, "integration shard manifest: 'p' has a test row for 'TestA', which its shards do not run")
	r, _ = planSplit(2, 10, 2, nil, "B", "A", "B", "", "A")
	if r.Code != 0 || !strings.HasPrefix(r.Stdout, "integration split package p: 2 test(s) in 2 part(s)") {
		t.Errorf("duplicate and empty names count once: %+v", r)
	}
}

func TestIntegrationPlacementFollowsWeightThenKeyAndTheLowestShard(t *testing.T) {
	t.Parallel()
	s := testSetup(2, map[string]int64{"a": 5, "b": 5, "c": 9}, nil, "a", "b", "c")
	r, st := IntegrationPlan(s, nil)
	want := "integration shard plan: 2 shard(s), 3 package(s)\n" +
		"integration shard 1: estimated 9s, 1 package(s)\n  SHARD 1 c weight=9s\n" +
		"integration shard 2: estimated 10s, 2 package(s)\n  SHARD 2 a weight=5s\n  SHARD 2 b weight=5s\n"
	if r.Code != 0 || r.Stdout != want {
		t.Errorf("got %+v, want\n%s", r, want)
	}
	if st.ByKey["c"] != 1 || st.ByKey["a"] != 2 || st.ByKey["b"] != 2 {
		t.Errorf("by key %v", st.ByKey)
	}
	tie := testSetup(3, map[string]int64{"a": 4, "b": 4, "c": 4}, nil, "a", "b", "c")
	_, st = IntegrationPlan(tie, nil)
	if st.ByKey["a"] != 1 || st.ByKey["b"] != 2 || st.ByKey["c"] != 3 {
		t.Errorf("equal loads go to the lowest shard: %v", st.ByKey)
	}
}

func TestIntegrationPartsPlaceInTextOrderOfTheirNumber(t *testing.T) {
	t.Parallel()
	var names []string
	for _, n := range []string{"01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11"} {
		names = append(names, "N"+n)
	}
	_, st := planSplit(11, 11, 11, nil, names...)
	if st.UnitShard["p"]["N10"] != 2 || st.UnitShard["p"]["N02"] != 4 || st.UnitShard["p"]["N01"] != 1 {
		t.Errorf("part #10 sorts before #2: %v", st.UnitShard["p"])
	}
}

func TestIntegrationIsolatedPackageClosesItsShardAndNeedsAnEmptyOne(t *testing.T) {
	t.Parallel()
	s := testSetup(3, map[string]int64{"big": 100, "a": 1, "b": 1, "c": 1}, nil, "big", "a", "b", "c")
	s.Isolated = " big "
	_, st := IntegrationPlan(s, nil)
	if st.ByKey["big"] != 1 || st.ByKey["a"] != 2 || st.ByKey["b"] != 3 || st.ByKey["c"] != 2 {
		t.Errorf("by key %v", st.ByKey)
	}
	s = testSetup(2, map[string]int64{"x": 10, "y": 9, "z": 8}, nil, "x", "y", "z")
	s.Isolated = " x z "
	r, _ := IntegrationPlan(s, nil)
	wantDie(t, r, "integration shard plan has no shard left for 'z'")
	s = testSetup(3, map[string]int64{"iso": 100, "p": 6}, map[string]int64{"p": 2}, "iso", "p")
	s.Isolated = " iso "
	s.Manifest.SplitSeconds["p"] = nil
	_, st = IntegrationPlan(s, map[string][]string{"p": {"A", "B"}})
	if !slices.Equal(st.SplitShards["p"], []int{2, 3}) {
		t.Errorf("the parts skip the closed shard: %v", st.SplitShards["p"])
	}
}

func TestIntegrationPartSkipsAShardThatHoldsAPartOfTheSamePackage(t *testing.T) {
	t.Parallel()
	r, _ := planSplit(1, 10, 2, nil, "A", "B")
	wantDie(t, r, "integration shard plan has no shard left for 'p' part 2")
	if r.Stdout != "integration split package p: 2 test(s) in 2 part(s), 0 measured, weight 10s, unmeasured test weight 5s\n" {
		t.Errorf("the split line is printed before the refusal: %q", r.Stdout)
	}
}

func TestIntegrationStateRoundTrips(t *testing.T) {
	t.Parallel()
	s := testSetup(3, map[string]int64{"internal/providersync": 500, "a": 50, "p": 60}, map[string]int64{"p": 2}, "internal/providersync", "a", "p")
	s.Manifest.SplitSeconds["p"] = map[string]int64{"A": 30}
	r, st := IntegrationPlan(s, map[string][]string{"p": {"A", "B", "C"}})
	if r.Code != 0 {
		t.Fatalf("%+v", r)
	}
	back, err := ParseIntegrationState(st.String())
	if err != nil || back.String() != st.String() {
		t.Errorf("round trip: %v\n%s\n%s", err, st.String(), back.String())
	}
	if back.Count != 3 || back.ByKey["a"] != st.ByKey["a"] || !maps.Equal(back.Weights, st.Weights) || !slices.Equal(back.SplitNames["p"], []string{"A", "B", "C"}) {
		t.Errorf("parsed %+v", back)
	}
	for _, text := range []string{"", "other\t1\n", integrationStateFrame + "\nshards\tx\n", integrationStateFrame + "\nwhat\t1\n"} {
		if _, err := ParseIntegrationState(text); err == nil {
			t.Errorf("%q parsed", text)
		}
	}
}

// matrixState is a plan of the providersync target (500), a (50), b (40) and c (30) on three shards, and one of two shards where
// the target package shares a shard with b.
func matrixState(t *testing.T, shards int64, weights map[string]int64, keys ...string) IntegrationState {
	t.Helper()
	r, st := IntegrationPlan(testSetup(shards, weights, nil, keys...), nil)
	if r.Code != 0 {
		t.Fatalf("%+v", r)
	}
	return st
}

func threeShards(t *testing.T) IntegrationState {
	return matrixState(t, 3, map[string]int64{"internal/providersync": 500, "a": 50, "b": 40, "c": 30}, "internal/providersync", "a", "b", "c")
}

func matrixOf(items ...string) string {
	return "{\"include\":[" + strings.Join(items, ",") + "]}"
}

func leg(target string, shard string) string {
	return "{\"target\":\"" + target + "\",\"shard\":" + shard + "}"
}

func wantMatrix(t *testing.T, st IntegrationState, counts map[string]int, sel string, prefix string, items ...string) {
	t.Helper()
	table := Table{}
	if sel != "" {
		table = Table{Path: "s.txt", Text: sel}
	}
	r, gho := IntegrationMatrix(st, counts, table, sel != "")
	matrix := matrixOf(items...)
	legs := strings.Count(matrix, "target")
	want := prefix + "integration shard matrix: " + matrix + "\nintegration shard legs: " + string(rune('0'+legs)) + "\n"
	if r.Code != 0 || r.Stdout != want {
		t.Errorf("selection %q: got %+v, want\n%s", sel, r, want)
	}
	if wantGho := "matrix=" + matrix + "\nlegs=" + string(rune('0'+legs)) + "\n"; gho != wantGho {
		t.Errorf("selection %q: GITHUB_OUTPUT text %q, want %q", sel, gho, wantGho)
	}
}

func TestIntegrationMatrixListsTheTargetLegsAndThePackagesShardsWithPackages(t *testing.T) {
	t.Parallel()
	st := threeShards(t)
	counts := map[string]int{"providersync": 2, "daily": 1}
	wantMatrix(t, st, counts, "", "", leg("providersync", "1"), leg("providersync", "2"), leg("daily", "1"), leg("packages", "2"), leg("packages", "3"))
	wantMatrix(t, st, counts, "FULL 3 reasons\n", "integration affected selection: FULL 3 reasons -- running the full suite\n",
		leg("providersync", "1"), leg("providersync", "2"), leg("daily", "1"), leg("packages", "2"), leg("packages", "3"))
}

func TestIntegrationMatrixNoneRunsNothing(t *testing.T) {
	t.Parallel()
	st := threeShards(t)
	counts := map[string]int{"providersync": 2}
	wantMatrix(t, st, counts, "NONE\n", "integration affected selection: NONE -- no integration package runs\n")
	wantMatrix(t, st, counts, "NONE", "integration affected selection: NONE -- no integration package runs\n")
	r, _ := IntegrationMatrix(st, counts, Table{Path: "s.txt", Text: "NONE\na\n"}, true)
	wantDie(t, r, "INTEGRATION_AFFECTED_FILE s.txt: a NONE selection lists no package")
}

func TestIntegrationMatrixAffectedKeepsTheShardsOfTheSelectedPackages(t *testing.T) {
	t.Parallel()
	st := threeShards(t)
	counts := map[string]int{"providersync": 2, "daily": 1}
	wantMatrix(t, st, counts, "AFFECTED 1\na\n", "integration affected selection: 1 package(s)\n  AFFECTED a\n", leg("packages", "2"))
	wantMatrix(t, st, counts, "AFFECTED 2\nc\nb\n", "integration affected selection: 2 package(s)\n  AFFECTED b\n  AFFECTED c\n", leg("packages", "3"))
	wantMatrix(t, st, counts, "AFFECTED 0\n", "integration affected selection: 0 package(s)\n")
	wantMatrix(t, st, counts, "AFFECTED 01\na\n", "integration affected selection: 1 package(s)\n  AFFECTED a\n", leg("packages", "2"))
	wantMatrix(t, st, counts, "AFFECTED 2\n\nb\n\na\n", "integration affected selection: 2 package(s)\n  AFFECTED a\n  AFFECTED b\n", leg("packages", "2"), leg("packages", "3"))
}

func TestIntegrationMatrixSelectedTargetPackageAddsItsLegsAndNotTheShardItSharesWithPackages(t *testing.T) {
	t.Parallel()
	st := matrixState(t, 2, map[string]int64{"internal/providersync": 10, "a": 50, "b": 40}, "internal/providersync", "a", "b")
	if st.ByKey["internal/providersync"] != 2 || st.ByKey["b"] != 2 {
		t.Fatalf("by key %v", st.ByKey)
	}
	counts := map[string]int{"providersync": 2}
	wantMatrix(t, st, counts, "AFFECTED 1\ninternal/providersync\n", "integration affected selection: 1 package(s)\n  AFFECTED internal/providersync\n", leg("providersync", "1"), leg("providersync", "2"))
	wantMatrix(t, st, counts, "AFFECTED 1\nb\n", "integration affected selection: 1 package(s)\n  AFFECTED b\n", leg("packages", "2"))
}

func TestIntegrationMatrixSplitPackageSelectsEveryShardItRunsIn(t *testing.T) {
	t.Parallel()
	s := testSetup(3, map[string]int64{"p": 60, "a": 10, "b": 5}, map[string]int64{"p": 2}, "p", "a", "b")
	_, st := IntegrationPlan(s, map[string][]string{"p": {"A", "B"}})
	if !slices.Equal(st.SplitShards["p"], []int{1, 2}) {
		t.Fatalf("shards %v", st.SplitShards["p"])
	}
	wantMatrix(t, st, nil, "AFFECTED 1\np\n", "integration affected selection: 1 package(s)\n  AFFECTED p\n", leg("packages", "1"), leg("packages", "2"))
}

func TestIntegrationMatrixRefusals(t *testing.T) {
	t.Parallel()
	st := threeShards(t)
	for _, c := range []struct {
		sel string
		msg string
	}{
		{"", "INTEGRATION_AFFECTED_FILE s.txt has an unknown first line ''"},
		{"AFFECTED\na\n", "INTEGRATION_AFFECTED_FILE s.txt has an unknown first line 'AFFECTED'"},
		{"MAYBE 1\n", "INTEGRATION_AFFECTED_FILE s.txt has an unknown first line 'MAYBE 1'"},
		{"AFFECTED x\n", "INTEGRATION_AFFECTED_FILE count is not numeric: 'x'"},
		{"AFFECTED \n", "INTEGRATION_AFFECTED_FILE count is not numeric: ''"},
		{"AFFECTED 1\nnope\n", "affected selection names 'nope', which is not a planned integration package"},
		{"AFFECTED 2\na\na\n", "affected selection lists 'a' more than once"},
		{"AFFECTED 2\na\n", "affected selection declares 2 package(s) but lists 1"},
		{"AFFECTED 1\na", "affected selection declares 1 package(s) but lists 0"},
	} {
		r, gho := IntegrationMatrix(st, nil, Table{Path: "s.txt", Text: c.sel}, true)
		t.Run(c.sel, func(t *testing.T) { wantDie(t, r, c.msg) })
		if gho != "" || r.Stdout != "" {
			t.Errorf("%q: a refusal writes nothing: %q %q", c.sel, r.Stdout, gho)
		}
	}
	r, _ := IntegrationMatrix(st, nil, Table{Path: "gone.txt"}, false)
	wantDie(t, r, "INTEGRATION_AFFECTED_FILE not found: gone.txt")
}
