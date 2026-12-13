package shardplan_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const mod = "example.com/m"

func tbl(path, text string) shardplan.Table {
	return shardplan.Table{Path: path, Text: text}
}

func outLines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

// fixture is a module of n packages m/p00.. with seeded weights, the first split into parts.
type fixture struct {
	pkgs    []string
	weights string
	splits  string
	tests   string
}

func newFixture(seed uint64, n int) fixture {
	r := rand.New(rand.NewPCG(seed, 7))
	var f fixture
	var w, tests strings.Builder
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("p%02d", i)
		f.pkgs = append(f.pkgs, mod+"/"+key)
		if i%5 != 4 {
			w.WriteString(key + "\t" + strconv.Itoa(1+r.IntN(300)) + "\n")
		}
	}
	f.splits = "p00\t3\np01\t2\n"
	for i := 0; i < 8; i++ {
		tests.WriteString("p00\tTestA" + strconv.Itoa(i) + "\t" + strconv.Itoa(1+r.IntN(90)) + "\n")
		tests.WriteString("p01\tTestB" + strconv.Itoa(i) + "\t" + strconv.Itoa(1+r.IntN(90)) + "\n")
	}
	f.weights = w.String()
	f.tests = tests.String()
	return f
}

// want is every item of the fixture once: a package, or each part of a split package.
func (f fixture) want(parts map[string]int) []string {
	var out []string
	for _, p := range f.pkgs {
		n := parts[strings.TrimPrefix(p, mod+"/")]
		if n == 0 {
			out = append(out, p)
			continue
		}
		for i := 1; i <= n; i++ {
			out = append(out, p+"\t"+strconv.Itoa(i)+"\t"+strconv.Itoa(n))
		}
	}
	sort.Strings(out)
	return out
}

// partitionDefect names the first item the shards of all count legs do not hold exactly once, or "".
func partitionDefect(got [][]string, want []string) string {
	seen := map[string]int{}
	for _, leg := range got {
		for _, line := range leg {
			seen[line]++
		}
	}
	for _, w := range want {
		if seen[w] != 1 {
			return fmt.Sprintf("%q is planned %d times", w, seen[w])
		}
		delete(seen, w)
	}
	for line := range seen {
		return fmt.Sprintf("%q is planned but is no item", line)
	}
	return ""
}

func planLegs(t *testing.T, c shardplan.Config, input string, count int) [][]string {
	t.Helper()
	var legs [][]string
	c.Count = strconv.Itoa(count)
	for s := 1; s <= count; s++ {
		for _, part := range []string{"", "solo"} {
			c.Shard = strconv.Itoa(s)
			c.Part = part
			r := shardplan.Plan(c, input)
			if r.Code != 0 {
				t.Fatalf("shard %d/%d part %q: exit %d: %s", s, count, part, r.Code, r.Stderr)
			}
			legs = append(legs, outLines(r.Stdout))
		}
	}
	return legs
}

func TestNumReadsTheDecimalPrefixAsAwkDoes(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]float64{"12": 12, " 3.5x": 3.5, "": 0, "abc": 0, "1e3": 1000, "1e": 1, "-2": -2, ".5": 0.5, "+7": 7, "\t08": 8} {
		if got := shardplan.Num(in); got != want {
			t.Errorf("Num(%q) = %v, want %v", in, got, want)
		}
	}
	for in, want := range map[float64]string{3: "3", 2.5: "2.5", 2541.875: "2541.88", 0: "0", -4: "-4", 1e-5: "1e-05"} {
		if got := shardplan.NumString(in); got != want {
			t.Errorf("NumString(%v) = %q, want %q", in, got, want)
		}
	}
}

// CHAOS-6690: the shards partition the package list whatever the weights say; a wrong weight costs balance only. Every mode
// of the engine, at several leg counts, holds each package (each part of a split package) in exactly one leg.
func TestEveryPlanIsAPartitionWhateverTheWeightsSay(t *testing.T) {
	t.Parallel()
	parts := map[string]int{"p00": 3, "p01": 2}
	for seed := uint64(1); seed <= 4; seed++ {
		f := newFixture(seed, 37)
		input := strings.Join(f.pkgs, "\n") + "\n"
		modes := map[string]shardplan.Config{
			"plain":   {Weights: tbl("w", f.weights)},
			"solo":    {Weights: tbl("w", f.weights), Solo: tbl("solo", "p05\tr\np09\tr\n")},
			"pins":    {Weights: tbl("w", f.weights), Pin: tbl("pin", "p03\tr\np07\tr\n"), Serial: "p07", Serialx: "2"},
			"splits":  {Weights: tbl("w", f.weights), Splits: tbl("s", f.splits), Tests: tbl("t", f.tests)},
			"rserial": {Weights: tbl("w", f.weights), Solo: tbl("solo", "p05\tr\n"), Splits: tbl("s", f.splits), Tests: tbl("t", f.tests), Rserial: "1", Rk: "3.5", Rcap: "400", Apart: tbl("a", "heavy\tp02\t9\nheavy\tp03\t9\npart\tp00\t1\n")},
			"chain":   {Weights: tbl("w", f.weights), Pin: tbl("pin", "p03\tr\n"), Splits: tbl("s", f.splits), Tests: tbl("t", f.tests), Serial: "p07", Chain: "1", Defw: "1", Tapart: tbl("ta", "p00\tr\np01\tr\n")},
		}
		for name, c := range modes {
			c.Mod = mod
			want := f.want(nil)
			if c.Splits.Path != "" {
				want = f.want(parts)
			}
			for _, count := range []int{1, 3, 7} {
				if d := partitionDefect(planLegs(t, c, input, count), want); d != "" {
					t.Errorf("seed %d %s at %d legs: %s", seed, name, count, d)
				}
			}
		}
	}
}

// The planted control: the partition check names a lost, a doubled and a foreign item.
func TestThePartitionCheckCatchesALostDoubledOrForeignItem(t *testing.T) {
	t.Parallel()
	want := []string{"a", "b", "c"}
	for name, legs := range map[string][][]string{
		"lost":    {{"a"}, {"b"}},
		"doubled": {{"a", "b"}, {"b", "c"}},
		"foreign": {{"a", "b"}, {"c", "d"}},
	} {
		if partitionDefect(legs, want) == "" {
			t.Errorf("%s: the partition check passed %v", name, legs)
		}
	}
	if d := partitionDefect([][]string{{"c", "a"}, {"b"}}, want); d != "" {
		t.Errorf("a true partition failed: %s", d)
	}
}

// The heaviest item of a leg is listed first (ties by path), so go test starts it first.
func TestALegListsItsHeaviestPackageFirst(t *testing.T) {
	t.Parallel()
	c := shardplan.Config{Mod: mod, Shard: "1", Count: "1", Weights: tbl("w", "a\t5\nb\t50\nc\t50\nd\t1\n")}
	r := shardplan.Plan(c, mod+"/d\n"+mod+"/a\n"+mod+"/c\n"+mod+"/b\n")
	want := []string{mod + "/b", mod + "/c", mod + "/a", mod + "/d"}
	if got := outLines(r.Stdout); !slices.Equal(got, want) {
		t.Errorf("leg order %v, want %v", got, want)
	}
}

// CHAOS-10289: a solo package prints only in the solo part, and its weight pre-loads the shard it is placed on.
func TestASoloPackageRunsAloneAndLoadsItsShard(t *testing.T) {
	t.Parallel()
	c := shardplan.Config{Mod: mod, Count: "2", Weights: tbl("w", "solo\t100\nx\t60\ny\t50\nz\t40\n"), Solo: tbl("s", "solo\tr\n")}
	input := mod + "/solo\n" + mod + "/x\n" + mod + "/y\n" + mod + "/z\n"
	legs := map[string][]string{}
	for _, s := range []string{"1", "2"} {
		for _, part := range []string{"", "solo"} {
			c.Shard = s
			c.Part = part
			legs[s+part] = outLines(shardplan.Plan(c, input).Stdout)
		}
	}
	if !slices.Equal(legs["1solo"], []string{mod + "/solo"}) || len(legs["2solo"]) != 0 {
		t.Fatalf("solo parts %v / %v, want the solo package alone on leg 1", legs["1solo"], legs["2solo"])
	}
	if !slices.Equal(legs["1"], []string{mod + "/z"}) || !slices.Equal(legs["2"], []string{mod + "/x", mod + "/y"}) {
		t.Errorf("legs %v / %v: the solo weight must pre-load leg 1 (x and y on leg 2, z on leg 1)", legs["1"], legs["2"])
	}
}

// Every table row the script refuses, the port refuses with the script's words and exit 2, and plans nothing.
func TestThePlanRefusesEachBadTableRow(t *testing.T) {
	t.Parallel()
	w := tbl("w", "a\t5\nb\t5\n")
	sp := tbl("sp", "a\t2\n")
	ts := tbl("ts", "a\tTestX\t3\na\tTestY\t4\n")
	cases := []struct {
		name string
		c    shardplan.Config
		want string
	}{
		{"chain solo", shardplan.Config{Chain: "1", Solo: tbl("s", "a\tr\n")}, "chain=1 takes no solo file"},
		{"hand part row", shardplan.Config{Chain: "1", Weights: tbl("w", "a#1\t5\n")}, "part row a#1 in w: part weights are derived from the test rows (tests=), never kept by hand"},
		{"bad split", shardplan.Config{Splits: tbl("sp", "a\t1\n")}, "bad split row: a\t1"},
		{"split repeats", shardplan.Config{Splits: tbl("sp", "a\t2\na\t3\n")}, "split row repeats a"},
		{"tapart without chain", shardplan.Config{Tapart: tbl("ta", "a\tr\n")}, "tapart= is for chain=1 (the test legs) only"},
		{"bad tapart", shardplan.Config{Chain: "1", Tapart: tbl("ta", "a\t \n")}, "bad test apart row: a\t "},
		{"tapart repeats", shardplan.Config{Chain: "1", Tapart: tbl("ta", "a\tr\na\tq\n")}, "test apart row repeats a"},
		{"bad test row", shardplan.Config{Tests: tbl("ts", "a\tCheckX\t3\n")}, "bad test row: a\tCheckX\t3"},
		{"test row repeats", shardplan.Config{Tests: tbl("ts", "a\tTestX\t3\na\tTestX\t4\n")}, "test row repeats a TestX"},
		{"test row of no split", shardplan.Config{Splits: sp, Tests: tbl("ts", "b\tTestX\t3\n")}, "test row b TestX: b is no split package (sp)"},
		{"bad apart", shardplan.Config{Weights: w, Apart: tbl("ap", "far\ta\t3\n")}, "bad apart row: far\ta\t3"},
		{"apart heavy repeats", shardplan.Config{Weights: w, Apart: tbl("ap", "heavy\ta\t3\nheavy\ta\t4\n")}, "apart row repeats heavy a"},
		{"apart heavy split", shardplan.Config{Weights: w, Splits: sp, Apart: tbl("ap", "heavy\ta\t3\n")}, "apart row: heavy a is a split package"},
		{"apart heavy solo", shardplan.Config{Weights: w, Solo: tbl("s", "a\tr\n"), Apart: tbl("ap", "heavy\ta\t3\n")}, "apart row: heavy a is solo or pinned"},
		{"apart heavy no row", shardplan.Config{Weights: w, Apart: tbl("ap", "heavy\tc\t3\n")}, "apart row: heavy c has no race weights row"},
		{"apart part of none", shardplan.Config{Weights: w, Splits: sp, Apart: tbl("ap", "part\ta\t3\n")}, "apart row: part 3 of a is no race split part"},
		{"apart part repeats", shardplan.Config{Weights: w, Splits: sp, Apart: tbl("ap", "part\ta\t2\npart\ta\t02\n")}, "apart row repeats part 2 of a"},
		{"split pinned", shardplan.Config{Mod: mod, Splits: sp, Pin: tbl("p", "a\tr\n")}, "split package a is also pinned or solo"},
		{"chain too few rows", shardplan.Config{Mod: mod, Chain: "1", Splits: tbl("sp", "a\t3\n"), Tests: ts}, "split package a has 2 test row(s) in ts, fewer than its 3 parts"},
	}
	for _, tc := range cases {
		tc.c.Shard = "1"
		tc.c.Count = "2"
		r := shardplan.Plan(tc.c, mod+"/a\n"+mod+"/b\n")
		if r.Code != 2 || r.Stdout != "" || r.Stderr != "go_race_shard.awk: "+tc.want+"\n" {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 2 and %q", tc.name, r.Code, r.Stdout, r.Stderr, tc.want)
		}
	}
}

func cutParts(t *testing.T, c shardplan.Config, names []string) map[string]string {
	t.Helper()
	r := shardplan.Cut(c, strings.Join(names, "\n")+"\n")
	if r.Code != 0 {
		t.Fatalf("cut: exit %d: %s", r.Code, r.Stderr)
	}
	parts := map[string]string{}
	for _, line := range outLines(r.Stdout) {
		name, part, _ := strings.Cut(line, "\t")
		parts[name] = part
	}
	return parts
}

// CHAOS-13668: a measured name goes to its part by the rows alone, an unmeasured one by its own hash, so adding or removing
// an unmeasured test moves no other test. With restpart (the race legs) an unmeasured name goes to that part.
func TestAddingAnUnmeasuredTestMovesNoOtherTest(t *testing.T) {
	t.Parallel()
	c := shardplan.Config{Cutkey: "k", Cutparts: "3", Tests: tbl("ts", "k\tTestA\t9\nk\tTestB\t5\nk\tTestC\t4\nk\tTestD\t1\n")}
	names := []string{"TestA", "TestB", "TestC", "TestD", "TestE", "TestF", "TestG"}
	before := cutParts(t, c, names)
	after := cutParts(t, c, append(slices.Clone(names), "TestNew"))
	for _, n := range names {
		if before[n] != after[n] {
			t.Errorf("%s moved from part %s to %s when TestNew was added", n, before[n], after[n])
		}
	}
	if before["TestA"] != "1" || before["TestB"] != "2" || before["TestC"] != "3" || before["TestD"] != "3" {
		t.Errorf("measured parts %v: want A on 1, B on 2, C and D on 3 (longest first onto the lightest part)", before)
	}
	c.Restpart = "3"
	rest := cutParts(t, c, names)
	for _, n := range []string{"TestE", "TestF", "TestG"} {
		if rest[n] != "3" {
			t.Errorf("restpart 3: %s is on part %s", n, rest[n])
		}
	}
	c.Cutpart = "1"
	if r := shardplan.Cut(c, strings.Join(names, "\n")+"\n"); r.Stdout != "TestA\n" {
		t.Errorf("cutpart 1 printed %q, want TestA alone", r.Stdout)
	}
}

// A row that names no listed test, fewer rows than parts, a bad restpart or a missing tests table fails the cut.
func TestTheCutRefusesAStaleRowAndTooFewRows(t *testing.T) {
	t.Parallel()
	ts := tbl("ts", "k\tTestA\t9\nk\tTestB\t5\n")
	for _, tc := range []struct {
		c    shardplan.Config
		want string
	}{
		{shardplan.Config{Cutkey: "k", Cutparts: "2", Tests: ts}, "split package k: the row of TestB in ts names a test go test -list no longer reports (rename or remove the row)"},
		{shardplan.Config{Cutkey: "k", Cutparts: "3", Tests: ts}, "split package k has 2 test row(s) in ts, fewer than its 3 parts"},
		{shardplan.Config{Cutkey: "k", Cutparts: "2", Tests: ts, Restpart: "3"}, "restpart must be a part number 1..2, got '3'"},
		{shardplan.Config{Cutkey: "k", Cutparts: "1", Tests: ts}, "names mode needs cutparts >= 2 and tests"},
		{shardplan.Config{Cutkey: "k", Cutparts: "2"}, "names mode needs cutparts >= 2 and tests"},
	} {
		r := shardplan.Cut(tc.c, "TestA\nTestC\n")
		if r.Code != 2 || r.Stderr != "go_race_shard.awk: "+tc.want+"\n" {
			t.Errorf("exit %d, stderr %q; want %q", r.Code, r.Stderr, tc.want)
		}
	}
}

func raceLegs(t *testing.T, c shardplan.Config, input string, count int) ([][]string, string) {
	t.Helper()
	var legs [][]string
	var warns strings.Builder
	c.Count = strconv.Itoa(count)
	for s := 1; s <= count; s++ {
		c.Shard = strconv.Itoa(s)
		r := shardplan.Plan(c, input)
		if r.Code != 0 {
			t.Fatalf("leg %d: exit %d: %s", s, r.Code, r.Stderr)
		}
		legs = append(legs, outLines(r.Stdout))
		warns.WriteString(r.Stderr)
	}
	return legs, warns.String()
}

// CHAOS-13958: the heavy packages of the apart table go to legs of no other heavy package and no listed part; with too
// few legs the leg that takes one prints a WARN line.
func TestTheRacePlanKeepsHeavyPackagesApartAndWarnsWhenNoLegIsFree(t *testing.T) {
	t.Parallel()
	c := shardplan.Config{Mod: mod, Rserial: "1", Weights: tbl("w", "h1\t300\nh2\t290\nh3\t280\nx\t10\ny\t10\n"), Apart: tbl("a", "heavy\th1\t9\nheavy\th2\t9\nheavy\th3\t9\n")}
	input := mod + "/h1\n" + mod + "/h2\n" + mod + "/h3\n" + mod + "/x\n" + mod + "/y\n"
	legs, warns := raceLegs(t, c, input, 3)
	for i, leg := range legs {
		heavy := 0
		for _, p := range leg {
			if strings.Contains(p, "/h") {
				heavy++
			}
		}
		if heavy != 1 {
			t.Errorf("leg %d holds %d heavy packages: %v", i+1, heavy, leg)
		}
	}
	if warns != "" {
		t.Errorf("3 legs for 3 heavy packages warned: %q", warns)
	}
	if _, warns := raceLegs(t, c, input, 2); !strings.Contains(warns, "WARN race plan: "+mod+"/h3 heavy, no leg without a heavy package or a listed part, on leg ") {
		t.Errorf("2 legs for 3 heavy packages: no WARN line, stderr %q", warns)
	}
	c.Apart = shardplan.Table{}
	stacked, _ := raceLegs(t, c, input, 3)
	if d := partitionDefect(stacked, []string{mod + "/h1", mod + "/h2", mod + "/h3", mod + "/x", mod + "/y"}); d != "" {
		t.Errorf("without apart rows: %s", d)
	}
}

// CHAOS-13958: a leg whose row weight would pass rcap takes the item only when no leg fits, and then warns.
func TestTheRaceLegWeightCapWarnsWhenNoLegFits(t *testing.T) {
	t.Parallel()
	c := shardplan.Config{Mod: mod, Rserial: "1", Rcap: "100", Weights: tbl("w", "a\t90\nb\t90\nc\t90\n")}
	input := mod + "/a\n" + mod + "/b\n" + mod + "/c\n"
	legs, warns := raceLegs(t, c, input, 2)
	if !strings.Contains(warns, "WARN race plan: "+mod+"/c over the leg weight cap on leg ") {
		t.Errorf("the third package fits no leg under the cap: no WARN, stderr %q", warns)
	}
	if d := partitionDefect(legs, []string{mod + "/a", mod + "/b", mod + "/c"}); d != "" {
		t.Error(d)
	}
	c.Rcap = "0"
	if _, warns := raceLegs(t, c, input, 2); warns != "" {
		t.Errorf("rcap 0 is off, yet it warned: %q", warns)
	}
}

// The legs mode prints what the plans of legs 1..count print one after another, each item line led by its leg number and
// the WARN lines included, from one placement; the chain plan refuses it.
func TestTheLegsModePrintsWhatThePlanOfEachLegPrints(t *testing.T) {
	t.Parallel()
	f := newFixture(3, 37)
	input := strings.Join(f.pkgs, "\n") + "\n"
	heavy := mod + "/h1\n" + mod + "/h2\n" + mod + "/h3\n" + mod + "/x\n" + mod + "/y\n"
	warned := false
	for _, m := range []struct {
		name  string
		c     shardplan.Config
		input string
	}{
		{"plain", shardplan.Config{Weights: tbl("w", f.weights)}, input},
		{"pins", shardplan.Config{Weights: tbl("w", f.weights), Pin: tbl("pin", "p03\tr\np07\tr\n"), Serial: "p07", Serialx: "2"}, input},
		{"rserial", shardplan.Config{Weights: tbl("w", f.weights), Solo: tbl("solo", "p05\tr\n"), Splits: tbl("s", f.splits), Tests: tbl("t", f.tests), Rserial: "1", Rk: "3.5", Rcap: "400", Apart: tbl("a", "heavy\tp02\t9\nheavy\tp03\t9\npart\tp00\t1\n")}, input},
		{"rserial warns", shardplan.Config{Rserial: "1", Rcap: "300", Weights: tbl("w", "h1\t300\nh2\t290\nh3\t280\nx\t10\ny\t10\n"), Apart: tbl("a", "heavy\th1\t9\nheavy\th2\t9\nheavy\th3\t9\n")}, heavy},
	} {
		for _, count := range []int{1, 2, 3, 7} {
			for _, part := range []string{"", "solo"} {
				c := m.c
				c.Mod, c.Count, c.Part = mod, strconv.Itoa(count), part
				var wantOut, wantErr strings.Builder
				for s := 1; s <= count; s++ {
					c.Shard = strconv.Itoa(s)
					r := shardplan.Plan(c, m.input)
					if r.Code != 0 {
						t.Fatalf("%s leg %d/%d part %q: exit %d: %s", m.name, s, count, part, r.Code, r.Stderr)
					}
					for _, line := range outLines(r.Stdout) {
						wantOut.WriteString(c.Shard + "\t" + line + "\n")
					}
					wantErr.WriteString(r.Stderr)
				}
				warned = warned || wantErr.Len() > 0
				c.Shard, c.Legs = "0", true
				got := shardplan.Plan(c, m.input)
				if got.Code != 0 || got.Stdout != wantOut.String() || got.Stderr != wantErr.String() {
					t.Errorf("%s at %d legs, part %q: exit %d\nstdout %q\nwant   %q\nstderr %q\nwant   %q", m.name, count, part, got.Code, got.Stdout, wantOut.String(), got.Stderr, wantErr.String())
				}
			}
		}
	}
	if !warned {
		t.Error("no leg plan warned: the WARN lines of the legs mode were not compared")
	}
	r := shardplan.Plan(shardplan.Config{Mod: mod, Count: "2", Chain: "1", Defw: "1", Legs: true, Weights: tbl("w", f.weights)}, input)
	if r.Code != 2 || !strings.Contains(r.Stderr, "legs mode needs chain 0") {
		t.Errorf("the chain plan in legs mode: exit %d, stderr %q; want a refusal", r.Code, r.Stderr)
	}
}

// CHAOS-14334: in the chain plan a part of a test apart package goes to no shard that holds a part of another listed
// package while enough shards stay free; with fewer shards it warns.
func TestTheChainPlanKeepsApartPackagesOffEachOthersShards(t *testing.T) {
	t.Parallel()
	ts := tbl("ts", "a\tTestA1\t50\na\tTestA2\t40\nb\tTestB1\t50\nb\tTestB2\t40\n")
	c := shardplan.Config{Mod: mod, Chain: "1", Defw: "1", Splits: tbl("sp", "a\t2\nb\t2\n"), Tests: ts, Tapart: tbl("ta", "a\tr\nb\tr\n"), Weights: tbl("w", "a\t90\nb\t90\nx\t5\n")}
	input := mod + "/a\n" + mod + "/b\n" + mod + "/x\n"
	legs, warns := raceLegs(t, c, input, 4)
	for i, leg := range legs {
		pkgs := map[string]bool{}
		for _, line := range leg {
			if p, _, ok := strings.Cut(line, "\t"); ok {
				pkgs[p] = true
			}
		}
		if len(pkgs) > 1 {
			t.Errorf("leg %d holds parts of %d apart packages: %v", i+1, len(pkgs), leg)
		}
	}
	if warns != "" {
		t.Errorf("4 legs warned: %q", warns)
	}
	if _, warns := raceLegs(t, c, input, 1); !strings.Contains(warns, "WARN test plan: "+mod+"/b part ") {
		t.Errorf("1 leg for 2 apart packages: no WARN, stderr %q", warns)
	}
}

// CHAOS-15354: the chain plan places the parts of the test apart packages before the other chain items. In weight order the
// heavy serial package took a shard first, the first apart package took the other two, and the last one found only that shard
// free of a group: both of its parts chained behind the serial package (320 here; 607 s on test shard 1/13 of the real tables).
func TestTheChainPlanPlacesApartPartsBeforeTheOtherChainItems(t *testing.T) {
	t.Parallel()
	ts := tbl("ts", "a\tTestA1\t70\na\tTestA2\t70\nb\tTestB1\t60\nb\tTestB2\t60\n")
	c := shardplan.Config{Mod: mod, Chain: "1", Defw: "1", Serial: "s", Splits: tbl("sp", "a\t2\nb\t2\n"), Tests: ts,
		Tapart: tbl("ta", "a\tr\nb\tr\n"), Weights: tbl("w", "a\t140\nb\t120\ns\t200\n")}
	weight := map[string]int{mod + "/a": 70, mod + "/b": 60, mod + "/s": 200}
	legs, warns := raceLegs(t, c, mod+"/a\n"+mod+"/b\n"+mod+"/s\n", 3)
	if warns != "" {
		t.Errorf("3 legs warned: %q", warns)
	}
	for i, leg := range legs {
		load := 0
		for _, line := range leg {
			p, _, _ := strings.Cut(line, "\t")
			load += weight[p]
		}
		if load > 270 {
			t.Errorf("leg %d/3 chains %d s (%v): the serial package must share its leg with one apart part only, at most 270 s", i+1, load, leg)
		}
	}
}

// CHAOS-8166: the providersync slices partition the listed Test names, balance by weight, and weigh an unlisted test defw.
func TestProvidersyncShardsPartitionTheNamesAndBalance(t *testing.T) {
	t.Parallel()
	var names []string
	var w strings.Builder
	for i := 0; i < 40; i++ {
		name := fmt.Sprintf("TestP%02d", i)
		names = append(names, name)
		if i%3 != 0 {
			w.WriteString(name + "\t" + strconv.Itoa(100+i*37%500) + "\n")
		}
	}
	input := strings.Join(names, "\n") + "\nBenchmarkX\n"
	for _, count := range []int{1, 4, 16} {
		var legs [][]string
		for s := 1; s <= count; s++ {
			r := shardplan.Providersync(shardplan.ProvidersyncConfig{Shard: strconv.Itoa(s), Count: strconv.Itoa(count), Weights: tbl("w", w.String())}, input)
			if r.Code != 0 {
				t.Fatalf("shard %d/%d: %s", s, count, r.Stderr)
			}
			legs = append(legs, outLines(r.Stdout))
		}
		if d := partitionDefect(legs, names); d != "" {
			t.Errorf("%d legs: %s", count, d)
		}
	}
	owners := shardplan.ProvidersyncOwners([]string{"TestA", "TestB", "TestC"}, map[string]float64{"TestA": 100, "TestB": 30}, 60, 2)
	if !slices.Equal(owners, []int{1, 2, 2}) {
		t.Errorf("owners %v: want A alone on 1, B and the unlisted C (60) on 2", owners)
	}
	for _, c := range []shardplan.ProvidersyncConfig{{}, {Weights: tbl("w", "# none\n")}} {
		if r := shardplan.Providersync(c, "TestA\n"); r.Code != 2 {
			t.Errorf("weights %q: exit %d, want 2", c.Weights.Path, r.Code)
		}
	}
}

// CHAOS-8135: every package with no weights row is named; an empty list or empty weights is an error.
func TestMissingRowsNamesEveryPackageWithNoRow(t *testing.T) {
	t.Parallel()
	w := tbl("w", ".\t3\na\t1\n")
	r := shardplan.MissingRows(mod, w, mod+"\n"+mod+"/a\n"+mod+"/b\nother.org/c\n")
	if r.Code != 0 || r.Stdout != "b\nother.org/c\n" {
		t.Errorf("exit %d, stdout %q; want b and other.org/c", r.Code, r.Stdout)
	}
	for _, tc := range []struct {
		w     shardplan.Table
		input string
		want  string
	}{
		{shardplan.Table{}, mod + "/a\n", "go_race_missing_rows: weights file not given\n"},
		{tbl("w", "# none\n"), mod + "/a\n", "go_race_missing_rows: weights file holds no row: w\n"},
		{w, "\n", "go_race_missing_rows: the package list is empty\n"},
	} {
		if r := shardplan.MissingRows(mod, tc.w, tc.input); r.Code != 2 || r.Stderr != tc.want {
			t.Errorf("exit %d stderr %q, want %q", r.Code, r.Stderr, tc.want)
		}
	}
}

func event(action, test string, elapsed string) string {
	s := `{"Time":"2026-12-10T00:00:00Z","Action":"` + action + `","Package":"p","Test":"` + test + `"`
	if elapsed != "" {
		s += `,"Elapsed":` + elapsed
	}
	return s + "}"
}

// CHAOS-10481 / CHAOS-14277: from 30 s up to 45 s an unweighted top-level test warns with the row to add, at 45 s and above
// it fails; a weighted test, a subtest and a skipped test are silent; a test that never ended fails.
func TestUnweightedSlowWarnsFailsAndNamesUnfinishedTests(t *testing.T) {
	t.Parallel()
	stream := strings.Join([]string{
		event("run", "TestWarn", ""), event("pass", "TestWarn", "30"),
		event("pass", "TestEdge", "44.99"), event("fail", "TestFail", "45"),
		event("pass", "TestKnown", "99"), event("pass", "TestSub/case", "99"),
		event("skip", "TestSkip", "99"), event("pass", "TestQuick", "29.99"),
		event("run", "TestHang", ""), `{"Action":"output","Test":"TestNot","Elapsed":99}`,
	}, "\n") + "\n"
	c := shardplan.SlowConfig{Weights: tbl("w", "TestKnown\t1000\n")}
	r, summary := shardplan.UnweightedSlow(c, stream)
	want := "::warning::unweighted-slow-warning: TestEdge took 44.99s (>= 30 s, < 45 s) and has no row in w; add this row (measured ms):\nTestEdge\t44990\n" +
		"::warning::unweighted-slow-warning: TestWarn took 30s (>= 30 s, < 45 s) and has no row in w; add this row (measured ms):\nTestWarn\t30000\n" +
		"unweighted-slow-test: TestFail took 45s (>= 30 s) and has no row in w: add a row to ci/go_providersync_race_weights.tsv (median ms of 3 race runs)\n" +
		"unfinished-test: TestHang began and never ended (timeout or hang); it has no row in w\n"
	if r.Code != 1 || r.Stderr != want {
		t.Errorf("exit %d, stderr:\n%s\nwant exit 1 and:\n%s", r.Code, r.Stderr, want)
	}
	if !strings.Contains(summary, "TestEdge took 44.99s (>= 30 s, < 45 s), no row in w; add this row:\nTestEdge\t44990\n") {
		t.Errorf("summary %q lacks the TestEdge row", summary)
	}
	c.Rowunit = "s"
	c.Rowprefix = "k\t"
	if r, _ := shardplan.UnweightedSlow(c, event("pass", "TestWarn", "30.2")+"\n"); !strings.Contains(r.Stderr, "(measured seconds, rounded up):\nk\tTestWarn\t31\n") || r.Code != 0 {
		t.Errorf("rowunit s: exit %d, stderr %q; want the row k<TAB>TestWarn<TAB>31 and exit 0", r.Code, r.Stderr)
	}
}

func TestUnweightedSlowRefusesABadThresholdAndAnEmptyStream(t *testing.T) {
	t.Parallel()
	w := tbl("w", "TestKnown\t1000\n")
	for _, tc := range []struct {
		c      shardplan.SlowConfig
		stream string
		want   string
	}{
		{shardplan.SlowConfig{Weights: w, Failthresh: "29"}, event("pass", "TestA", "1"), "the fail threshold '29' must be a whole number of seconds >= the warn threshold 30"},
		{shardplan.SlowConfig{Weights: w, Failthresh: "4.5", Thresh: "1"}, event("pass", "TestA", "1"), "the fail threshold '4.5' must be a whole number of seconds >= the warn threshold 1"},
		{shardplan.SlowConfig{Weights: w}, event("output", "TestA", ""), "the go test -json stream holds no top-level test result: the guard saw nothing"},
		{shardplan.SlowConfig{}, event("pass", "TestA", "1"), "weights file not given"},
		{shardplan.SlowConfig{Weights: tbl("w", "\n")}, event("pass", "TestA", "1"), "weights file holds no row: w"},
	} {
		if r, _ := shardplan.UnweightedSlow(tc.c, tc.stream+"\n"); r.Code != 2 || r.Stderr != "go_race_unweighted_slow: "+tc.want+"\n" {
			t.Errorf("exit %d, stderr %q; want 2 and %q", r.Code, r.Stderr, tc.want)
		}
	}
}
