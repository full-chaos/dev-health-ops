package testshard_test

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-13664: check_test_shard runs a test shard's split-package jobs one after another (a chain) beside one go test of its
// other packages (the rest), then the serial package alone, so a leg's wall is about max(chain, rest / 2) + serial + 15 s
// (+6..+34 s over the 50 test legs of 5 main runs at 10 legs). The test-leg plan (shardplan plan -chain 1) places the
// chain and the serial package first, then the rest under the highest modelled wall. A part weighs what its test rows give it
// (CHAOS-13668, ci/go_test_split_weights.tsv); the model reads those derived weights as "<key>#<part>" entries of its weights map.

// plannedWallCap: the highest modelled wall a test shard may plan. CHAOS-13800: 600 at 13 legs, as whole runs measure up to 1.6x
// slower than their medians (600 x 1.5 = 900, check_go.sh's cap). CHAOS-14341: the rows are main-push medians in both directions
// (a go.sum change run measured like the others), so the model is a main-push leg's wall: max 568 at 13 legs. The floor is one test:
// chartgates TestWorkerSecretKeysGuardsRealTree (row 440) alone in its part, 455 modelled.
const plannedWallCap = 600

type planItem struct {
	key         string
	part, parts int
}

type chainLoad struct {
	chain, rest, serial, heaviestChain int
}

func (l chainLoad) wall() float64 {
	return math.Max(float64(l.chain), float64(l.rest)/2) + float64(l.serial) + 15
}

// itemWeight is what the plan weighs an item by: a part's derived weight ("<key>#<part>" in weights, derivedPartWeights), else
// ceil(package weight / parts); no row weighs 1.
func itemWeight(it planItem, weights map[string]int) int {
	w, ok := weights[it.key]
	if !ok {
		w = 1
	}
	if it.parts < 2 {
		return w
	}
	if pw, ok := weights[fmt.Sprintf("%s#%d", it.key, it.part)]; ok {
		return pw
	}
	return (w + it.parts - 1) / it.parts
}

func chainLoadOf(items []planItem, weights map[string]int, serial string) chainLoad {
	var l chainLoad
	for _, it := range items {
		w := itemWeight(it, weights)
		switch {
		case it.key == serial:
			l.serial += w
		case it.parts > 1:
			l.chain += w
		default:
			l.rest += w
		}
		if (it.key == serial || it.parts > 1) && w > l.heaviestChain {
			l.heaviestChain = w
		}
	}
	return l
}

// chainPlanDefects: each shard's chain + serial load is within the longest-processing-time bound of the chain pass (the mean
// plus the heaviest chain item), and each shard's modelled wall is at most limit.
func chainPlanDefects(shards []chainLoad, limit float64) []string {
	total, heaviest := 0, 0
	for _, l := range shards {
		total += l.chain + l.serial
		if l.heaviestChain > heaviest {
			heaviest = l.heaviestChain
		}
	}
	var d []string
	for i, l := range shards {
		if l.chain+l.serial > total/len(shards)+heaviest {
			d = append(d, fmt.Sprintf("test shard %d/%d: chain + serial %d s is over the longest-processing-time bound %d s", i+1, len(shards), l.chain+l.serial, total/len(shards)+heaviest))
		}
		if l.wall() > limit {
			d = append(d, fmt.Sprintf("test shard %d/%d: modelled wall max(chain %d, rest %d / 2) + serial %d + 15 = %.0f s, over %.0f s", i+1, len(shards), l.chain, l.rest, l.serial, l.wall(), limit))
		}
	}
	return d
}

func serialHeavyKey(t *testing.T, mod string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "check_go.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^SERIAL_HEAVY_TEST_PACKAGE="([^"]+)"`).FindSubmatch(b)
	if m == nil {
		t.Fatal("ci/check_go.sh sets no SERIAL_HEAVY_TEST_PACKAGE")
	}
	return keyOf(mod, string(m[1]))
}

type chainFixture struct {
	count   int
	serial  string
	weights map[string]int
	splits  map[string]int
	tests   map[string]map[string]int // package -> test -> seconds (ci/go_test_split_weights.tsv)
	pkgs    []string
	limit   float64
}

const fixtureMod = "example.com/m"

// fixturePlan plans the fixture with check_go.sh's test-plan arguments: chain=1, or the sum-only form main ran before
// CHAOS-13664 (serialx=2, no chain).
func fixturePlan(t *testing.T, f chainFixture, chain bool) []chainLoad {
	t.Helper()
	dir := t.TempDir()
	write := func(name string, rows map[string]int) string {
		var keys []string
		for k := range rows {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, "%s\t%d\n", k, rows[k])
		}
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	weights, splits, pins := write("weights.tsv", f.weights), write("splits.tsv", f.splits), write("pins.tsv", nil)
	tests := ""
	if f.tests != nil {
		tests = writeTestRows(t, dir, f.tests)
	}
	var in strings.Builder
	for _, p := range f.pkgs {
		in.WriteString(fixtureMod + "/" + p + "\n")
	}
	var loads []chainLoad
	for k := 1; k <= f.count; k++ {
		vars := map[string]string{"mod": fixtureMod, "shard": strconv.Itoa(k), "count": strconv.Itoa(f.count), "weights": weights,
			"pin": pins, "splits": splits, "serial": f.serial, "defw": "1", "tests": tests}
		if chain {
			vars["chain"] = "1"
		} else {
			vars["serialx"] = "2"
		}
		r := planRun(t, vars, in.String())
		if r.Code != 0 {
			t.Fatalf("plan shard %d/%d: %v", k, f.count, planErr(r))
		}
		var items []planItem
		for _, l := range strings.Split(strings.TrimSpace(r.Stdout), "\n") {
			if l == "" {
				continue
			}
			fl := strings.Split(l, "\t")
			it := planItem{key: strings.TrimPrefix(fl[0], fixtureMod+"/")}
			if len(fl) == 3 {
				it.part, _ = strconv.Atoi(fl[1])
				it.parts, _ = strconv.Atoi(fl[2])
			}
			items = append(items, it)
		}
		loads = append(loads, chainLoadOf(items, withPartWeights(f.weights, derivedPartWeights(f.tests, f.splits, f.weights)), f.serial))
	}
	return loads
}

// The red cell: two parts of one split package and one heavy package on two shards. The sum-only split puts the two parts
// together (the heavy package takes a shard alone), so they run as one 200 s chain; the chain-aware plan puts one part on each.
var redCellFixture = chainFixture{count: 2, serial: "none", weights: map[string]int{"a": 200, "s": 200}, splits: map[string]int{"s": 2}, pkgs: []string{"a", "s"}, limit: 160}

func TestTheSumOnlySplitChainsTwoPartsOnOneShardAndFailsTheWallModel(t *testing.T) {
	t.Parallel()
	if d := chainPlanDefects(fixturePlan(t, redCellFixture, false), redCellFixture.limit); len(d) == 0 {
		t.Fatal("the sum-only split of the red-cell fixture passed the wall model: the guard cannot see a chained shard")
	}
}

func TestTheChainAwarePlanPutsTheChainedPartsApart(t *testing.T) {
	t.Parallel()
	for _, d := range chainPlanDefects(fixturePlan(t, redCellFixture, true), redCellFixture.limit) {
		t.Error(d)
	}
}

// chainRuleFixtures: one fixture per rule of the chain-aware test plan, each with a wall limit the real plan keeps.
var chainRuleFixtures = []struct {
	rule string
	f    chainFixture
}{
	{
		rule: "a part weighs the test rows cut to it",
		f: chainFixture{count: 2, serial: "none", weights: map[string]int{"s": 200, "t": 200}, splits: map[string]int{"s": 2, "t": 2},
			tests: map[string]map[string]int{"s": {"TestA": 190, "TestB": 10}, "t": {"TestC": 190, "TestD": 10}}, pkgs: []string{"s", "t"}, limit: 250},
	},
	{
		rule: "a part takes its share of what the rows leave of the package weight",
		f: chainFixture{count: 2, serial: "g", weights: map[string]int{"g": 200, "s": 400}, splits: map[string]int{"s": 2},
			tests: map[string]map[string]int{"s": {"TestA": 150, "TestB": 1}}, pkgs: []string{"g", "s"}, limit: 360},
	},
	{
		rule: "the chain pass counts the serial load",
		f: chainFixture{count: 2, serial: "g", weights: map[string]int{"g": 200, "s": 200}, splits: map[string]int{"s": 2},
			pkgs: []string{"g", "s"}, limit: 250},
	},
	{
		rule: "the rest goes under the highest modelled wall",
		f: chainFixture{count: 2, serial: "g", weights: map[string]int{"g": 280, "s": 291, "r1": 100, "r2": 40}, splits: map[string]int{"s": 2},
			tests: map[string]map[string]int{"s": {"TestA": 290, "TestB": 1}}, pkgs: []string{"g", "r1", "r2", "s"}, limit: 310},
	},
}

// Each rule of the chain-aware plan keeps its fixture under the wall model. The control: the rest-under-the-wall plan with its
// 40 s package moved onto the serial shard (where the plan puts it without the wall rule) must fail the same model.
func TestTheChainPlanKeepsEachChainRuleUnderItsLimit(t *testing.T) {
	t.Parallel()
	for _, c := range chainRuleFixtures {
		for _, d := range chainPlanDefects(fixturePlan(t, c.f, true), c.f.limit) {
			t.Errorf("%s: %s", c.rule, d)
		}
	}
	last := chainRuleFixtures[len(chainRuleFixtures)-1]
	planted := fixturePlan(t, last.f, true)
	if len(planted) != 2 || planted[0].rest < 40 {
		t.Fatalf("%s: the plan %+v no longer holds the 40 s rest package on shard 1: update this control", last.rule, planted)
	}
	planted[0].rest -= 40
	planted[1].rest += 40
	if d := chainPlanDefects(planted, last.f.limit); len(d) == 0 {
		t.Errorf("%s: the plan with the rest moved under the serial package passed the wall model: the cell cannot fail", last.rule)
	}
}

// solo packages run after the shard's other packages, which the chain model does not cover: chain=1 refuses a solo file.
func TestTheChainAwarePlanRefusesASoloFile(t *testing.T) {
	t.Parallel()
	solo := filepath.Join(t.TempDir(), "solo.tsv")
	if err := os.WriteFile(solo, []byte("a\treason\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := planRun(t, map[string]string{"mod": fixtureMod, "shard": "1", "count": "2", "chain": "1", "solo": solo}, fixtureMod+"/a\n")
	if r.Code != 2 || !strings.Contains(r.Stderr, "chain=1 takes no solo file") {
		t.Fatalf("chain=1 with a solo file: want exit 2 and the refusal, got %v", planErr(r))
	}
}

// CHAOS-14334: the split packages of ci/go_test_apart.tsv shell out to ci/check_go.sh and run slower beside each other: test shard
// 6/13 held parts of all four (919-940 s on slow runners, over the 900 s cap). The test plan (shardplan plan -tapart) keeps
// each test shard to parts of at most one of them. The same plan with no apart rows is the red: it puts two or more on one shard.

func testApartRows(t *testing.T) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "go_test_apart.tsv"))
	if err != nil {
		t.Fatalf("ci/go_test_apart.tsv: %v", err)
	}
	rows := map[string]bool{}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.TrimSpace(l) == "" || strings.HasPrefix(l, "#") {
			continue
		}
		k, reason, ok := strings.Cut(l, "\t")
		if !ok || strings.TrimSpace(reason) == "" {
			t.Fatalf("ci/go_test_apart.tsv: row is not <package><TAB><reason>: %q", l)
		}
		rows[k] = true
	}
	if len(rows) < 2 {
		t.Fatalf("ci/go_test_apart.tsv holds %d row(s): nothing to keep apart", len(rows))
	}
	return rows
}

// testApartLegs plans every test leg with env; per leg, the listed packages it holds parts of, sorted.
func testApartLegs(t *testing.T, env []string, listed map[string]bool) [][]string {
	t.Helper()
	_, parts := allLegs(t, env, "test-shard-plan", shardCount)
	legs := make([][]string, shardCount)
	for k := 1; k <= shardCount; k++ {
		seen := map[string]bool{}
		for _, l := range strings.Split(parts[k], "\n") {
			f := strings.Split(l, "\t")
			if len(f) == 5 && f[0] == "." && listed[f[2]] && !seen[f[2]] {
				seen[f[2]] = true
				legs[k-1] = append(legs[k-1], f[2])
			}
		}
		sort.Strings(legs[k-1])
	}
	return legs
}

func TestNoTestShardHoldsPartsOfTwoApartPackages(t *testing.T) {
	t.Parallel()
	listed, splits := testApartRows(t), splitRows(t)
	planned := map[string]bool{}
	for k, leg := range testApartLegs(t, nil, listed) {
		if len(leg) > 1 {
			t.Errorf("test shard %d/%d holds parts of %s (ci/go_test_apart.tsv)", k+1, shardCount, strings.Join(leg, ", "))
		}
		for _, p := range leg {
			planned[p] = true
		}
		t.Logf("test shard %d/%d: %v", k+1, shardCount, leg)
	}
	for p := range listed {
		if splits[p] < 2 {
			t.Errorf("ci/go_test_apart.tsv row %s: no split package of ci/go_test_splits.tsv", p)
		}
		if !planned[p] {
			t.Errorf("ci/go_test_apart.tsv row %s: no test shard holds a part of it", p)
		}
	}
}

// CHAOS-14513: test shard 6/13 ran a serial chain of checkgo, racescope, splitshards and testshard parts (815-935 s) because only
// testshard of them was listed. The packages that took the leg over the cap stay listed; a deleted row is a red here, not a red leg.
func TestTheApartListKeepsTheHeavyShellOutPackagesApart(t *testing.T) {
	t.Parallel()
	listed := testApartRows(t)
	for _, p := range []string{"internal/cigates/testshard", "internal/cigates/checkgo", "internal/cigates/racescope", "internal/cigates/integrationshards"} {
		if !listed[p] {
			t.Errorf("ci/go_test_apart.tsv has no row for %s: its parts can chain with another heavy cigates package on one test shard", p)
		}
	}
}

// CHAOS-14513: one go test -run holding both internal/providersync parts is 247 KB of names, over the 128 KiB single-argument limit
// (E2BIG, rc 126), and one part is already 122 KB. The apart list moves every other part, so a list change can bring both parts onto
// one leg: at 3 legs (the merge-group cells) and at 13 legs no leg may hold more than one of them.
func TestNoTestLegHoldsTwoPartsOfProvidersync(t *testing.T) {
	t.Parallel()
	for _, count := range []int{3, shardCount} {
		_, parts := allLegs(t, nil, "test-shard-plan", count)
		for k := 1; k <= count; k++ {
			n := 0
			for _, l := range strings.Split(parts[k], "\n") {
				f := strings.Split(l, "\t")
				if len(f) == 5 && f[0] == "." && f[2] == "internal/providersync" {
					n++
				}
			}
			if n > 1 {
				t.Errorf("test shard %d/%d holds %d parts of internal/providersync: its go test -run argument passes the 128 KiB limit", k, count, n)
			}
		}
	}
}

func TestTheTestPlanWithoutApartRowsPutsApartPackagesOnOneShard(t *testing.T) {
	t.Parallel()
	listed := testApartRows(t)
	none := filepath.Join(t.TempDir(), "apart.tsv")
	if err := os.WriteFile(none, []byte("# no rows\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, leg := range testApartLegs(t, []string{"GO_TEST_APART=" + none}, listed) {
		if len(leg) > 1 {
			return
		}
	}
	t.Errorf("the %d-leg test plan without apart rows keeps the ci/go_test_apart.tsv packages apart by itself: the red is gone", shardCount)
}

// testApartPlan plans (chain=1, tapart) shard of count over packages m/<name> split 2 ways, weight 200 each.
func testApartPlan(t *testing.T, shard, count int, pkgs []string, apart string, chain bool) shardplan.Result {
	t.Helper()
	dir := t.TempDir()
	var w, s, in strings.Builder
	for _, p := range pkgs {
		fmt.Fprintf(&w, "%s\t200\n", p)
		fmt.Fprintf(&s, "%s\t2\n", p)
		in.WriteString("m/" + p + "\n")
	}
	write := func(name, text string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	return planRun(t, map[string]string{"mod": "m", "shard": strconv.Itoa(shard), "count": strconv.Itoa(count),
		"weights": write("w.tsv", w.String()), "splits": write("s.tsv", s.String()), "serial": "none", "defw": "1",
		"tapart": write("a.tsv", apart), "chain": map[bool]string{true: "1", false: ""}[chain]}, in.String())
}

// Three packages of two 100 s parts on three shards: the plain chain plan puts a part of a and a part of b on shard 1; with a and
// b listed each shard holds parts of one of them; a row of no split package of the run is inert. On one shard the rule cannot hold,
// and the plan says so. Bad rows are refused.
func TestTheApartRuleKeepsListedPartsOffEachOthersShards(t *testing.T) {
	t.Parallel()
	pkgs := []string{"a", "b", "c"}
	holds := func(apart string) []string {
		var d []string
		for k := 1; k <= 3; k++ {
			r := testApartPlan(t, k, 3, pkgs, apart, true)
			if r.Code != 0 || r.Stderr != "" {
				t.Fatalf("shard %d/3: exit %d\n%s", k, r.Code, r.Stderr)
			}
			if strings.Contains(r.Stdout, "m/a\t") && strings.Contains(r.Stdout, "m/b\t") {
				d = append(d, fmt.Sprintf("shard %d/3 holds parts of a and b", k))
			}
		}
		return d
	}
	if d := holds("# no rows\n"); len(d) == 0 {
		t.Error("the fixture's plain chain plan keeps a and b apart by itself: the red is gone")
	}
	for _, d := range holds("a\tshells out\nb\tshells out\nd\tno package of this run: inert\n") {
		t.Error(d)
	}
	r := testApartPlan(t, 1, 1, pkgs, "a\tshells out\nb\tshells out\n", true)
	if r.Code != 0 || !strings.Contains(r.Stderr, "WARN test plan: m/b part 1/2 beside another apart package on leg 1/1") {
		t.Errorf("one shard, two listed packages: want the WARN line, got exit %d: %s", r.Code, r.Stderr)
	}
	for _, c := range []struct {
		apart string
		chain bool
		want  string
	}{
		{"a\tshells out\na\tagain\n", true, "test apart row repeats a"},
		{"a\t \n", true, "bad test apart row"},
		{"a\tshells out\n", false, "tapart= is for chain=1 (the test legs) only"},
	} {
		r := testApartPlan(t, 1, 3, pkgs, c.apart, c.chain)
		if r.Code != 2 || !strings.Contains(r.Stderr, c.want) {
			t.Errorf("apart rows %q (chain %v): want exit 2 and %q, got exit %d: %s", c.apart, c.chain, c.want, r.Code, r.Stderr)
		}
	}
}

// CHAOS-15354: the test plan sat a few seconds under plannedWallCap, so one row less in ci/go_test_split_weights.tsv (16 s)
// re-cut it to 648 s on test shard 1/13. Each row is removed in turn and the legs are planned in this process with the real
// tables: every shard must keep the wall model. A row whose removal leaves its package fewer rows than parts is skipped: the cut
// refuses that table on its own.
func TestTheTestPlanKeepsTheWallModelWhenAnyOneSplitWeightRowIsRemoved(t *testing.T) {
	t.Parallel()
	mod, pkgs := goList(t)
	root := repoRoot(t)
	text := func(b []byte, err error) string {
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	serial := serialHeavyKey(t, mod)
	c := shardplan.Config{Mod: mod, Count: strconv.Itoa(shardCount), Chain: "1", Defw: "1", Serial: serial}
	c.Weights = shardplan.Table{Path: "ci/go_test_weights.tsv", Text: text(os.ReadFile(filepath.Join(root, "ci", "go_test_weights.tsv")))}
	c.Pin = shardplan.Table{Path: "ci/go_test_pins.tsv", Text: text(os.ReadFile(filepath.Join(root, "ci", "go_test_pins.tsv")))}
	c.Splits = shardplan.Table{Path: "ci/go_test_splits.tsv", Text: text(os.ReadFile(filepath.Join(root, "ci", "go_test_splits.tsv")))}
	c.Tests = shardplan.Table{Path: "ci/go_test_split_weights.tsv", Text: text(os.ReadFile(filepath.Join(root, "ci", "go_test_split_weights.tsv")))}
	c.Tapart = shardplan.Table{Path: "ci/go_test_apart.tsv", Text: text(os.ReadFile(filepath.Join(root, "ci", "go_test_apart.tsv")))}
	weights := map[string]int{}
	for _, r := range weightRows(t) {
		weights[r.pkg] = r.seconds
	}
	splits, rows := splitRows(t), splitWeightRows(t)
	input := strings.Join(pkgs, "\n") + "\n"
	lines := strings.SplitAfter(c.Tests.Text, "\n")
	planned, over := 0, 0
	for i, line := range lines {
		row := strings.TrimSuffix(line, "\n")
		f := strings.Split(row, "\t")
		if len(f) != 3 || strings.HasPrefix(row, "#") {
			continue
		}
		left := map[string]map[string]int{}
		for key, tests := range rows {
			left[key] = tests
		}
		left[f[0]] = map[string]int{}
		for name, s := range rows[f[0]] {
			if name != f[1] {
				left[f[0]][name] = s
			}
		}
		if len(left[f[0]]) < splits[f[0]] {
			continue
		}
		rc := c
		rc.Tests.Text = strings.Join(lines[:i], "") + strings.Join(lines[i+1:], "")
		partWeights := withPartWeights(weights, derivedPartWeights(left, splits, weights))
		var shards []chainLoad
		for k := 1; k <= shardCount; k++ {
			rc.Shard = strconv.Itoa(k)
			r := shardplan.Plan(rc, input)
			if err := planErr(r); err != nil {
				t.Fatalf("without row %q: test shard %d/%d: %v", row, k, shardCount, err)
			}
			var items []planItem
			for _, l := range strings.Split(strings.TrimSpace(r.Stdout), "\n") {
				if l == "" {
					continue
				}
				fl := strings.Split(l, "\t")
				it := planItem{key: keyOf(mod, fl[0])}
				if len(fl) == 3 {
					it.part, _ = strconv.Atoi(fl[1])
					it.parts, _ = strconv.Atoi(fl[2])
				}
				items = append(items, it)
			}
			shards = append(shards, chainLoadOf(items, partWeights, serial))
		}
		planned++
		if d := chainPlanDefects(shards, plannedWallCap); len(d) > 0 {
			over++
			t.Errorf("without row %q:\n%s", row, strings.Join(d, "\n"))
		}
	}
	if planned == 0 {
		t.Fatal("no row of ci/go_test_split_weights.tsv was planned")
	}
	t.Logf("%d one-row removals planned, %d over the wall model", planned, over)
}
