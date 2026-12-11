package checkgo_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The race plan (shardplan.Plan) places each solo package first, so its weight pre-loads the shard it runs in and the other
// packages fill the lighter shards. The solo package still runs last in its leg; only the accounting changes.

const soloLoadMod = "example.test/m"

var soloLoadWeights = map[string]int{"s": 150, "a": 100, "b": 100, "c": 100, "d": 100, "e": 100, "f": 100}

func soloLoadFixture(t *testing.T) (weights, solo string, pkgs []string) {
	t.Helper()
	dir := t.TempDir()
	var w strings.Builder
	for _, k := range []string{"s", "a", "b", "c", "d", "e", "f"} {
		fmt.Fprintf(&w, "%s\t%d\n", k, soloLoadWeights[k])
		pkgs = append(pkgs, soloLoadMod+"/"+k)
	}
	weights = filepath.Join(dir, "weights.tsv")
	solo = filepath.Join(dir, "solo.tsv")
	if err := os.WriteFile(weights, []byte(w.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(solo, []byte("s\tstand-in\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return weights, solo, pkgs
}

func soloLoadSpread(loads []int, heaviestShared int) (int, bool) {
	lo, hi := loads[0], loads[0]
	for _, l := range loads {
		lo, hi = min(lo, l), max(hi, l)
	}
	return hi - lo, hi-lo <= heaviestShared
}

func TestSoloWeightCountsInItsShardLoad(t *testing.T) {
	weights, solo, pkgs := soloLoadFixture(t)
	const count = 3
	loads := make([]int, count)
	var seen []string
	soloShard := 0
	for k := 1; k <= count; k++ {
		shared := shardPlan(t, soloLoadMod, pkgs, k, count, weights, solo, "")
		alone := shardPlan(t, soloLoadMod, pkgs, k, count, weights, solo, "solo")
		for _, p := range append(slices.Clone(shared), alone...) {
			loads[k-1] += soloLoadWeights[strings.TrimPrefix(p, soloLoadMod+"/")]
			seen = append(seen, p)
		}
		if len(alone) > 0 {
			if !slices.Equal(alone, []string{soloLoadMod + "/s"}) {
				t.Fatalf("shard %d solo part %v, want only the solo package", k, alone)
			}
			soloShard = k
		}
	}
	slices.Sort(seen)
	want := slices.Clone(pkgs)
	slices.Sort(want)
	if !slices.Equal(seen, want) {
		t.Fatalf("shared and solo parts of all shards are not an exactly-once partition: %v want %v", seen, want)
	}
	if soloShard != 1 {
		t.Fatalf("the solo package ran in shard %d, want shard 1 (lightest, lowest index, when every shard is empty)", soloShard)
	}
	if spread, ok := soloLoadSpread(loads, 100); !ok {
		t.Fatalf("shard loads %v (solo weight included) differ by %d, more than the heaviest shared package (100): the solo weight is not counted in the split", loads, spread)
	}
}

// go test starts packages in the order it is given, so a shard lists its packages heaviest first.
var orderWeights = map[string]int{"a": 5, "b": 90, "c": 20, "d": 90, "e": 1, "f": 60}

func orderFixture(t *testing.T) (weights string, pkgs []string) {
	t.Helper()
	var w strings.Builder
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		fmt.Fprintf(&w, "%s\t%d\n", k, orderWeights[k])
		pkgs = append(pkgs, soloLoadMod+"/"+k)
	}
	weights = filepath.Join(t.TempDir(), "weights.tsv")
	if err := os.WriteFile(weights, []byte(w.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return weights, pkgs
}

func orderHeavyFirst(t *testing.T, weights string, pkgs []string, count int) (ok bool, detail string) {
	t.Helper()
	var all []string
	for k := 1; k <= count; k++ {
		got := shardPlan(t, soloLoadMod, pkgs, k, count, weights, "", "")
		all = append(all, got...)
		prev := 1 << 30
		for _, p := range got {
			w := orderWeights[strings.TrimPrefix(p, soloLoadMod+"/")]
			if w > prev {
				return false, fmt.Sprintf("shard %d/%d lists %v: a package of weight %d follows a lighter one", k, count, got, w)
			}
			prev = w
		}
	}
	slices.Sort(all)
	want := slices.Clone(pkgs)
	slices.Sort(want)
	if !slices.Equal(all, want) {
		return false, fmt.Sprintf("the shards %v are not an exactly-once partition of %v", all, want)
	}
	return true, ""
}

func TestRaceShardListsHeaviestFirst(t *testing.T) {
	weights, pkgs := orderFixture(t)
	for count := 1; count <= 4; count++ {
		if ok, detail := orderHeavyFirst(t, weights, pkgs, count); !ok {
			t.Fatalf("count %d: %s", count, detail)
		}
	}
}
