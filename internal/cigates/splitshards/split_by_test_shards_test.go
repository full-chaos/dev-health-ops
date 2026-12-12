//go:build !race

package splitshards_test

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// A package file of ci/go_integration_shards.d with a `split-by-test N` row runs as N parts of its top-level tests inside
// the `packages` shards (CHAOS-13520). Every name the compiled package registers under the integration tag that a shard
// runs (the integration-only names, every name under a tag-only hook) must run in exactly one packages shard of the
// emitted matrix, and the package must sit in at most N shards.

var packagesShardRE = regexp.MustCompile(`\{"target":"packages","shard":([0-9]+)\}`)

// allShardsHeader opens the part of one packages shard in `integration-shard packages all --dry-run`.
var allShardsHeader = regexp.MustCompile(`(?m)^==> integration-shard packages ([0-9]+) --dry-run\n`)

type splitPackage struct {
	key   string
	parts int
}

func splitPackages(t *testing.T, dir string) []splitPackage {
	t.Helper()
	var out []splitPackage
	for _, f := range rowFiles(t, dir) {
		key, parts := "", 0
		for _, line := range strings.Split(readText(t, f), "\n") {
			fields := strings.Split(line, "\t")
			if len(fields) != 2 || strings.HasPrefix(line, "#") {
				continue
			}
			switch {
			case fields[0] == "split-by-test":
				n, err := strconv.Atoi(fields[1])
				if err != nil {
					t.Fatalf("%s: split-by-test %q: %v", f, fields[1], err)
				}
				parts = n
			case strings.Contains(fields[0], "/"):
				key = fields[0]
			}
		}
		if parts > 0 {
			out = append(out, splitPackage{key: key, parts: parts})
		}
	}
	return out
}

func planCmd(root string, extra ...string) freeSpec {
	return freeSpec{dir: root, env: inheritedEnv([]string{"GITHUB_OUTPUT", "INTEGRATION_AFFECTED_FILE"}, extra...)}
}

func packagesShards(t *testing.T, root string) []int {
	t.Helper()
	r := planCmd(root).run("bash", "ci/check_go.sh", "integration-shard-plan")
	if r.code != 0 {
		t.Fatalf("integration-shard-plan: exit %d: %s%s", r.code, r.stdout, r.stderr)
	}
	var shards []int
	for _, m := range packagesShardRE.FindAllStringSubmatch(r.stdout, -1) {
		n, _ := strconv.Atoi(m[1])
		shards = append(shards, n)
	}
	if len(shards) == 0 {
		t.Fatal("the integration matrix emits no packages shard")
	}
	return shards
}

func TestEverySplitByTestNameRunsInExactlyOnePackagesShard(t *testing.T) {
	t.Parallel()
	root := rootOf(t)
	split := splitPackages(t, filepath.Join(root, "ci/go_integration_shards.d"))
	if len(split) == 0 {
		t.Skip("no package of ci/go_integration_shards.d declares split-by-test")
	}
	// The per-package listings compile while the all-shards dry run below runs (bounded by listingSlots).
	tc := pinnedGoToolchain(t)
	for _, sp := range split {
		startListing(root, tc, listingKey{pkg: sp.key, tags: "integration"})
	}
	shards := packagesShards(t, root)
	// One plan for every packages shard: `integration-shard packages all --dry-run` prints each shard's own --dry-run after
	// a header line (internal/cigates/integrationshards holds the two equal byte for byte).
	all := planCmd(root).run("bash", "ci/check_go.sh", "integration-shard", "packages", "all", "--dry-run")
	if all.code != 0 {
		t.Fatalf("integration-shard packages all --dry-run: exit %d: %s%s", all.code, all.stdout, all.stderr)
	}
	parts := map[int]string{}
	loc := allShardsHeader.FindAllStringSubmatchIndex(all.stdout, -1)
	for i, m := range loc {
		n, _ := strconv.Atoi(all.stdout[m[2]:m[3]])
		end := len(all.stdout)
		if i+1 < len(loc) {
			end = loc[i+1][0]
		}
		if _, dup := parts[n]; dup {
			t.Errorf("the all-shards dry run prints packages shard %d twice", n)
		}
		parts[n] = all.stdout[m[1]:end]
	}
	runs := map[string][]string{}  // key -> every name a shard's dry run selected (with repeats)
	inShards := map[string][]int{} // key -> the shards that ran it
	for _, shard := range shards {
		part, ok := parts[shard]
		if !ok {
			t.Errorf("the all-shards dry run prints no part for packages shard %d", shard)
			continue
		}
		seen := map[string]bool{}
		for _, l := range runLines(part, "  SHARD-TEST ") {
			key, name, ok := strings.Cut(l, " ")
			if !ok {
				t.Errorf("shard %d: malformed SHARD-TEST line %q", shard, l)
				continue
			}
			runs[key] = append(runs[key], name)
			if !seen[key] {
				seen[key] = true
				inShards[key] = append(inShards[key], shard)
			}
		}
	}
	if len(parts) != len(shards) {
		t.Errorf("the all-shards dry run prints %d shard part(s), the matrix lists %d packages shard(s)", len(parts), len(shards))
	}
	if t.Failed() {
		return
	}
	for _, sp := range split {
		t.Run(sp.key, func(t *testing.T) {
			t.Parallel()
			listed := goTestList(t, root, sp.key)
			want, hook := taggedOnly(t, root, sp.key)
			if hook != "" {
				want = listed
			}
			got := map[string]int{}
			for _, n := range runs[sp.key] {
				got[n]++
			}
			var missing, twice, extra []string
			for n := range want {
				if !listed[n] {
					t.Errorf("%s: the oracle names %s, which go test -tags=integration -list does not list", sp.key, n)
				}
				if got[n] == 0 {
					missing = append(missing, n)
				}
			}
			for n, c := range got {
				if c > 1 {
					twice = append(twice, n)
				}
				if !want[n] {
					extra = append(extra, n)
				}
			}
			sort.Strings(missing)
			sort.Strings(twice)
			sort.Strings(extra)
			if len(missing) > 0 || len(twice) > 0 || len(extra) > 0 {
				t.Errorf("in no shard (%d): %v; in two shards (%d): %v; not a name its shards run (%d): %v",
					len(missing), missing[:min(5, len(missing))], len(twice), twice[:min(5, len(twice))], len(extra), extra[:min(5, len(extra))])
			}
			if n := len(inShards[sp.key]); n == 0 || n > sp.parts {
				t.Errorf("%s runs in %d packages shard(s) %v, want 1..%d (its split-by-test parts)", sp.key, n, inShards[sp.key], sp.parts)
			}
		})
	}
}

func copyManifest(t *testing.T, src string) string {
	t.Helper()
	dir := t.TempDir()
	for _, f := range rowFiles(t, src) {
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(f)), []byte(readText(t, f)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func tail(s string) string {
	if len(s) > 2000 {
		return "..." + s[len(s)-2000:]
	}
	return s
}
