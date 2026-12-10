package venueplan_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/venueplan"
)

// everyThirdPackage keeps the rows of the 1st, 4th, 7th... package run of rows: the selection the parity fixtures
// recorded (a change set that selects some packages).
func everyThirdPackage(rows []venueplan.Row) []venueplan.Row {
	var out []venueplan.Row
	n, last := 0, ""
	for _, r := range rows {
		if r.Pkg != last {
			n++
			last = r.Pkg
		}
		if n%3 == 1 {
			out = append(out, r)
		}
	}
	return out
}

// The Go planner prints what the deleted awk planner printed, byte for byte (testdata/parity/expected.tsv: the old
// outputs' sizes and sha256, recorded from the old check_go.sh and awk; see its header): whole plans, legs of 6 and 8,
// legs of a selection, a synthetic set of ties and odd weights, and a set whose fields look like numbers.
func TestPlanMatchesTheRecordedOldPlans(t *testing.T) {
	t.Parallel()
	dir := filepath.Join("testdata", "parity")
	raw, err := os.ReadFile(filepath.Join(dir, "expected.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	read := func(set, name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, set, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	sets, kinds := map[string]bool{}, map[string]int{}
	for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 5 {
			t.Fatalf("expected.tsv row %q: want set, commits, case, bytes, sha256", line)
		}
		set, name, size, sum := f[0], f[2], f[3], f[4]
		parts := strings.Split(name, "-")
		var nums []int
		for _, p := range parts[1:] {
			n, err := strconv.Atoi(p)
			if err != nil {
				t.Fatalf("expected.tsv case %q", name)
			}
			nums = append(nums, n)
		}
		rows, err := venueplan.ReadRows(strings.NewReader(read(set, "rows.tsv")))
		if err != nil {
			t.Fatal(err)
		}
		weights := venueplan.ParseWeights(read(set, "weights.tsv"))
		var out bytes.Buffer
		switch {
		case parts[0] == "plan" && len(nums) == 1:
			err = venueplan.Assign(rows, weights, nums[0]).WritePlan(&out)
		case parts[0] == "slice" && len(nums) == 2:
			err = venueplan.Assign(rows, weights, nums[1]).WriteSlice(&out, nums[0])
		case parts[0] == "selslice" && len(nums) == 2:
			err = venueplan.Assign(everyThirdPackage(rows), weights, nums[1]).WriteSlice(&out, nums[0])
		default:
			t.Fatalf("expected.tsv case %q", name)
		}
		if err != nil {
			t.Fatal(err)
		}
		got := sha256.Sum256(out.Bytes())
		if strconv.Itoa(out.Len()) != size || hex.EncodeToString(got[:]) != sum {
			t.Errorf("%s %s: the Go planner printed %d bytes (sha256 %x), the old planner %s bytes (sha256 %s):\n%s", set, name, out.Len(), got, size, sum, out.String())
		}
		sets[set] = true
		kinds[parts[0]]++
	}
	if len(sets) != 5 || kinds["plan"] != 18 || kinds["slice"] != 17 || kinds["selslice"] != 6 {
		t.Fatalf("expected.tsv holds %v over %d sets, want 18 plan, 17 slice and 6 selslice cases over 5 sets", kinds, len(sets))
	}
}
