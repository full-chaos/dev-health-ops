package testshard_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-15424: a test leg writes the G2 decision it planned from to the file DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT names (one line:
// `g2 <decision> split <sha12>`, or `g2 off` when the leg plans from the committed rows), and the go-quality fan-in compares the
// receipts of every test leg (shardplan g2-compare). Every row is synthetic.

const g2ReceiptEnv = "DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT="

// g2LegReceipts runs the test legs of g2Count named by shards, each in a process of its own with its own receipt file, and returns
// the receipts and the stderr of each leg.
func g2LegReceipts(t *testing.T, env []string, shards []int) ([]shardplan.G2Receipt, []string) {
	t.Helper()
	receipts := make([]shardplan.G2Receipt, len(shards))
	errs := make([]string, len(shards))
	t.Run("legs", func(t *testing.T) {
		for i, shard := range shards {
			t.Run("leg-"+strconv.Itoa(shard), func(t *testing.T) {
				t.Parallel()
				leg := "test-" + strconv.Itoa(shard) + "-of-" + g2Count
				path := filepath.Join(t.TempDir(), "g2-receipt", leg+".g2")
				_, errs[i] = splitList(t, append(append([]string(nil), env...), g2ReceiptEnv+path), strconv.Itoa(shard))
				text, err := os.ReadFile(path)
				if err != nil {
					t.Errorf("%s wrote no receipt: %v", leg, err)
				}
				receipts[i] = shardplan.G2Receipt{Leg: leg, Text: string(text)}
			})
		}
	})
	return receipts, errs
}

func g2WantOf(receipts []shardplan.G2Receipt) []string {
	var want []string
	for _, r := range receipts {
		want = append(want, r.Leg)
	}
	return want
}

func TestEveryTestLegWritesAG2ReceiptTheFanInAccepts(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	total := 0.0
	for _, r := range rows {
		total += float64(atoi(r[1]))
	}
	dir, sha := g2Bundle(t, key, rows, total, true)
	var shards []int
	for k := 1; k <= atoi(g2Count); k++ {
		shards = append(shards, k)
	}
	receipts, errs := g2LegReceipts(t, bundleEnv(dir, sha), shards)
	want := g2WantOf(receipts)
	r := shardplan.G2Compare(want, receipts)
	if r.Code != 0 || !strings.HasPrefix(r.Stdout, "g2 shares ") || !strings.HasSuffix(r.Stdout, " x"+g2Count+"\n") {
		t.Fatalf("the fan-in refuses the receipts of the legs of one bundle: exit %d, stdout %q, stderr %q", r.Code, r.Stdout, r.Stderr)
	}
	for i, e := range errs {
		printed := g2Lines(e)
		if len(printed) != 1 || strings.TrimPrefix(printed[0], "shard-weights ")+"\n" != receipts[i].Text {
			t.Errorf("%s: the receipt %q is not the line the leg printed, %q", receipts[i].Leg, receipts[i].Text, printed)
		}
	}
	forged := append([]shardplan.G2Receipt(nil), receipts...)
	forged[4].Text = "g2 off\n"
	if r := shardplan.G2Compare(want, forged); r.Code != 1 || !strings.Contains(r.Stderr, "leg test-5-of-13 holds 'g2 off'") || !strings.Contains(r.Stderr, "leg test-1-of-13 holds 'g2 shares ") {
		t.Errorf("a leg that planned from the committed rows: exit %d, stderr %q; want exit 1 naming test-5-of-13 and test-1-of-13", r.Code, r.Stderr)
	}
}

func TestATestLegWritesTheCommittedDecisionOfAG2RefusalAsItsReceipt(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	dir, sha := g2Bundle(t, key, rows, 20000, true)
	receipts, _ := g2LegReceipts(t, bundleEnv(dir, sha), []int{1, 13})
	for _, r := range receipts {
		if !strings.HasPrefix(r.Text, "g2 committed ") || !strings.Contains(r.Text, "a leg over 720 s") {
			t.Errorf("%s: receipt %q, want a `g2 committed ... a leg over 720 s` line", r.Leg, r.Text)
		}
	}
	if r := shardplan.G2Compare(g2WantOf(receipts), receipts); r.Code != 0 || !strings.HasPrefix(r.Stdout, "g2 committed ") {
		t.Errorf("exit %d, stdout %q, stderr %q; want the fan-in to accept equal committed receipts", r.Code, r.Stdout, r.Stderr)
	}
}

func TestATestLegWritesG2OffWhenItPlansFromTheCommittedRows(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	plain, digest := g2Bundle(t, key, rows, 100, false)
	for name, env := range map[string][]string{"a bundle without v2 tables": bundleEnv(plain, digest), "no bundle": nil} {
		receipts, _ := g2LegReceipts(t, env, []int{1, 13})
		for _, r := range receipts {
			if r.Text != "g2 off\n" {
				t.Errorf("%s, %s: receipt %q, want \"g2 off\"", name, r.Leg, r.Text)
			}
		}
	}
}

func TestNoG2ReceiptIsWrittenWithoutItsVariable(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	dir, sha := g2Bundle(t, key, rows, 100, true)
	control := filepath.Join(t.TempDir(), "g2-receipt", "test-1-of-13.g2")
	splitList(t, append(bundleEnv(dir, sha), g2ReceiptEnv+control), "1")
	if _, err := os.Stat(control); err != nil {
		t.Errorf("control: the leg with the variable wrote no receipt: %v", err)
	}
	tmp := t.TempDir()
	splitList(t, append(bundleEnv(dir, sha), "TMPDIR="+tmp), "1")
	err := filepath.WalkDir(tmp, func(path string, d os.DirEntry, err error) error {
		if err == nil && (strings.HasSuffix(path, ".g2") || strings.Contains(path, "g2-receipt")) {
			t.Errorf("a leg with no %s wrote %s", strings.TrimSuffix(g2ReceiptEnv, "="), path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
