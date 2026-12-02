package syncdispatchruntime

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// CHAOS-14367: the backfill-run rule lives in one constant. A SQL site that spells the rule out again can drift from
// the others (admission reads, the guard's active count, the backfill wait gauge), so the literal may appear once.
func TestBackfillRunPredicateCensus(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	const ident = "backfillRunPredicate"
	users := map[string]bool{}
	var literalSites []string
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(src), "\n") {
			if strings.Contains(line, "'backfill'") {
				literalSites = append(literalSites, f+":"+strconv.Itoa(i+1))
			}
			if strings.Contains(line, ident) && !strings.HasPrefix(strings.TrimSpace(line), "//") {
				users[f] = true
			}
		}
	}
	if len(literalSites) != 1 {
		t.Errorf("the 'backfill' SQL literal must appear once (the shared predicate); found %d: %v", len(literalSites), literalSites)
	}
	for _, f := range []string{"admission_order.go", "backfill_wait_gauge.go", "dispatch_guard.go"} {
		if !users[f] {
			t.Errorf("%s does not use %s", f, ident)
		}
	}
}
