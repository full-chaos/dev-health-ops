//go:build integration

package pgmigrate_test

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
)

var downSchemaStatement = regexp.MustCompile(`(?im)^\s*(CREATE|DROP|ALTER|UPDATE|DELETE)\b`)

// forwardOnlyRevisions are the chain revisions whose down file only refuses (it holds no schema statement), such as the
// drop of a table: nothing reverts them, and a downgrade that has to cross one is refused.
func forwardOnlyRevisions(t *testing.T) map[string]bool {
	t.Helper()
	down, err := pgmigrate.LoadDownChain()
	if err != nil {
		t.Fatal(err)
	}
	only := map[string]bool{}
	for _, file := range down {
		if !downSchemaStatement.MatchString(file.SQL) {
			only[file.Revision] = true
		}
	}
	return only
}

// tailRoundTrip is check (g) of the post-freeze rule (CHAOS-10751): for every Go-only revision above the baseline, the
// schema after its down file equals the schema the upgrade to the previous revision builds, and up again returns to
// the head. A revision that changes nothing in the recorded shape fails, because the comparison would measure nothing.
func tailRoundTrip(t *testing.T) {
	t.Helper()
	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	first := len(pgmigrate.ChainThrough(chain, floor(t)))
	if first == len(chain) {
		t.Skip("the Go-only tail is empty")
	}
	d := newDownInstance(t)
	want := map[int]string{}
	for k := first; k <= len(chain); k++ {
		want[k] = schemaShape(t, d.at(t, k))
		if k > first && want[k] == want[k-1] {
			t.Fatalf("chain revision %s changes nothing recorded in the shape: the comparison measures nothing", chain[k-1].Revision)
		}
	}
	head := d.at(t, len(chain))
	only := forwardOnlyRevisions(t)
	for k := len(chain) - 1; k >= first; k-- {
		if only[chain[k].Revision] {
			before := schemaShape(t, head)
			code, _, stderr := goDowngrade(t, head, previousName(t, chain, k))
			if code == cli.ExitOK || schemaShape(t, head) != before {
				t.Fatalf("forward-only revision %s: downgrade exit %d stderr %s, want a refusal that leaves the schema alone", chain[k].Revision, code, stderr)
			}
			head = d.at(t, k) // the revisions below it are judged on a database that never ran it
			continue
		}
		code, stdout, stderr := goDowngrade(t, head, previousName(t, chain, k))
		if code != cli.ExitOK {
			t.Fatalf("downgrade %s -> %s: exit %d stderr %s", chain[k].Revision, previousName(t, chain, k), code, stderr)
		}
		var result pgmigrate.DowngradeResult
		if err := json.Unmarshal([]byte(stdout), &result); err != nil || !reflect.DeepEqual(result.Reverted, []string{chain[k].Revision}) {
			t.Fatalf("downgrade one step from %s: result %q (%v)", chain[k].Revision, stdout, err)
		}
		if got := schemaShape(t, head); got != want[k] {
			t.Fatalf("after reverting %s the schema is not the one the upgrade to %s builds:\n%s", chain[k].Revision, previousName(t, chain, k), shapeDiff(want[k], got))
		}
	}
	baseline, err := pgmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgmigrate.Upgrade(context.Background(), connect(t, head), baseline, chain); err != nil {
		t.Fatal(err)
	}
	if got := schemaShape(t, head); got != want[len(chain)] {
		t.Fatalf("up, down, up did not return to the head:\n%s", shapeDiff(want[len(chain)], got))
	}
}

func TestEveryGoOnlyTailRevisionGoesUpAndDownToThePreviousSchema(t *testing.T) { tailRoundTrip(t) }

func TestAPlantedTailGoesUpAndDownToThePreviousSchema(t *testing.T) {
	pgmigrate.UsePlantedChain(t, os.DirFS("testdata/postfreeze/two"))
	tailRoundTrip(t)
}
