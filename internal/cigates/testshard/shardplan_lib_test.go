package testshard_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// planRun runs the shard planner that check_go.sh builds (shardplan.Plan; with cutkey set, the names-mode cut) in this process,
// with settings named like the flags of `shardplan plan`. A table setting names a file, read as cmd/shardplan reads it.
func planRun(t *testing.T, vars map[string]string, input string) shardplan.Result {
	t.Helper()
	var c shardplan.Config
	text := map[string]*string{"mod": &c.Mod, "shard": &c.Shard, "count": &c.Count, "defw": &c.Defw, "part": &c.Part,
		"serial": &c.Serial, "serialx": &c.Serialx, "chain": &c.Chain, "rserial": &c.Rserial, "rk": &c.Rk, "rcap": &c.Rcap,
		"cutkey": &c.Cutkey, "cutparts": &c.Cutparts, "cutpart": &c.Cutpart, "restpart": &c.Restpart}
	tables := map[string]*shardplan.Table{"weights": &c.Weights, "solo": &c.Solo, "pin": &c.Pin, "splits": &c.Splits,
		"tests": &c.Tests, "apart": &c.Apart, "tapart": &c.Tapart}
	for name, v := range vars {
		if p, ok := text[name]; ok {
			*p = v
		} else if p, ok := tables[name]; ok {
			*p = planTable(v)
		} else {
			t.Fatalf("planRun: no planner setting %q", name)
		}
	}
	return shardplan.Plan(c, input)
}

// planTable is the table a planner flag names: "" is no table, and a missing or unreadable file reads as empty.
func planTable(path string) shardplan.Table {
	if path == "" {
		return shardplan.Table{}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return shardplan.Table{Path: path}
	}
	return shardplan.Table{Path: path, Text: string(b)}
}

// planErr is nil for a run that exited 0, else an error with the exit code and what the run printed.
func planErr(r shardplan.Result) error {
	if r.Code == 0 {
		return nil
	}
	return fmt.Errorf("exit status %d: %s%s", r.Code, r.Stdout, r.Stderr)
}
