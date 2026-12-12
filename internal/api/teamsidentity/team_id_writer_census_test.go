package teamsidentity

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	teamIDTableKind   = "writes a team-keyed table"
	teamIDDynamicKind = "INSERT from a table variable"
)

// teamIDWriters is every production site that writes a row of a table
// keyed by a team id, per function, and how that function's ids reach the
// keyed form. A new writer fails the census until it is listed here with its
// route: an admin writer goes through the write seam (keyTeamIDs, below);
// the other routes build the id from a provider's own key with teamid.Of
// behind the carry. See docs/contribute/architecture/team-attribution.md
// "Team ids".
var teamIDWriters = map[string]astcensus.Row{
	"internal/api/teamsidentity/store.go Store.insertIdentityRow|writes a team-keyed table": {
		Count: 1,
		Why:   "admin: write seam (keyTeamIDs) at the handler; insertTeamRow refuses a bare id",
	},
	"internal/api/teamsidentity/drift.go Store.insertChanges|writes a team-keyed table": {
		Count: 1,
		Why:   "admin import: write seam over teamid.Of(provider, id)",
	},
	"internal/api/teamsidentity/drift.go Store.insertObservation|writes a team-keyed table": {
		Count: 1,
		Why:   "admin import: write seam over teamid.Of(provider, id)",
	},
	"internal/api/teamsidentity/drift_apply.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "admin drift decision: write seam on the path id; an open row with a bare id is refused",
	},
	"internal/streamhandlers/external_clickhouse.go externalInsertQuery|writes a team-keyed table": {
		Count: 2,
		Why:   "team.v1 / identity.v1: teamid.Of(system, id) and teamid.CheckPushed, behind the batch carry",
	},
	"internal/atlassianteams/write.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "native: teamid.Of on the Atlassian team id, behind the carry (synccli)",
	},
	"internal/providersync/github_team_catalog_effects_clickhouse.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "native catalog: teamid.Of, behind CarryFirstTeamCatalogCollector",
	},
	"internal/providersync/gitlab_team_catalog_effects_clickhouse.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "native catalog: teamid.Of, behind CarryFirstTeamCatalogCollector",
	},
	"internal/providersync/jira_team_catalog_effects_clickhouse.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "native catalog: teamid.Of, behind CarryFirstTeamCatalogCollector",
	},
	"internal/providersync/linear_reference_catalog_effects_clickhouse.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "native catalog: teamid.Of, behind CarryFirstTeamCatalogCollector",
	},
	// The one teams statement builder (CHAOS-9999): it writes the ids its
	// callers give it; every caller is listed here with its route.
	"internal/teamprovider/insert.go insertStatement|writes a team-keyed table": {
		Count: 1,
		Why:   "teamprovider.Insert: the ids of its callers above",
	},
	"internal/teamprovider/insert.go restateStatement|writes a team-keyed table": {
		Count: 1,
		Why:   "teamprovider.Restate: ids it selects from stored rows (no new id)",
	},
	// Exception: a test helper that reads that statement back; it writes nothing.
	"internal/teamprovider/teamprovidertest/decode.go <decl>|writes a team-keyed table": {
		Count: 1,
		Why:   "exception: test helper, reads a teamprovider.Insert statement",
	},
	"internal/providersync/team_drift_review.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "native catalog drift staging: the collector's keyed ids",
	},
	"internal/providersync/jira_project_as_team_retire.go <decl>|writes a team-keyed table": {
		Count: 3,
		Why:   "retire: closes and deactivates stored rows, no new id",
	},
	"internal/providersync/team_repo_ownership_derivation_clickhouse.go <decl>|writes a team-keyed table": {
		Count: 2,
		Why:   "derivation: ids of stored active team rows (the plain insert and the insert with the share)",
	},
	// Exception: a test seed. It stores a retired (inactive) bare id beside
	// its keyed id on purpose, the state the reader tests of the retraction
	// rows need. No production binary imports the package.
	"internal/testsupport/retractionseed/retractionseed.go seedTeams|writes a team-keyed table": {
		Count: 1,
		Why:   "exception: test seed of a retired bare id beside its keyed id",
	},
}

// teamIDDynamicWriters is every production site that builds an INSERT from a
// table name held in a variable, and why it may write a team-keyed table
// without the seam or does not write one.
var teamIDDynamicWriters = map[string]astcensus.Row{
	"internal/providersync/team_id_carry.go teamIDCarryRun.write|INSERT from a table variable": {
		Count: 1,
		Why:   "the carry: keyed ids only (teamIDCarryGuard)",
	},
	"internal/providersync/catalog_evidence_start.go writeCatalogEvidenceCarry|INSERT from a table variable": {
		Count: 1,
		Why:   "CHAOS-10521 evidence start: stored link rows written again (at the evidence, and the old key as an empty interval), the team id is the stored one",
	},
	"internal/providersync/ownership_interval_compaction.go ownershipCompactionPlan.applyRuns|INSERT from a table variable": {
		Count: 1,
		Why:   "CHAOS-9556 compaction and restore: stored ownership rows written again under their own key (valid_to, updated_at), the team id is the stored one",
	},
	"internal/providersync/ownership_interval_compaction.go restoreOwnershipOrg|INSERT from a table variable": {
		Count: 1,
		Why:   "CHAOS-9556 compaction and restore: stored ownership rows written again under their own key (valid_to, updated_at), the team id is the stored one",
	},
	"internal/providersync/ownership_interval_compaction.go ownershipCompactionSpec.backupInsert|INSERT from a table variable": {
		Count: 1,
		Why:   "CHAOS-9556 backup table copy of the compaction",
	},
	"internal/providersync/work_item_dependency_drain.go RestoreWorkItemDependencyDrain|INSERT from a table variable": {
		Count: 1,
		Why:   "CHAOS-9706 drain restore: work_item_dependencies rows copied whole (every column) from the backup, no team column is built",
	},
	"internal/providersync/work_item_dependency_drain.go applyDependencyDrain|INSERT from a table variable": {
		Count: 1,
		Why:   "CHAOS-9706 drain backup copy: work_item_dependencies rows copied whole (every column) from the backup, no team column is built",
	},
	"internal/chmigrate/apply.go applyBaseline|INSERT from a table variable": {
		Count: 1,
		Why:   "schema migrations: no team row",
	},
	"internal/chmigrate/apply.go recordVersions|INSERT from a table variable": {
		Count: 1,
		Why:   "schema migrations: no team row",
	},
	"internal/providerfoundation/sinks.go DefaultClickHouseBatch|INSERT from a table variable": {
		Count: 1,
		Why:   "raw provider record tables: no team-keyed table",
	},
	// The stale-key rule of the daily metric families writes a row of zeros
	// over a stored key of a derived daily table. It stores the team id that
	// the superseded row holds, also a bare id of a team that was replaced: a
	// keyed id would be another key and would leave the old row in place. It
	// writes no team row and no link row (package teamkeytables).
	"internal/jobs/metrics/daily/stale_team_keys.go writeStaleKeyZeroRows|INSERT from a table variable": {
		Count: 1,
		Why:   "stale-key rule: the stored id of the superseded row, daily metric tables only",
	},
	// The empty-run retraction of benchmarking copies the key of the stored row
	// it retracts (scope_key is a team id only in a scope_type 'team' row); it
	// computes no team and writes no team row and no link row.
	"internal/jobs/metrics/daily/benchmarking_empty_run_retire.go BenchmarkingFinalizeExecutor.retireTable|INSERT from a table variable": {
		Count: 1,
		Why:   "benchmarking empty-run retraction: the stored key of the retired row, the six benchmarking output tables only",
	},
	// Exception: `dho fixtures generate` writes contrived CI data, the frozen
	// fixture world's rows as they are, into an organization that holds no
	// synced data (it refuses one without --allow-mixed-org). Its team ids
	// are the frozen world's; a carry or the seam keys them at the first
	// real write of that organization.
	"internal/fixturescli/generate.go LoadWorld|INSERT from a table variable": {
		Count: 1,
		Why:   "exception: dho fixtures generate, contrived CI data",
	},
	"internal/fixturescli/synthetic.go FrozenTarget.Load|INSERT from a table variable": {
		Count: 1,
		Why:   "exception: dho fixtures generate, contrived CI data",
	},
}

var (
	teamIDTableInsert = regexp.MustCompile("(?i)INSERT INTO `?(teams|identities|team_memberships|team_project_ownership|team_repo_ownership|team_sync_policies|team_drift_changes|manual_attribution_fallbacks|team_provider_observations)\\b")
	// adminTeamIDWrite is a call that writes a team id (or a row that names
	// one) in this package.
	adminTeamIDWrite = regexp.MustCompile(`\.(DeleteTeam|CreateOrUpdateTeam|SetMembers|AddMembers|RemoveMembers|CreateOrUpdateIdentity|insertTeamRow|insertIdentityRow|insertTeamMembership|insertManualFallback|applyChange|applyIdentityMembershipChange|expireConflict|projectTeam|insertObservation|insertChanges|markPending|insertDecisionRows)\(`)
)

var teamIDWriterRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 1000,
	Match:    matchTeamIDTableInsert,
}

var teamIDDynamicRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 1000,
	Match:    matchTeamIDDynamicInsert,
}

func matchTeamIDTableInsert(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok {
		return nil
	}
	text, ok := stringValue(lit)
	if !ok {
		return nil
	}
	var kinds []string
	for range teamIDTableInsert.FindAllString(text, -1) {
		kinds = append(kinds, teamIDTableKind)
	}
	return kinds
}

// A quoted statement head that a + joins to the table name: the literal ends the left operand of a +.
func matchTeamIDDynamicInsert(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || !strings.HasPrefix(lit.Value, "\"") {
		return nil
	}
	text, ok := stringValue(lit)
	if !ok || !strings.EqualFold(text, "INSERT INTO ") && !strings.EqualFold(text, "INSERT INTO `") {
		return nil
	}
	var child ast.Expr = lit
	for i := len(stack) - 2; i >= 0; i-- {
		sum, ok := stack[i].(*ast.BinaryExpr)
		if !ok || sum.Op != token.ADD {
			return nil
		}
		if sum.X == child {
			return []string{teamIDDynamicKind}
		}
		child = sum
	}
	return nil
}

// TestEveryTeamIDWriterGoesThroughTheWriteSeamCensus fails when a site that
// writes a team-keyed table appears outside the writers above, and when a
// function of this package that writes a team id is not a store method and
// does not run the write seam before its first write.
func TestEveryTeamIDWriterGoesThroughTheWriteSeamCensus(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, teamIDWriterRule, teamIDWriters)
	astcensus.Check(t, root, teamIDDynamicRule, teamIDDynamicWriters)

	// Every function of this package that writes a team id runs the seam
	// first, or is a store method behind a handler that did.
	handlers := 0
	for file, source := range packageSources(t, filepath.Join(root, "internal", "api", "teamsidentity")) {
		for _, fn := range splitFuncs(source) {
			first := adminTeamIDWrite.FindStringIndex(fn.body)
			if first == nil || strings.HasPrefix(fn.decl, "func (s Store)") {
				continue
			}
			handlers++
			seam := strings.Index(fn.body, "h.keyTeamIDs(")
			if seam < 0 || seam > first[0] {
				t.Errorf("%s: %s writes a team id without running h.keyTeamIDs before it", file, fn.decl)
			}
		}
	}
	if handlers != 8 {
		t.Errorf("%d functions outside the store write a team id, want 8 (createOrUpdateTeam, updateTeam, deleteTeam, createOrUpdateIdentity, confirmMembers, confirmInferredMembers, importTeams, decideChanges)", handlers)
	}
	// The store refuses a bare id before the write it guards.
	store := packageSources(t, filepath.Join(root, "internal", "api", "teamsidentity"))
	for file, fnName := range map[string]string{
		"store.go":       "func (s Store) insertTeamRow(",
		"drift_apply.go": "func (s Store) insertTeamMembership(",
	} {
		guardedBeforeBatch(t, store[file], fnName)
	}
	guardedBeforeBatch(t, store["drift_apply.go"], "func (s Store) insertManualFallback(")
}

func guardedBeforeBatch(t *testing.T, source, decl string) {
	t.Helper()
	for _, fn := range splitFuncs(source) {
		if !strings.HasPrefix(fn.decl, decl) {
			continue
		}
		guard, batch := strings.Index(fn.body, "checkKeyedTeamID("), strings.Index(fn.body, "PrepareBatch(")
		if batch < 0 {
			batch = strings.Index(fn.body, "teamprovider.Insert(")
		}
		if guard < 0 || batch < 0 || guard > batch {
			t.Errorf("%s: checkKeyedTeamID does not run before its write", decl)
		}
		return
	}
	t.Errorf("%s not found", decl)
}

type sourceFunc struct{ decl, body string }

func splitFuncs(source string) []sourceFunc {
	var out []sourceFunc
	parts := strings.Split(source, "\nfunc ")
	for _, part := range parts[1:] {
		decl, body, _ := strings.Cut(part, "\n")
		out = append(out, sourceFunc{decl: "func " + decl, body: body})
	}
	return out
}

func packageSources(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		out[name] = string(data)
	}
	if len(out) == 0 {
		t.Fatal("no source read")
	}
	return out
}

func TestTeamIDCensusFlagsAPlantedWriter(t *testing.T) {
	root := writeCensusTree(t, map[string]string{
		"internal/api/teamsidentity/store.go": "package p\n\nfunc insertTeamRow() {\n\t_ = \"INSERT INTO team_memberships (team_id) VALUES ($1)\"\n\t_ = \"INSERT INTO team_memberships (team_id) VALUES ($1)\"\n}\n",
		"internal/y/y.go":                     "package y\n\nfunc g(table string) string {\n\treturn \"INSERT INTO \" + table + \" (id) VALUES (1)\"\n}\n",
		"internal/v/v.go":                     "package v\n\nfunc h(prefix, table string) string {\n\treturn prefix + \"INSERT INTO \" + table\n}\n",
	})
	writerRule, dynamicRule := teamIDWriterRule, teamIDDynamicRule
	writerRule.MinFiles, dynamicRule.MinFiles = 0, 0
	rows := map[string]astcensus.Row{
		astcensus.Key("internal/api/teamsidentity/store.go", "insertTeamRow", teamIDTableKind): {Count: 1, Why: "planted"},
	}
	for name, got := range map[string]func() ([]string, error){
		"writers": func() ([]string, error) { return astcensus.CheckProblems(root, writerRule, rows) },
		"dynamic": func() ([]string, error) { return astcensus.CheckProblems(root, dynamicRule, nil) },
	} {
		problems, err := got()
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"writers": "internal/api/teamsidentity/store.go insertTeamRow|writes a team-keyed table: found 2, row says 1",
			"dynamic": "internal/v/v.go h|INSERT from a table variable: found 1, no row\ninternal/y/y.go g|INSERT from a table variable: found 1, no row",
		}[name]
		if strings.Join(problems, "\n") != want {
			t.Errorf("%s: problems %q, want %q", name, problems, want)
		}
	}
}

func plantedDynamicProblems(t *testing.T, source string) []string {
	t.Helper()
	root := writeCensusTree(t, map[string]string{"internal/h/h.go": source})
	rule := teamIDDynamicRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

func TestTeamIDDynamicCensusIgnoresChainEndHead(t *testing.T) {
	source := "package h\n\nfunc g(p string) string {\n\treturn p + \"INSERT INTO \"\n}\n"
	if problems := plantedDynamicProblems(t, source); len(problems) != 0 {
		t.Errorf("a head at the end of a chain gave %q, want none", problems)
	}
}

func TestTeamIDDynamicCensusIgnoresRawBacktickHead(t *testing.T) {
	source := "package h\n\nfunc g(table string) string {\n\treturn `INSERT INTO ` + table\n}\n"
	if problems := plantedDynamicProblems(t, source); len(problems) != 0 {
		t.Errorf("a raw backtick head gave %q, want none", problems)
	}
}
