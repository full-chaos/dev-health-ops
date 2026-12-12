package providersync

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The two census facts the absence proof of inferred_repo_ownership stands on
// (CHAOS-9349): the derivation is the only writer of new inferred rows (its
// scope), and every statement that removes a row of an input table is named
// with why a recorded key of a removed row cannot hold a close for ever, or why
// its removal is witnessed.

const (
	teamRepoOwnershipWriteKind      = "writes team_repo_ownership"
	teamRepoOwnershipDynamicWrite   = "INSERT from a table variable into team_repo_ownership"
	teamRepoOwnershipRemoveKind     = "removes a derivation input row"
	teamRepoOwnershipDynamicRemoval = "removes rows of a table variable"
)

var (
	teamRepoOwnershipWriteStatic  = regexp.MustCompile("INSERT INTO `?team_repo_ownership`?[\\s(]")
	teamRepoOwnershipInsertName   = regexp.MustCompile("^teamRepoOwnership(?:Share)?Insert$")
	teamRepoOwnershipInputTables  = `(?:work_items|work_item_dependencies|work_graph_issue_pr|team_project_ownership|teams)`
	teamRepoOwnershipRemoveStatic = regexp.MustCompile("(?i)(?:ALTER\\s+TABLE\\s+`?" + teamRepoOwnershipInputTables + "`?\\s+DELETE\\b|DELETE\\s+FROM\\s+`?" +
		teamRepoOwnershipInputTables + "`?\\b|TRUNCATE(?:\\s+TABLE)?(?:\\s+IF\\s+EXISTS)?\\s+`?" + teamRepoOwnershipInputTables + "`?\\b)")
	teamRepoOwnershipRemoveHead    = regexp.MustCompile("(?i)^(?:ALTER TABLE|DELETE FROM|TRUNCATE TABLE|TRUNCATE)\\s*`?$")
	teamRepoOwnershipRemoveDynamic = regexp.MustCompile("(?i)(?:ALTER TABLE|DELETE FROM|TRUNCATE TABLE|TRUNCATE)\\s+`?%s")
	teamRepoOwnershipRemoveVerb    = regexp.MustCompile(`(?i)\b(?:DELETE|TRUNCATE)\b`)
)

var teamRepoOwnershipWriterRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 500,
	Match:    matchTeamRepoOwnershipWrite,
}

var teamRepoOwnershipRemoverRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 500,
	Match:    matchTeamRepoOwnershipRemoval,
}

const (
	teamRepoOwnershipDerivationWhy = "the sole writer of new inferred rows (TeamRepoOwnershipDerivationService)"
	teamRepoOwnershipCompactionWhy = "folds adjacent closed rows of one shape into one; opens and closes no claim"
	teamRepoOwnershipOrgDeleteWhy  = "every org table (dynamic): a whole-organization delete, the claims and their evidence go with it"
)

// teamRepoOwnershipWriters is every production site that writes
// team_repo_ownership rows, statically or through a table list.
var teamRepoOwnershipWriters = map[string]astcensus.Row{
	astcensus.Key("internal/providersync/team_repo_ownership_derivation_clickhouse.go", "<decl>", teamRepoOwnershipWriteKind): {
		Count: 4, Why: teamRepoOwnershipDerivationWhy,
	},
	astcensus.Key("internal/providersync/team_repo_ownership_derivation_clickhouse.go", "retractTeamRepoOwnershipRows", teamRepoOwnershipWriteKind): {
		Count: 1, Why: teamRepoOwnershipDerivationWhy,
	},
	astcensus.Key("internal/providersync/team_repo_ownership_derivation_clickhouse.go", "writeEmptyIntervalTeamRepoOwnershipRows", teamRepoOwnershipWriteKind): {
		Count: 1, Why: teamRepoOwnershipDerivationWhy,
	},
	astcensus.Key("internal/providersync/team_repo_ownership_derivation_clickhouse.go", "writeTeamRepoOwnershipRows", teamRepoOwnershipWriteKind): {
		Count: 1, Why: teamRepoOwnershipDerivationWhy,
	},
	astcensus.Key("internal/providersync/github_team_catalog_effects_clickhouse.go", "<decl>", teamRepoOwnershipWriteKind): {
		Count: 1, Why: "writes provider_access rows of the GitHub catalog, never source inferred",
	},
	astcensus.Key("internal/providersync/jira_project_as_team_retire.go", "<decl>", teamRepoOwnershipWriteKind): {
		Count: 1, Why: "closes the open inferred rows of a retired Jira project-as-team id: the team is gone, " +
			"a removal of the team, not a close on a missing input row",
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "ownershipCompactionSpec.backupInsert", teamRepoOwnershipDynamicWrite): {
		Count: 1, Why: teamRepoOwnershipCompactionWhy,
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "ownershipCompactionPlan.applyRuns", teamRepoOwnershipDynamicWrite): {
		Count: 1, Why: teamRepoOwnershipCompactionWhy,
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "restoreOwnershipOrg", teamRepoOwnershipDynamicWrite): {
		Count: 1, Why: teamRepoOwnershipCompactionWhy,
	},
	astcensus.Key("internal/providersync/catalog_evidence_start.go", "writeCatalogEvidenceCarry", teamRepoOwnershipDynamicWrite): {
		Count: 1, Why: "re-states the evidence start of a catalog link (provider_access, native); never source inferred",
	},
	astcensus.Key("internal/providersync/team_id_carry.go", "teamIDCarryRun.write", teamRepoOwnershipDynamicWrite): {
		Count: 1, Why: "moves the open rows of a bare team id to its prefixed id, with their evidence keys (planRepoOwnershipEvidence)",
	},
}

// teamRepoOwnershipInputRemovers is every production site that removes rows
// of an input table of the derivation, statically or through a dynamic table name.
var teamRepoOwnershipInputRemovers = map[string]astcensus.Row{
	astcensus.Key("internal/jobs/workgraph/issueprlinks/fallback_clickhouse.go", "<decl>", teamRepoOwnershipRemoveKind): {
		Count: 1, Why: "work_graph_issue_pr: RetractOutranked removes a fallback row that a native " +
			"link of its pull request or issue outranks, or whose issue side is a pull request; the run holds the witness (teamRepoOwnershipEvidenceHeld.holds)",
	},
	astcensus.Key("internal/providersync/linear_stale_project_ownership_cleanup.go", "<decl>", teamRepoOwnershipRemoveKind): {
		Count: 1, Why: "team_project_ownership: deletes a stale Linear row only beside a sibling of the " +
			"same (org_id, project_id) and team, so the key (provider, project_id, team_id) stays",
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "deleteOwnershipTombstones", teamRepoOwnershipDynamicRemoval): {
		Count: 1, Why: "team_project_ownership (dynamic spec.table): deletes only the tombstone versions of a " +
			"folded run; the key keeps its first row",
	},
	astcensus.Key("internal/providersync/work_item_dependency_drain.go", "applyDependencyDrain", teamRepoOwnershipDynamicRemoval): {
		Count: 1, Why: "work_item_dependencies (dynamic WorkItemDependencyDrainTable): deletes only ended rows of " +
			"the two blocking types, which are never inheritable, so never evidence",
	},
	astcensus.Key("internal/apiservice/admin/orgdeletion.go", "deletionTarget.deleteSQL", teamRepoOwnershipRemoveKind): {
		Count: 1, Why: teamRepoOwnershipOrgDeleteWhy,
	},
	astcensus.Key("internal/apiservice/admin/orgdeletion.go", "handlers.orgDeletionPurgeClickHouse", teamRepoOwnershipRemoveKind): {
		Count: 1, Why: teamRepoOwnershipOrgDeleteWhy,
	},
	astcensus.Key("internal/apiservice/admin/orgdeletion.go", "orgDeletionPurgeRefreshFed", teamRepoOwnershipRemoveKind): {
		Count: 1, Why: teamRepoOwnershipOrgDeleteWhy,
	},
	astcensus.Key("internal/auth/restorefence/specs.go", "section.applySQL", teamRepoOwnershipRemoveKind): {
		Count: 2, Why: "Postgres credential tables only (dynamic): no input table of the derivation",
	},
}

func teamRepoOwnershipString(lit *ast.BasicLit) (string, bool) {
	if lit.Kind != token.STRING {
		return "", false
	}
	text, err := strconv.Unquote(lit.Value)
	return text, err == nil
}

// A quoted statement head that a + joins to the table name: the literal ends the left operand of a +.
func teamRepoOwnershipEndsLeftOperand(stack []ast.Node) bool {
	child := stack[len(stack)-1]
	for i := len(stack) - 2; i >= 0; i-- {
		sum, ok := stack[i].(*ast.BinaryExpr)
		if !ok || sum.Op != token.ADD {
			return false
		}
		if sum.X == child {
			return true
		}
		child = sum
	}
	return false
}

func teamRepoOwnershipHoldsTableLiteral(f *ast.File) bool {
	held := false
	ast.Inspect(f, func(n ast.Node) bool {
		if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING && lit.Value == `"team_repo_ownership"` {
			held = true
		}
		return !held
	})
	return held
}

func matchTeamRepoOwnershipWrite(f *ast.File, stack []ast.Node) []string {
	switch x := stack[len(stack)-1].(type) {
	case *ast.Ident:
		if teamRepoOwnershipInsertName.MatchString(x.Name) {
			return []string{teamRepoOwnershipWriteKind}
		}
	case *ast.BasicLit:
		text, ok := teamRepoOwnershipString(x)
		if !ok {
			return nil
		}
		if teamRepoOwnershipWriteStatic.MatchString(text) {
			return []string{teamRepoOwnershipWriteKind}
		}
		if text == "INSERT INTO " && strings.HasPrefix(x.Value, `"`) && teamRepoOwnershipEndsLeftOperand(stack) && teamRepoOwnershipHoldsTableLiteral(f) {
			return []string{teamRepoOwnershipDynamicWrite}
		}
	}
	return nil
}

func matchTeamRepoOwnershipRemoval(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok {
		return nil
	}
	text, ok := teamRepoOwnershipString(lit)
	if !ok {
		return nil
	}
	if teamRepoOwnershipRemoveStatic.MatchString(text) || (teamRepoOwnershipRemoveDynamic.MatchString(text) && teamRepoOwnershipChainRemoves(stack)) {
		return []string{teamRepoOwnershipRemoveKind}
	}
	if strings.HasPrefix(lit.Value, `"`) && teamRepoOwnershipRemoveHead.MatchString(text) && teamRepoOwnershipEndsLeftOperand(stack) &&
		teamRepoOwnershipChainRemoves(stack) {
		return []string{teamRepoOwnershipDynamicRemoval}
	}
	return nil
}

// An ALTER TABLE head or "%s" form removes rows only when a literal of the expression it is built in holds the
// verb: its + chain, its parentheses and the calls it is an argument of, up to the statement. A function literal
// is not read, nor the body of an if.
func teamRepoOwnershipChainRemoves(stack []ast.Node) bool {
	top := len(stack) - 1
	for top > 0 && teamRepoOwnershipBuildsOperand(stack[top-1], stack[top]) {
		top--
	}
	removes := false
	ast.Inspect(stack[top], func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		if lit, ok := n.(*ast.BasicLit); ok {
			if text, ok := teamRepoOwnershipString(lit); ok && teamRepoOwnershipRemoveVerb.MatchString(text) {
				removes = true
			}
		}
		return !removes
	})
	return removes
}

// The parent builds one statement text with child: a + of it, parentheses round it, or a call it is an argument of.
func teamRepoOwnershipBuildsOperand(parent, child ast.Node) bool {
	switch p := parent.(type) {
	case *ast.BinaryExpr:
		return p.Op == token.ADD
	case *ast.ParenExpr:
		return true
	case *ast.CallExpr:
		return p.Fun != child
	}
	return false
}

func teamRepoOwnershipWriterFiles(found map[string]int) []string {
	seen := map[string]bool{}
	for key := range found {
		rel, _, _ := strings.Cut(key, " ")
		seen[rel] = true
	}
	files := make([]string, 0, len(seen))
	for rel := range seen {
		files = append(files, rel)
	}
	sort.Strings(files)
	return files
}

// TestInferredRepoOwnershipHasOneWriter: a new writer of team_repo_ownership
// is named here, and only the derivation writes new inferred rows (the scope
// of the kind inferred_repo_ownership).
func TestInferredRepoOwnershipHasOneWriter(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, teamRepoOwnershipWriterRule, teamRepoOwnershipWriters)
	found, _, err := astcensus.Scan(root, teamRepoOwnershipWriterRule)
	if err != nil {
		t.Fatal(err)
	}
	files := teamRepoOwnershipWriterFiles(found)
	if len(files) == 0 {
		t.Fatal("the census found no writer file: the inferred check read nothing")
	}
	// A row is written with source inferred by an Append of the literal; the
	// compaction names the source in its spec (it folds existing rows).
	for _, path := range files {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(path)))
		if err != nil {
			t.Fatal(err)
		}
		source := string(raw)
		writesInferred := strings.Contains(source, `"inferred",`) && !strings.Contains(source, `source: "inferred"`)
		if writesInferred != (path == "internal/providersync/team_repo_ownership_derivation_clickhouse.go") {
			t.Errorf("%s: writes the source value \"inferred\" = %v; only the derivation writes new inferred rows", path, writesInferred)
		}
	}
}

// TestTeamRepoOwnershipInputRemoverCensus: every statement that removes rows
// of an input table of the derivation (and every dynamic remover, whatever
// table it names) is named with its witness.
func TestTeamRepoOwnershipInputRemoverCensus(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, teamRepoOwnershipRemoverRule, teamRepoOwnershipInputRemovers)
}

func writeTeamRepoOwnershipPlant(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "providersync")
	for _, tree := range []string{dir, filepath.Join(root, "cmd")} {
		if err := os.MkdirAll(tree, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, src := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func requireTeamRepoOwnershipProblems(t *testing.T, problems []string, keys []string) {
	t.Helper()
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		want := key + ": found 1, no row"
		found := false
		for _, problem := range problems {
			found = found || problem == want
		}
		if !found {
			t.Errorf("no problem %q in %q", want, problems)
		}
	}
}

// A planted writer is found with no row; a dynamic INSERT counts only in a file
// that also holds the table name as a literal.
func TestTeamRepoOwnershipWriterCensusFindsPlantedWriters(t *testing.T) {
	root := writeTeamRepoOwnershipPlant(t, map[string]string{
		"planted_static.go": `package providersync

func plantedStatic() string {
	return "INSERT INTO team_repo_ownership ("
}
`,
		"planted_dynamic.go": `package providersync

func plantedDynamic(table string) string {
	_ = "team_repo_ownership"
	return "INSERT INTO " + table
}
`,
		"planted_other_table.go": `package providersync

func plantedOtherTable(table string) string {
	return "INSERT INTO " + table
}
`,
	})
	rule := teamRepoOwnershipWriterRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	requireTeamRepoOwnershipProblems(t, problems, []string{
		astcensus.Key("internal/providersync/planted_static.go", "plantedStatic", teamRepoOwnershipWriteKind),
		astcensus.Key("internal/providersync/planted_dynamic.go", "plantedDynamic", teamRepoOwnershipDynamicWrite),
	})
}

// A planted remover is found with no row, as a literal statement and as a
// head joined to a table variable; an ALTER TABLE that deletes nothing is no remover.
func TestTeamRepoOwnershipRemoverCensusFindsPlantedRemovers(t *testing.T) {
	root := writeTeamRepoOwnershipPlant(t, map[string]string{
		"planted_remover.go": `package providersync

func plantedAlter() string {
	return "ALTER TABLE work_items DELETE WHERE org_id = ?"
}

func plantedFormat() string {
	return "DELETE FROM %s WHERE x"
}

func plantedHead(table string) string {
	return "TRUNCATE " + table
}

func plantedAdd() string {
	return "ALTER TABLE work_items ADD COLUMN x UInt8"
}

func plantedAddJoined(table string) string {
	return "ALTER TABLE " + table + " ADD COLUMN x UInt8"
}

func plantedAddFormat() string {
	return "ALTER TABLE %s ADD COLUMN x UInt8"
}

func plantedAlterJoined(table string) string {
	return "ALTER TABLE " + table + " DELETE WHERE x"
}

func plantedMidChain(prefix, table string) string {
	return prefix + "DELETE FROM " + table
}

func plantedLower() string {
	return "delete from work_items where x"
}
`,
	})
	rule := teamRepoOwnershipRemoverRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	requireTeamRepoOwnershipProblems(t, problems, []string{
		astcensus.Key("internal/providersync/planted_remover.go", "plantedAlter", teamRepoOwnershipRemoveKind),
		astcensus.Key("internal/providersync/planted_remover.go", "plantedFormat", teamRepoOwnershipRemoveKind),
		astcensus.Key("internal/providersync/planted_remover.go", "plantedHead", teamRepoOwnershipDynamicRemoval),
		astcensus.Key("internal/providersync/planted_remover.go", "plantedAlterJoined", teamRepoOwnershipDynamicRemoval),
		astcensus.Key("internal/providersync/planted_remover.go", "plantedMidChain", teamRepoOwnershipDynamicRemoval),
		astcensus.Key("internal/providersync/planted_remover.go", "plantedLower", teamRepoOwnershipRemoveKind),
	})
}

// A remover whose verb sits in another literal of the same call, a parenthesized + chain or a format argument
// is found, upper or lower case; an ALTER TABLE that adds a column is no remover, even when a DELETE word sits
// in the body of its if (with the ALTER in the if init or in the condition) or in a function literal argument
// of its call (the read stops at the statement and skips function literals).
func TestTeamRepoOwnershipRemoverCensusReadsTheEnclosingCall(t *testing.T) {
	root := writeTeamRepoOwnershipPlant(t, map[string]string{
		"planted_remover_call.go": `package providersync

import "fmt"

func plantedFormatJoined(table string) string {
	return fmt.Sprintf("ALTER TABLE %s "+"DELETE WHERE x", table)
}

func plantedHeadArgument(table string) string {
	return fmt.Sprintf("%s DELETE WHERE x", "ALTER TABLE "+table)
}

func plantedParenHead(table string) string {
	return ("ALTER TABLE " + table) + " DELETE WHERE x"
}

func plantedFormatArgument(table string) string {
	return fmt.Sprintf("ALTER TABLE %s %s", table, "DELETE WHERE x")
}

func plantedLowerFormat(table string) string {
	return fmt.Sprintf("alter table %s %s", table, "delete where x")
}

func plantedAddThenDeleteWord(exec func(string) error, table string) error {
	if err := exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN x UInt8", table)); err != nil {
		return fmt.Errorf("delete: %v", err)
	}
	if err := exec("ALTER TABLE " + table + " ADD COLUMN y UInt8"); err != nil {
		return fmt.Errorf("delete: %v", err)
	}
	return nil
}

func plantedAddInConditionThenDeleteWord(exec func(string) error, table string) error {
	if exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN x UInt8", table)) != nil {
		return fmt.Errorf("delete")
	}
	if exec("ALTER TABLE "+table+" ADD COLUMN y UInt8") != nil {
		return fmt.Errorf("delete")
	}
	return nil
}

func plantedAddWithDeleteInFuncLit(run func(string, func() error) error, table string) error {
	return run(fmt.Sprintf("ALTER TABLE %s ADD COLUMN x UInt8", table), func() error { return fmt.Errorf("delete") })
}
`,
	})
	rule := teamRepoOwnershipRemoverRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	requireTeamRepoOwnershipProblems(t, problems, []string{
		astcensus.Key("internal/providersync/planted_remover_call.go", "plantedFormatJoined", teamRepoOwnershipRemoveKind),
		astcensus.Key("internal/providersync/planted_remover_call.go", "plantedHeadArgument", teamRepoOwnershipDynamicRemoval),
		astcensus.Key("internal/providersync/planted_remover_call.go", "plantedParenHead", teamRepoOwnershipDynamicRemoval),
		astcensus.Key("internal/providersync/planted_remover_call.go", "plantedFormatArgument", teamRepoOwnershipRemoveKind),
		astcensus.Key("internal/providersync/planted_remover_call.go", "plantedLowerFormat", teamRepoOwnershipRemoveKind),
	})
}

// The census regexes find the forms they are for.
func TestTeamRepoOwnershipCensusFormsAreFound(t *testing.T) {
	for _, form := range []string{
		"ALTER TABLE work_items DELETE WHERE org_id = ?",
		"ALTER TABLE `teams` DELETE WHERE id = ?",
		"TRUNCATE TABLE work_graph_issue_pr",
		"DELETE FROM team_project_ownership WHERE org_id = ?",
		"ALTER TABLE work_graph_issue_pr DELETE\nWHERE org_id = ?",
	} {
		if !teamRepoOwnershipRemoveStatic.MatchString(form) {
			t.Errorf("static remover form not found: %s", form)
		}
	}
	for _, form := range []string{"ALTER TABLE ", "DELETE FROM `", "TRUNCATE TABLE", "truncate "} {
		if !teamRepoOwnershipRemoveHead.MatchString(form) {
			t.Errorf("remover head form not found: %s", form)
		}
	}
	for _, form := range []string{"DELETE FROM %s WHERE %s", "ALTER TABLE `%s` DELETE WHERE %s"} {
		if !teamRepoOwnershipRemoveDynamic.MatchString(form) {
			t.Errorf("dynamic remover form not found: %s", form)
		}
	}
	if teamRepoOwnershipRemoveStatic.MatchString("ALTER TABLE work_items ADD COLUMN IF NOT EXISTS x UInt8") {
		t.Error("an ADD COLUMN is taken as a remover")
	}
	if !teamRepoOwnershipWriteStatic.MatchString("INSERT INTO team_repo_ownership (org_id)") ||
		teamRepoOwnershipWriteStatic.MatchString("INSERT INTO team_repo_ownership_evidence\n(org_id)") {
		t.Error("the writer form is not exact")
	}
}
