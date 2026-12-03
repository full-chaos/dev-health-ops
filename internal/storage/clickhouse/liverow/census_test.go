package liverow

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The census has two halves.
//
// READS. Every top-level declaration (a function, or a variable or constant
// that holds a statement) whose code reads a table with a live-row rule
// (FROM or JOIN of the table) must apply the rule, or have a reason in
// unruledReads. The unit is the declaration, not the file: a second reader
// added to a file that already applies the rule in another function is still
// caught. A declaration applies the rule when it refers to this package, or
// to a declaration of its own package that does (a helper such as
// liveRowHaving, or a statement variable built with the predicate): one step
// only.
//
// NAMES. A file that names such a table in its code with no FROM or JOIN of it
// (a metric spec, a grant list, a writer) reads it through code the first
// half cannot see, so the file needs a reason in namesOnly.

// unruledReads are the declarations that read a table with a live-row rule and
// do not apply it, and the directories whose every file is a writer. A key is
// "dir/" (every file under it), "file" (every declaration of it) or
// "file:Declaration". A stale key fails the census.
var unruledReads = map[string]string{
	"internal/jobs/metrics/daily/":                                     "daily family writers and their own reads: the live-key reads of the rule, and the latest-generation read of the cognitive load family, which the writer keeps safe by the compute time of the row of zeros",
	"internal/api/syncadmin/backfill_detail.go:compoundingRiskQuery":   "reads scope 'repo' rows only; a team retraction row has scope 'team'",
	"internal/queryapi/compoundingrisk/read.go:repoTrend":              "reads scope 'repo' rows only; a team retraction row has scope 'team'",
	"internal/queryapi/home/queries_signals.go:compoundingRiskSQLBase": "statement text with a placeholder for the rule; its one user, fetchRiskSignals, passes the rule to it",
	"internal/queryapi/analytics/timeseries.go:workItemCompletionNewestRows": "builds the source text; its two callers decide: " +
		"workItemCompletionDedupSource passes the rule, workItemCompletionEveryNewestRow is the text the frozen catalog golden pins " +
		"(catalog.go lists ACTIVE teams only; the row count orders them)",
	"internal/queryapi/cognitiveload/cognitiveload.go:fetchTeamMetrics": "SQL pinned by the frozen golden; the rule is applied in Go after the read " +
		"(fetchRetractedTeamDays reads the days that hold a team of retraction rows only, applyRetractedTeamDays replaces them)",
	"internal/queryapi/cognitiveload/cognitiveload.go:repoNewestVersions": "the newest generation of the repository, one version per key; its one reader, repoScopedTeamMetricsQuery, " +
		"applies the rule in the same statement (HAVING max(rule) = 1 leaves out a day whose picked versions hold no measurement)",
	"internal/queryapi/filteroptions/filteroptions.go": "distinct statuses and issue types: a retraction row holds the status or type of the row it retracts, never a new value",
	"internal/queryapi/cognitiveload/cognitiveload.go:fetchUserMetrics": "SQL pinned by the frozen golden; a retraction row adds 0 to its sums, and the rule is applied in Go after the read " +
		"(fetchRetractedUserDays reads the days whose every key is a retraction row, and they are dropped)",
	"internal/queryapi/cognitiveload/cognitiveload.go:fetchTeamCognitiveLoad": "SQL pinned by the frozen golden; the rule is applied in Go after the read " +
		"(fetchRetractedLoadDays reads the days whose newest row is a retraction row, and they are dropped)",
	"internal/jobs/metrics/remaining/recommendations_loader.go:loadCompoundingRiskPersisted": "the newest row of ONE team over the window, whole: a retraction row is that row, " +
		"and it reads as the read answers for no row at all (no score, severity unknown)",
	"internal/jobs/metrics/remaining/capacity_native_clickhouse.go:capacityNewestRows": "the newest-version subquery of the capacity reads; the throughput and scope reads apply the rule after it, and the backlog sums the WIP on the newest day of the scope: a retraction row adds 0 and must stay in the newest-day pick",
	"internal/queryapi/capacityforecast/clickhouse.go:capacityOrgNewest": "the newest-version subquery of the served capacity reads (org form, CHAOS-14406): loadThroughput applies the rule after it; " +
		"loadBacklog sums the WIP on the newest day of each key, where a retraction row must stay the newest row of its key (so a retracted key gives 0, not its older backlog)",
}

// heldBy names, for an unruledReads entry whose reason is "the rule reaches
// this statement through another declaration", that declaration (of the same
// package). The census holds that it applies the rule, so the reason cannot
// go stale.
var heldBy = map[string]string{
	"internal/queryapi/home/queries_signals.go:compoundingRiskSQLBase":        "fetchRiskSignals",
	"internal/queryapi/analytics/timeseries.go:workItemCompletionNewestRows":  "workItemCompletionDedupSource",
	"internal/queryapi/cognitiveload/cognitiveload.go:fetchTeamMetrics":       "retractedTeamDaysQuery",
	"internal/queryapi/cognitiveload/cognitiveload.go:fetchTeamCognitiveLoad": "retractedLoadDaysQuery",
	"internal/queryapi/cognitiveload/cognitiveload.go:fetchUserMetrics":       "retractedUserDaysQuery",
	"internal/queryapi/cognitiveload/cognitiveload.go:repoNewestVersions":     "repoScopedTeamMetricsQuery",
}

// namesOnly are the files that name a table with a live-row rule in code and
// hold no FROM or JOIN of it. A key is "dir/" or "file". reader, when set, is
// the declaration of the same package that builds the read from the table
// name: the census holds that it applies the rule.
var namesOnly = map[string]struct{ reader, why string }{
	"internal/providersync/":                  {"", "sync writers and destinations"},
	"internal/jobs/metrics/daily/":            {"", "daily family writers"},
	"internal/cigates/metricsproof/proof.go":  {"", "executed-proof readback of the rows one CI run wrote: table names of its family maps, no product read"},
	"internal/jobs/metrics/workitemengine/":   {"", "compute and insert of the work item engine rows (writer)"},
	"internal/teamkeytables/teamkeytables.go": {"", "the registry of the tables and their measures"},
	"internal/queryapi/rowview/rowview.go":    {"", "the reader side of the view column: table names of its registry, no query"},
	"internal/queryapi/sankey/queries.go": {"", "reads work_item_metrics_daily and work_item_state_durations_daily FROM a run-time source (the org view FINAL, " +
		"the served team view of one team, CHAOS-14379, or of a team set, CHAOS-10665): fetchStateStatusCounts applies the rule after it; fetchExpenseCounts makes three sums " +
		"over the whole scope, one row, no list: a retraction row adds 0"},
	"internal/queryapi/aggflame/clickhouse.go": {"", "fetchCycleBreakdown reads work_item_state_durations_daily FROM a run-time source (the table, or the served " +
		"team view of one team, CHAOS-14379) and applies the rule in its HAVING"},
	"internal/queryapi/home/queries_metrics.go": {"", "reads FROM a run-time source (metricFromClause: the table, or the served team view of one team, CHAOS-14379; " +
		"fetchBlockedHours the same): both apply the rule in the HAVING of liveRowHaving"},
	"internal/storage/clickhouse/liverow/liverow.go":            {"", "the reader side of the rule"},
	"internal/testsupport/":                                     {"", "test seeds"},
	"internal/jobruntime/telemetry.go":                          {"", "table names in telemetry labels"},
	"internal/storage/clickhouse/authorization.go":              {"", "SELECT grants of the reader role, no query"},
	"internal/goapiproof/":                                      {"", "names of proof routes, no query"},
	"internal/workitemcontract/manifest.go":                     {"", "table names of the work item contract manifest, no query"},
	"internal/workersctl/main.go":                               {"", "command help text, no query"},
	"internal/queryapi/graph/generated.go":                      {"", "generated schema text, no query"},
	"internal/queryapi/sankey/builders.go":                      {"", "schema probes (which tables and columns exist), no row read"},
	"internal/queryapi/analytics/catalog.go":                    {"", "the alias of the source it selects; the reads are the two source variables of timeseries.go"},
	"internal/jobs/metrics/remaining/recommendations_rules.go":  {"", "table names in rule evidence, no query"},
	"internal/jobs/metrics/remaining/recommendations_native.go": {"", "table names in readiness messages, no query"},
	// Readers that take the table name from a registry of their package.
	"internal/queryapi/home/metricspec.go":                   {"metricFromClause", "metric specs"},
	"internal/queryapi/explain/metricconfig.go":              {"metricFromClause", "metric configs"},
	"internal/queryapi/explain/metrics.go":                   {"metricFromClause", "the dedup keys of the explain metrics"},
	"internal/queryapi/quadrant/quadrant.go":                 {"quadrantMetricQuery", "metric specs"},
	"internal/queryapi/datahealth/coverage.go":               {"MetricLineage", "the lineage registry"},
	"internal/orgactivity/chread/chread.go":                  {"Statement", "the four activity tables"},
	"internal/jobs/report/tablereads.go":                     {"dedupFromSource", "the key and version of each table the charts read"},
	"internal/jobs/report/query.go":                          {"dedupFromSource", "the map from a registry table name to its schema table; every chart source comes from dedupFromSource (sourceFrom)"},
	"internal/jobs/metrics/daily/benchmarking/clickhouse.go": {"FetchMetricSeriesByScope", "metric definitions"},
	"internal/queryapi/people/metricconfig.go":               {"liveWhere", "the person metric configs: every read of their tables takes its clause from liveWhere"},
	"internal/queryapi/analytics/filtertranslation.go":       {"", "an error message that names the tables, no query"},
	"internal/queryapi/testopspooled/testopspooled.go":       {"LiveRepoDays", "the pooled TestOps sources: the live gate over both arms"},
	"internal/queryapi/pooledmttr/pooledmttr.go":             {"", "the pooled MTTR sources: each takes the live gate over both arms from testopspooled.LiveRepoDays"},
	"internal/jobs/report/pooled.go":                         {"", "the pooled chart map and cicdRunsSource: every pooled source takes the live gate over both arms from testopspooled.LiveRepoDays"},
	"internal/jobs/report/delivery_pooled.go":                {"", "the pooled delivery sources: each takes the live gate over both arms from testopspooled.LiveRepoDays"},
	"internal/jobs/report/workitem_pooled.go":                {"", "the registry table name of the pooled work item percentiles; the pool reads work_item_cycle_times, work_items and work_item_team_attributions, no row of the named table"},
	"internal/jobs/report/dedup.go":                          {"dedupFromSource", "the chart rules of a metric's table; the read is dedupFromSource"},
	"internal/jobs/metrics/prrework/sql.go":                  {"", "the table name constant and the sum text; each reader of the counts applies the rule in its own statement"},
	"internal/queryapi/analytics/validate.go":                {"dedupFromMeasureSource", "the source table of each measure; every read of it takes its FROM from dedupFromMeasureSource"},
	"internal/queryapi/analytics/testopsownership.go":        {"dedupFromMeasureSource", "the TestOps measure tables of the ownership join; the read of the table is dedupFromMeasureSource"},
}

type declaration struct {
	name string
	code string // source with line comments removed
}

// declarationsOf returns the top-level declarations of one Go file.
func declarationsOf(t *testing.T, path string, raw []byte) []declaration {
	t.Helper()
	files := token.NewFileSet()
	parsed, err := parser.ParseFile(files, path, raw, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	text := func(node ast.Node) string {
		var code strings.Builder
		for _, line := range strings.Split(string(raw[files.Position(node.Pos()).Offset:files.Position(node.End()).Offset]), "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "//") {
				code.WriteString(line)
				code.WriteByte('\n')
			}
		}
		return code.String()
	}
	var out []declaration
	for _, decl := range parsed.Decls {
		switch typed := decl.(type) {
		case *ast.FuncDecl:
			out = append(out, declaration{name: typed.Name.Name, code: text(typed)})
		case *ast.GenDecl:
			for _, spec := range typed.Specs {
				if value, ok := spec.(*ast.ValueSpec); ok {
					for _, name := range value.Names {
						out = append(out, declaration{name: name.Name, code: text(value)})
					}
				}
			}
		}
	}
	return out
}

// allowedBy reports whether one of the exact keys, or a directory key that
// holds file, is in allow, and marks the key as used.
func allowedBy(allow map[string]string, used map[string]bool, file string, keys ...string) bool {
	for _, key := range keys {
		if _, ok := allow[key]; ok {
			used[key] = true
			return true
		}
	}
	for key := range allow {
		if strings.HasSuffix(key, "/") && strings.HasPrefix(file, key) {
			used[key] = true
			return true
		}
	}
	return false
}

// TestEveryReadOfARegisteredTableAppliesTheRule is the census described at the
// top of this file.
func TestEveryReadOfARegisteredTableAppliesTheRule(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	tables := strings.Join(Tables(), "|")
	named := regexp.MustCompile(`\b(` + tables + `)\b`)
	read := regexp.MustCompile(`(?i)\b(FROM|JOIN)\s+(` + tables + `)\b`)

	byDir := map[string][]string{}
	for _, top := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
				byDir[filepath.Dir(path)] = append(byDir[filepath.Dir(path)], path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", top, err)
		}
	}

	usedReads, usedNames := map[string]bool{}, map[string]bool{}
	walked, readers, ruled := 0, 0, 0
	for _, paths := range byDir {
		type unit struct {
			file string
			declaration
		}
		var units []unit
		for _, path := range paths {
			walked++
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			// A plain substring test first: the pattern over every file of the
			// module is slow under the race detector.
			source := string(raw)
			mentions := strings.Contains(source, "liverow.")
			for _, table := range Tables() {
				mentions = mentions || strings.Contains(source, table)
			}
			if !mentions {
				continue
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				t.Fatal(err)
			}
			for _, decl := range declarationsOf(t, path, raw) {
				units = append(units, unit{file: filepath.ToSlash(rel), declaration: decl})
			}
		}
		// A declaration carries the rule when it refers to this package, or to
		// a declaration of its package that does: one step, not a closure, so
		// a reader does not pass because it calls some function that calls
		// some function that applies the rule to another statement.
		direct := map[string]bool{}
		for _, u := range units {
			if strings.Contains(u.code, "liverow.") {
				direct[u.name] = true
			}
		}
		carries := map[string]bool{}
		var helpers []string
		for helper := range direct {
			helpers = append(helpers, regexp.QuoteMeta(helper))
		}
		var refersToHelper *regexp.Regexp
		if len(helpers) > 0 {
			refersToHelper = regexp.MustCompile(`\b(` + strings.Join(helpers, "|") + `)\b`)
		}
		for _, u := range units {
			carries[u.name] = direct[u.name] || refersToHelper != nil && refersToHelper.MatchString(u.code)
		}
		filesWithRead := map[string]bool{}
		filesWithName := map[string][]string{}
		for _, u := range units {
			if names := named.FindAllString(u.code, -1); len(names) > 0 {
				filesWithName[u.file] = append(filesWithName[u.file], names...)
			}
			sites := read.FindAllStringSubmatch(u.code, -1)
			if len(sites) == 0 {
				continue
			}
			filesWithRead[u.file] = true
			readers++
			if carries[u.name] {
				ruled++
				continue
			}
			if allowedBy(unruledReads, usedReads, u.file, u.file+":"+u.name, u.file) {
				if holder, ok := heldBy[u.file+":"+u.name]; ok && !carries[holder] {
					t.Errorf("READ %s:%s: the declaration %s, through which the rule reaches it, does not apply the rule", u.file, u.name, holder)
				}
				continue
			}
			var tablesRead []string
			for _, site := range sites {
				tablesRead = append(tablesRead, site[2])
			}
			sort.Strings(tablesRead)
			t.Errorf("READ %s:%s reads %v and does not apply the live-row rule (package liverow): apply it, or give the reason in unruledReads",
				u.file, u.name, unique(tablesRead))
		}
		for file, names := range filesWithName {
			if filesWithRead[file] {
				continue
			}
			key, ok := namesOnlyKey(file)
			if !ok {
				sort.Strings(names)
				t.Errorf("NAME %s names %v with no FROM or JOIN of it: say in namesOnly where the read is", file, unique(names))
				continue
			}
			usedNames[key] = true
			if reader := namesOnly[key].reader; reader != "" && !carries[reader] {
				t.Errorf("NAME %s: its reader %s does not apply the live-row rule", file, reader)
			}
		}
	}
	if walked < 1000 || readers < 30 || ruled < 10 {
		t.Fatalf("walked %d Go files, %d reader declarations, %d with the rule: the scan read too little", walked, readers, ruled)
	}
	for key := range unruledReads {
		if !usedReads[key] {
			t.Errorf("stale unruledReads entry %s", key)
		}
	}
	for key := range heldBy {
		if _, ok := unruledReads[key]; !ok {
			t.Errorf("heldBy entry %s has no unruledReads entry", key)
		}
	}
	for key := range namesOnly {
		if !usedNames[key] {
			t.Errorf("stale namesOnly entry %s", key)
		}
	}
}

// namesOnlyKey returns the namesOnly key that holds file: the file itself, or
// a directory above it.
func namesOnlyKey(file string) (string, bool) {
	if _, ok := namesOnly[file]; ok {
		return file, true
	}
	for key := range namesOnly {
		if strings.HasSuffix(key, "/") && strings.HasPrefix(file, key) {
			return key, true
		}
	}
	return "", false
}

func unique(names []string) []string {
	var out []string
	for i, name := range names {
		if i == 0 || names[i-1] != name {
			out = append(out, name)
		}
	}
	return out
}
