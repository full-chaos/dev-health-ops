package report

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// The census of the Go files that name the stored TestOps test table.
//
// testops_test_metrics_daily.pass_rate divides by every case of the day, skipped ones too, and holds 0 on a day where
// every case was skipped. No Go source of this repository reads it: a pass rate is read from the counts, passed over
// passed plus failed (report chart rule, benchmarking definition, query-api TEST_PASS_RATE).
//
// The census is every non-test Go file of the repository whose text contains the table name, found by a plain string
// search. It does not parse SQL or fold constants. Each such file is pinned below with its sha256 and a note. A file
// that is not pinned, a pinned file whose digest changed, or a pinned file that no longer names the table fails the
// test: review the reader rule for the file (a pass rate is read from the counts), then re-pin. A guard that is
// best effort: a table name built at run time is not seen. Re-pin churn on every edit of a pinned file is accepted.
const censusTable = "testops_test_metrics_daily"

type censusPin struct {
	digest string
	note   string
}

var pinnedTableFiles = map[string]censusPin{
	"internal/cigates/metricsproof/proof.go": {"c1df0a93c5da39a38a3e93f6dc17cd297646b6369c2d0b93158241073613ae07",
		"not a reader: names the table in the proof table map"},
	"internal/jobs/metrics/daily/benchmarking/clickhouse.go": {"875823de94b1bdd9f3d2a2be20151175cd844b1b59252384893938bb8e6ba608",
		"reader rule applied: pass_rate is pooled, passed_count over executedCases (passed_count + failed_count), no stored rate read; flake_rate and retry_dependency_rate are pooled over distinct_cases, a repo-day with a NULL rate or NULL counts in neither sum; failure_recurrence_score is pooled, recurrent_failed_names over distinct_failed_names, a repo-day without both counts in neither sum; line_coverage_pct is pooled over lines_total and branch_coverage_pct over branches_total, a repo-day with a NULL count in neither sum, and defect_intro_rate over new_items_count (not the test table); LiveInputKeys counts live (repo_id, day) keys and reads no value column"},
	"internal/jobs/metrics/daily/stale_team_keys_run.go": {"2f4553a8ab9ce87429360d421abad13fa214292202a5734fefda5ac19ccf62d2",
		"not a reader: the run-level retraction lists the table (a writer of marker rows)"},
	"internal/jobs/metrics/daily/testops_native_clickhouse.go": {"aec07e4717a5aa73e40b9222076b518ab4eaa50e6d0f59ce2a5d21d156fd9049",
		"writer: the daily writer of the stored rows"},
	"internal/jobs/metrics/daily/testops_native_executor.go": {"b6c7b19057dbeed7c31a17263ba162a8dbfb067d3d936d7185d45935d928bc5e",
		"not a reader: the test, coverage and pipeline writers retire a day (a marker row); the file names the test table only in comments and an error text"},
	"internal/jobs/metrics/testops/rules_sql.go": {"6877297e3f2af05dd7a2586a997afd5f981a1ef4857809128bf8e684dc6dbab4",
		"reader rule applied: TestPassRateWindowSQL, over passed_count and failed_count; TestFailureRecurrenceWindowSQL over the two recurrence counts; the retired-day HAVING is added to StabilityLiveRowsSQL only"},
	"internal/jobs/report/dedup.go": {"8a070f4f4858c82f08f4fcc44da26d22c2a5f7ed16114793512c0c8d9cf0c553",
		"reader rule applied: the pass_rate chart rule reads the counts; the failure_recurrence_score rule reads its two counts (re-pin: only the team-set source of a work item chart was added, no pass-rate read changed)"},
	"internal/jobs/report/pooled.go": {"3d245a5cc7c4545dd13fdf9d773a25acba8e61e0982b5b2cb8b76a3a1af6d9b5",
		"not a reader of pass_rate: suite duration percentiles (CHAOS-13902 re-pin: the cicd raw arm gives a re-run no queue sample, no testops read changed; CHAOS-14107 re-pin: the coverage table joins repositoryOwnedTables, no pass-rate read changed; CHAOS-13886 re-pin: the work item percentile rows and the orgOnly field, no testops read changed; CHAOS-14840 re-pin: the teamArray field replaces orgOnly, no testops read changed; CHAOS-14842 re-pin: the issue type lead median row, no testops read changed; CHAOS-14841 re-pin: the WIP age rows and the windowEnds field, no testops read changed)"},
	"internal/jobs/report/tablereads.go": {"90914bad43fc7f67f51fe068101b4808e68a525bd171c42e2c3f11c3c8db128f",
		"not a reader: the newest-row key of the table"},
	"internal/queryapi/aianalytics/ai_opportunities.go": {"8f760c65858361737a1555c65216335a60bb7fe611f581ad9ae1e2fd70f7a1bd",
		"reader rule applied: newest-row subquery then the live-row filter, the outer query names flake and case counts (CHAOS-14294 and CHAOS-14285 re-pins: repetitiveStatement and titleToilStatement changed, no testops read; CHAOS-14286 re-pin: the newest-row ORDER BY gains a content-hash tiebreak after computed_at, same columns, same rule; CHAOS-14355 re-pin: loadImpactRowsForOpportunities picks one ai_impact_metrics_daily version, no testops read changed; CHAOS-14844 re-pin: flakyStatement also sums the report completeness counts of the same days, no pass-rate read)"},
	"internal/queryapi/analytics/testopsownership.go": {"5cde81358f88a0856c0b8fe628a1e52f1c49ffd745190bf2b2d7aa5eeafc015b",
		"not a reader: table name switch"},
	"internal/queryapi/analytics/timeseries.go": {"6cc24a03a93e2431d0cad314b70a2e10813347b842152682461291bfc5b583cc",
		"not a reader: natural key map; the newest-row source leaves out a retired day (live-row filter) (CHAOS-14845 re-pin: the TEST_* series also sum the report completeness counts of the same rows, no pass-rate read)"},
	"internal/queryapi/analytics/validate.go": {"a0c4719e7e88ce1cc4e83357b8bcb07723fa934d443399502dc5eb3aae846e3f",
		"not a reader: routes a measure to the table, the column rule lives elsewhere"},
	"internal/queryapi/testopspooled/testopspooled.go": {"4138eb0cecce5309f34e344ed071767ac5b6d4e912c6225259457325558dc813",
		"not a reader of pass_rate: the pooled sources read stored duration samples or raw rows; the live gate leaves a retired day out of both arms (CHAOS-14595 re-pin: the suite raw arm's legacy set leaves a retired day out; no pass-rate read changed) (CHAOS-14616 re-pin: the live gate keeps a day with any live row at the newest stamp; no pass-rate read changed) (CHAOS-14832 re-pin: the suite raw arm takes the listed legacy ids per key, not as a run-wide array; no pass-rate read changed)"},
	"internal/queryapi/testopswindow/testopswindow.go": {"aacdf47f6643676d86e5e0261e2fca40da5e61e3b9c440661c9c5cd856d727c6",
		"reader rule applied: newest-row subquery then the live-row filter, the outer query names the case counts and the report completeness counts (re-pin: only the repository filter of repoIds changed, no reader rule)"},
	"internal/teamkeytables/teamkeytables.go": {"fe6331c141c247564ec758ea67efd60da5a8fc5057486132e4f384dbe29c81ee",
		"not a reader: the registry of the tables, their marker column and carried values"},
}

var passRateWord = regexp.MustCompile(`\bpass_rate\b`)

func repositoryRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test directory")
		}
		dir = parent
	}
}

// tableFiles returns the digest of every non-test Go file under root whose text names the table, and the number of
// Go files read.
func tableFiles(root string) (named map[string]string, read int, err error) {
	named = map[string]string{}
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if path != root && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "node_modules" || entry.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		read++
		if !strings.Contains(string(content), censusTable) {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(content)
		named[filepath.ToSlash(relative)] = hex.EncodeToString(sum[:])
		return nil
	})
	return named, read, err
}

// censusFailures compares the files that name the table with the pinned list, in both directions.
func censusFailures(named map[string]string, pinned map[string]censusPin) []string {
	keys := map[string]bool{}
	for key := range named {
		keys[key] = true
	}
	for key := range pinned {
		keys[key] = true
	}
	sorted := make([]string, 0, len(keys))
	for key := range keys {
		sorted = append(sorted, key)
	}
	sort.Strings(sorted)
	var failures []string
	for _, key := range sorted {
		digest, found := named[key]
		pin, listed := pinned[key]
		switch {
		case found && !listed:
			failures = append(failures, "review the reader rule for "+key+", then re-pin: it names "+censusTable+" and is not pinned")
		case found && digest != pin.digest:
			failures = append(failures, "review the reader rule for "+key+", then re-pin: its digest is "+digest+", pinned "+pin.digest+" ("+pin.note+")")
		case !found:
			failures = append(failures, "review the reader rule for "+key+", then re-pin: it no longer names "+censusTable+" (or is gone); remove its pin")
		}
	}
	return failures
}

func TestNoGoSourceReadsTheStoredTestPassRateCensus(t *testing.T) {
	named, read, err := tableFiles(repositoryRoot(t))
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	// A census that read nothing measured nothing.
	if read < 1000 {
		t.Fatalf("the census read %d Go file(s), want >= 1000: it did not measure", read)
	}
	for _, failure := range censusFailures(named, pinnedTableFiles) {
		t.Error(failure + ". A pass rate is read from passed_count and failed_count, never from the stored pass_rate")
	}
}

func TestTheTableCensusFailsOnANewOrEditedFile(t *testing.T) {
	root := t.TempDir()
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pinnedOf := func(named map[string]string) map[string]censusPin {
		pinned := map[string]censusPin{}
		for name, digest := range named {
			pinned[name] = censusPin{digest: digest, note: "test"}
		}
		return pinned
	}
	write("reader.go", "package p\nconst q = \"SELECT passed_count FROM "+censusTable+"\"\n")
	write("other.go", "package p\nconst q = \"SELECT 1\"\n")
	write("ignored_test.go", "package p\nconst q = \""+censusTable+"\"\n")
	named, read, err := tableFiles(root)
	if err != nil || read != 2 || len(named) != 1 {
		t.Fatalf("the census of the temporary tree: read %d, named %v, err %v; want 2 files read and reader.go only", read, named, err)
	}
	pinned := pinnedOf(named)
	if failures := censusFailures(named, pinned); len(failures) != 0 {
		t.Fatalf("the pinned set must pass, got %v", failures)
	}

	write("added.go", "package p\nconst q = \"SELECT pass_rate FROM "+censusTable+"\"\n")
	grown, _, err := tableFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	if failures := censusFailures(grown, pinned); len(failures) != 1 || !strings.Contains(failures[0], "review the reader rule for added.go, then re-pin") {
		t.Fatalf("a new file naming the table must fail, got %v", failures)
	}
	if err := os.Remove(filepath.Join(root, "added.go")); err != nil {
		t.Fatal(err)
	}

	write("reader.go", "package p\nconst q = \"SELECT pass_rate FROM "+censusTable+"\"\n")
	edited, _, err := tableFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	if failures := censusFailures(edited, pinned); len(failures) != 1 || !strings.Contains(failures[0], "review the reader rule for reader.go, then re-pin") {
		t.Fatalf("an edited pinned file must fail, got %v", failures)
	}

	write("reader.go", "package p\nconst q = \"SELECT 1\"\n")
	shrunk, _, err := tableFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	if failures := censusFailures(shrunk, pinned); len(failures) != 1 {
		t.Fatalf("a pinned file that no longer names the table must fail, got %v", failures)
	}
}

// The report registry names pass_rate on testops_test_metrics_daily. A registry metric is charted from the column of
// its own name unless it has a chart rule, so the registry entry must go through the rule.
func TestTheRegistryPassRateChartsThroughTheCountRuleCensus(t *testing.T) {
	found := 0
	for name, definition := range supportedMetrics {
		if definition.SourceTable != "testops_test_metrics_daily" || !passRateWord.MatchString(name) {
			continue
		}
		found++
		if withChartRule(definition).rule == "" {
			t.Errorf("registry metric %s on testops_test_metrics_daily has no chart rule: its chart reads the stored pass_rate", name)
		}
	}
	if found == 0 {
		t.Fatal("no registry metric names pass_rate on testops_test_metrics_daily: the census did not measure")
	}
}
