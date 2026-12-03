package investmentexplain

import (
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// TestChunkStringsMatchesPythonChunkBoundaries proves chunkStrings splits
// at exactly lookupChunkSize (250), matching work_unit_investments.py's
// _chunks(values, size=_LOOKUP_CHUNK_SIZE) -- the off-by-one this guards
// is real: a chunk boundary at 251 instead of 250 (or vice versa) would
// silently under- or over-batch the FIRST IN-list query issued once real
// data exceeds 250 ids, invisible on any smaller fixture.
func TestChunkStringsMatchesPythonChunkBoundaries(t *testing.T) {
	cases := []struct {
		name       string
		count      int
		wantChunks []int // expected length of each chunk, in order
	}{
		{"empty", 0, nil},
		{"under_one_chunk", 1, []int{1}},
		{"exactly_one_chunk", 250, []int{250}},
		{"one_over", 251, []int{250, 1}},
		{"exactly_two_chunks", 500, []int{250, 250}},
		{"two_chunks_plus_one", 501, []int{250, 250, 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]string, tc.count)
			for i := range values {
				values[i] = strconv.Itoa(i)
			}
			chunks := chunkStrings(values, lookupChunkSize)
			if len(chunks) != len(tc.wantChunks) {
				t.Fatalf("chunk count: want %d, got %d", len(tc.wantChunks), len(chunks))
			}
			total := 0
			for i, chunk := range chunks {
				if len(chunk) != tc.wantChunks[i] {
					t.Fatalf("chunk %d length: want %d, got %d", i, tc.wantChunks[i], len(chunk))
				}
				total += len(chunk)
			}
			if total != tc.count {
				t.Fatalf("total values across chunks: want %d, got %d", tc.count, total)
			}
		})
	}
}

// TestUniqueNonEmptyDropsBlanksAndDuplicates proves uniqueNonEmpty matches
// work_unit_investments.py's _unique_non_empty: `list(dict.fromkeys(v for
// v in values if v))` -- empty strings dropped, order-preserving dedup.
func TestUniqueNonEmptyDropsBlanksAndDuplicates(t *testing.T) {
	got := uniqueNonEmpty([]string{"b", "", "a", "b", "", "c", "a"})
	want := []string{"b", "a", "c"}
	if len(got) != len(want) {
		t.Fatalf("want %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("want %v, got %v", want, got)
		}
	}
}

// TestFetchWorkUnitInvestmentsQueryShape checks the compiled query text's
// structural fragments (source, filter clauses, ORDER BY, LIMIT) without a
// live ClickHouse -- consistent with the bigboy testcontainer pause. The
// query text itself is captured via a fake conn.
func TestFetchWorkUnitInvestmentsQueryShape(t *testing.T) {
	capture := &capturingClient{}
	reader, err := NewReader(capture)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	if _, err := reader.FetchWorkUnitInvestments(t.Context(), WorkUnitInvestmentsFilter{
		OrgID:      "org-1",
		RepoIDs:    []string{"repo-1", "repo-2"},
		Limit:      50,
		WorkUnitID: "unit-1",
	}); err != nil {
		t.Fatalf("FetchWorkUnitInvestments: %v", err)
	}

	query := capture.lastQuery
	for _, fragment := range []string{
		"ORDER BY sum(allocation_weight) OVER (PARTITION BY work_unit_id) DESC, to_ts DESC, work_unit_id ASC, work_unit_count DESC, repo_id ASC",
		"LIMIT {limit_n:UInt64}",
		"repo_id IN {repo_ids:Array(String)}",
		"work_unit_repo_effort",
		"work_unit_investments.work_unit_id = {work_unit_id:String}",
		"SETTINGS max_execution_time",
	} {
		if !strings.Contains(query, fragment) {
			t.Fatalf("query missing fragment %q:\n%s", fragment, query)
		}
	}

	foundLimit := false
	for _, b := range capture.lastBindings {
		if b.Name == "limit_n" {
			foundLimit = true
			if b.Value != uint64(51) {
				t.Fatalf("limit binding: want uint64(51) (the cap and one more row), got %#v (%T)", b.Value, b.Value)
			}
		}
	}
	if !foundLimit {
		t.Fatal("no limit binding found")
	}
}

// TestFetchWorkUnitInvestmentsOmitsFiltersWhenUnset proves the repo_id/
// work_unit_id clauses are absent (not just empty-valued) when the filter
// isn't set -- matching Python's own conditional `if repo_ids:`/
// `if work_unit_id:` filter-list construction.
func TestFetchWorkUnitInvestmentsOmitsFiltersWhenUnset(t *testing.T) {
	capture := &capturingClient{}
	reader, err := NewReader(capture)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	if _, err := reader.FetchWorkUnitInvestments(t.Context(), WorkUnitInvestmentsFilter{
		OrgID: "org-1",
		Limit: 10,
	}); err != nil {
		t.Fatalf("FetchWorkUnitInvestments: %v", err)
	}

	query := capture.lastQuery
	for _, fragment := range []string{"repo_id IN", "work_unit_id ="} {
		if strings.Contains(query, fragment) {
			t.Fatalf("query unexpectedly contains %q with no filter set:\n%s", fragment, query)
		}
	}
}

// TestFetchWorkUnitInvestmentsTeamScopeNeverRoundTripsForRepoIDs is a
// regression pin, the same shape as
// TestBreakdownFiltersScopeClauseTeamScopeNeverRoundTripsForRepoIDs
// (sqlshape_test.go): a team-scoped work-unit read pushes the team's
// repo_id membership down as a condition inside THIS query, never as a
// standalone repo-id list query of its own.
func TestFetchWorkUnitInvestmentsTeamScopeNeverRoundTripsForRepoIDs(t *testing.T) {
	capture := &capturingClient{}
	reader, err := NewReader(capture)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	teamCondition, teamBindings := teamscope.RepoCondition("org-1", "work_unit_investments.repo_id", []string{"team-x"}, teamScopeAsOf)
	if _, err := reader.FetchWorkUnitInvestments(t.Context(), WorkUnitInvestmentsFilter{
		OrgID:              "org-1",
		TeamScopeCondition: teamCondition,
		TeamScopeBindings:  teamBindings,
		Limit:              10,
	}); err != nil {
		t.Fatalf("FetchWorkUnitInvestments: %v", err)
	}

	query := capture.lastQuery
	if !strings.Contains(query, "work_unit_investments.repo_id IN (") || !strings.Contains(query, teamscope.Marker) {
		t.Fatalf("query missing the pushed-down team membership condition:\n%s", query)
	}
	if strings.Contains(query, "work_unit_investments.repo_id IN {repo_ids:Array(String)}") {
		t.Fatalf("query carries an explicit-repo clause with no explicit repos requested:\n%s", query)
	}
	var sawTeamIDs bool
	for _, b := range capture.lastBindings {
		if b.Name == teamscope.BindingTeamIDs {
			sawTeamIDs = true
		}
	}
	if !sawTeamIDs {
		t.Fatalf("bindings = %+v, want %s", capture.lastBindings, teamscope.BindingTeamIDs)
	}
}

// TestFetchWorkUnitInvestmentsIntersectsExplicitReposWithTeamScope pins that filters
// narrow, never widen (CHAOS-9104, D5844): an explicit repo ref alongside a team
// scope means BOTH conditions must match. The Python original unioned them
// (resolve_repo_filter_ids put both into one id list); no recorded golden pins
// that: this test is hand-written.
func TestFetchWorkUnitInvestmentsIntersectsExplicitReposWithTeamScope(t *testing.T) {
	capture := &capturingClient{}
	reader, err := NewReader(capture)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	teamCondition, teamBindings := teamscope.RepoCondition("org-1", "work_unit_investments.repo_id", []string{"team-x"}, teamScopeAsOf)
	if _, err := reader.FetchWorkUnitInvestments(t.Context(), WorkUnitInvestmentsFilter{
		OrgID:              "org-1",
		RepoIDs:            []string{"repo-1"},
		ReposNamed:         true,
		TeamScopeCondition: teamCondition,
		TeamScopeBindings:  teamBindings,
		Limit:              10,
	}); err != nil {
		t.Fatalf("FetchWorkUnitInvestments: %v", err)
	}

	query := capture.lastQuery
	if !strings.Contains(query, "repo_id IN {repo_ids:Array(String)} AND work_unit_investments.repo_id IN (\n    SELECT DISTINCT toUUIDOrNull(coalesce(toString(o.repo_id), toString(r.id))) AS owned_repo_id") {
		t.Fatalf("query does not AND the explicit-repo and team conditions together:\n%s", query)
	}
	var sawRepoIDs, sawTeamIDs bool
	for _, b := range capture.lastBindings {
		if b.Name == "repo_ids" {
			sawRepoIDs = true
		}
		if b.Name == teamscope.BindingTeamIDs {
			sawTeamIDs = true
		}
	}
	if !sawRepoIDs || !sawTeamIDs {
		t.Fatalf("bindings = %+v, want both repo_ids and %s", capture.lastBindings, teamscope.BindingTeamIDs)
	}
}

// TestFetchWorkUnitInvestmentQuotesDedupsByGroupBy pins the dedup fix's
// own query shape: GROUP BY the table's dedup key
// (work_unit_id, quote, source_id) with source_type/categorization_run_id
// read through argMax(..., computed_at), never a raw SELECT of those two
// columns -- confirmed to actually change the answer only by a real
// engine (see workunits_seeded_integration_test.go's own
// TestWorkUnitsSeededRealClickHouse_QuotesDedupReturnsOneEntry, cmd/
// query-api), which this fixture-backed shape check cannot exercise on
// its own.
func TestFetchWorkUnitInvestmentQuotesDedupsByGroupBy(t *testing.T) {
	capture := &capturingClient{}
	reader, err := NewReader(capture)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	if _, err := reader.FetchWorkUnitInvestmentQuotes(t.Context(), "org-1", []WorkUnitRunPair{
		{WorkUnitID: "unit-1", RunID: "run-1"},
	}); err != nil {
		t.Fatalf("FetchWorkUnitInvestmentQuotes: %v", err)
	}

	query := capture.lastQuery
	for _, fragment := range []string{
		"GROUP BY work_unit_id, quote, source_id",
		"argMax(source_type, computed_at) AS source_type",
		"argMax(categorization_run_id, computed_at) AS categorization_run_id",
		"wuiq.categorization_run_id",
	} {
		if !strings.Contains(query, fragment) {
			t.Fatalf("query missing fragment %q:\n%s", fragment, query)
		}
	}
}
