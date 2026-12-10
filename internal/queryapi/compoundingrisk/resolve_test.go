package compoundingrisk

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

func fp(v float64) *float64 { return &v }

func mkRow(id string, score *float64, sev string) storedRow {
	return storedRow{scopeID: id, score: score, severity: sev, wChurn: .4, wComplexity: .3, wOwnership: .2, wReview: .1,
		thresholdElevated: .4, thresholdHigh: .7, computedAt: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
}

// The expected values were produced by running the Python
// _aggregate_repo_rows_to_team on the same rows.
func TestTeamPoints_MatchesPythonCells(t *testing.T) {
	r1, r2, r3, r4, r5, r6 := mkRow("r1", fp(0.1), "low"), mkRow("r2", fp(0.2), "low"), mkRow("r3", fp(0.3), "low"), mkRow("r4", fp(0.9), "high"), mkRow("r5", nil, "unknown"), mkRow("r6", fp(0.5), "elevated")
	r1.churnNorm, r1.busFactor = fp(0.1), fp(2.0)
	r2.churnNorm, r2.busFactor = fp(0.2), fp(3.0)
	r3.churnNorm = fp(0.3)
	r4.churnNorm, r4.wChurn, r4.thresholdElevated, r4.thresholdHigh = fp(0.6), .5, .5, .8
	r6.churnNorm = fp(0.7)
	rows := []storedRow{r1, r2, r3, r4, r5, r6}
	for _, id := range []string{"r7", "r8", "r9", "r10"} {
		v := map[string]float64{"r7": .1, "r8": .2, "r9": .3, "r10": .1}[id]
		rows = append(rows, mkRow(id, fp(v), "low"))
	}
	teamsOf := map[string][]string{"r1": {"tA"}, "r2": {"tA"}, "r3": {"tA"}, "r4": {"tB"}, "r5": {"tC"}, "r6": {"tB"},
		"r7": {"tD"}, "r8": {"tD"}, "r9": {"tD"}, "r10": {"tD"}}
	labels := map[string]string{"tA": "Alpha", "tB": "Beta"}
	got := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), rows, teamsOf, labels, nil, time.Unix(0, 0))
	type want struct {
		id, label  string
		score      *float64
		sev        model.CompoundingRiskSeverity
		churn, bus *float64
		wChurn     float64
		el, hi     float64
	}
	wants := []want{
		{"tB", "Beta", fp(0.7), model.CompoundingRiskSeverityElevated, fp(0.6499999999999999), nil, 0.5, 0.5, 0.8},
		{"tA", "Alpha", fp(0.19999999999999998), model.CompoundingRiskSeverityLow, fp(0.19999999999999998), fp(2.5), 0.4, 0.4, 0.7},
		{"tD", "tD", fp(0.175), model.CompoundingRiskSeverityLow, nil, nil, 0.4, 0.4, 0.7},
		{"tC", "tC", nil, model.CompoundingRiskSeverityUnknown, nil, nil, 0.4, 0.4, 0.7},
	}
	if len(got) != len(wants) {
		t.Fatalf("got %d points", len(got))
	}
	for i, w := range wants {
		g := got[i]
		if g.ScopeID != w.id || g.ScopeLabel != w.label || !reflect.DeepEqual(g.Score, w.score) || g.Severity != w.sev ||
			!reflect.DeepEqual(g.Components.ChurnNorm, w.churn) || !reflect.DeepEqual(g.Components.BusFactor, w.bus) ||
			g.Weights.Churn != w.wChurn || g.Thresholds.Elevated != w.el || g.Thresholds.High != w.hi || g.ScopeEntity.ID != w.id || g.ScopeEntity.DisplayName != w.label {
			t.Errorf("point %d: %#v (score %v) want %#v", i, g, g.Score, w)
		}
	}
	filtered := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), rows, teamsOf, nil, []string{"tB", "tZ"}, time.Unix(0, 0))
	if len(filtered) != 1 || filtered[0].ScopeID != "tB" {
		t.Errorf("team filter: %#v", filtered)
	}
}

func TestSeverityFrom_Table(t *testing.T) {
	cases := map[string]model.CompoundingRiskSeverity{"low": model.CompoundingRiskSeverityLow, "LOW": model.CompoundingRiskSeverityLow,
		"elevated": model.CompoundingRiskSeverityElevated, "high": model.CompoundingRiskSeverityHigh,
		"unknown": model.CompoundingRiskSeverityUnknown, "": model.CompoundingRiskSeverityUnknown, "bogus": model.CompoundingRiskSeverityUnknown}
	for in, want := range cases {
		if got := severityFrom(in); got != want {
			t.Errorf("severityFrom(%q) = %s", in, got)
		}
	}
}

type recordClient struct{ statements []string }

type noRows struct{}

func (noRows) Next() bool        { return false }
func (noRows) Err() error        { return nil }
func (noRows) Close() error      { return nil }
func (noRows) Scan(...any) error { return nil }

func (c *recordClient) Query(_ context.Context, st string, _ []clickhouse.Binding) (clickhouse.RowScanner, error) {
	c.statements = append(c.statements, st)
	return noRows{}, nil
}

func TestResolve_EmptyWindowShape(t *testing.T) {
	c := &recordClient{}
	got, err := Resolve(context.Background(), c, "o", nil, time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if got.OrgID != "o" || got.Breakout != model.CompoundingRiskScopeRepo || got.Rows == nil || got.Trend == nil || len(got.Rows) != 0 || got.GeneratedAt.IsZero() {
		t.Fatalf("%#v", got)
	}
	if len(c.statements) != 1 || !strings.Contains(c.statements[0], "org_id = {org_id:String}") {
		t.Fatalf("statements %v", c.statements)
	}
}

func TestResolve_EmptyRepoIDsIsNoScope(t *testing.T) {
	now := time.Date(2026, 3, 5, 10, 0, 0, 0, time.UTC)
	for _, breakout := range []model.CompoundingRiskScope{model.CompoundingRiskScopeRepo, model.CompoundingRiskScopeTeam} {
		reads := map[string][]string{}
		for name, repoIDs := range map[string][]string{"absent": nil, "empty": {}} {
			c := &recordClient{}
			f := &model.CompoundingRiskFilterInput{Breakout: breakout, RepoIds: repoIDs, TrendDays: 30}
			if _, err := Resolve(context.Background(), c, "o", f, now); err != nil {
				t.Fatal(err)
			}
			reads[name] = c.statements
		}
		if len(reads["empty"]) == 0 || !reflect.DeepEqual(reads["empty"], reads["absent"]) {
			t.Errorf("%s: an empty repoIds must read as an absent one:\nabsent %v\nempty  %v", breakout, reads["absent"], reads["empty"])
		}
	}
}

func TestResolve_BlankOnlyRepoIDsStillFilter(t *testing.T) {
	c := &recordClient{}
	f := &model.CompoundingRiskFilterInput{Breakout: model.CompoundingRiskScopeRepo, RepoIds: []string{""}, TrendDays: 30}
	if _, err := Resolve(context.Background(), c, "o", f, time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(c.statements) == 0 || !strings.Contains(c.statements[0], "{repo_ids:Array(String)}") {
		t.Fatalf("a blank-only repoIds is a filter: %v", c.statements)
	}
}

// Severity buckets of a derived team point are ">=" against the first row's
// thresholds; the expected buckets were produced by the Python
// _aggregate_repo_rows_to_team on the same rows.
func TestTeamPoints_SeverityBoundaryMatchesPython(t *testing.T) {
	cases := []struct {
		name  string
		score float64
		want  model.CompoundingRiskSeverity
	}{
		{"exactly high", 0.7, model.CompoundingRiskSeverityHigh},
		{"exactly elevated", 0.4, model.CompoundingRiskSeverityElevated},
		{"below elevated", 0.39, model.CompoundingRiskSeverityLow},
	}
	for _, c := range cases {
		rows := []storedRow{mkRow("a", fp(c.score), "low"), mkRow("b", fp(c.score), "low")}
		got := teamPoints(time.Unix(0, 0), rows, map[string][]string{"a": {"t"}, "b": {"t"}}, nil, nil, time.Unix(0, 0))
		if len(got) != 1 || got[0].Severity != c.want || *got[0].Score != c.score {
			t.Errorf("%s: %#v", c.name, got)
		}
	}
}

type valueRows struct {
	rows [][]any
	i    int
}

func (s *valueRows) Next() bool   { s.i++; return s.i <= len(s.rows) }
func (s *valueRows) Err() error   { return nil }
func (s *valueRows) Close() error { return nil }
func (s *valueRows) Scan(d ...any) error {
	for i, v := range s.rows[s.i-1] {
		switch p := d[i].(type) {
		case *string:
			*p = v.(string)
		}
	}
	return nil
}

type bindingClient struct {
	rows       [][]any
	statements []string
	bindings   [][]clickhouse.Binding
}

func (c *bindingClient) Query(_ context.Context, st string, b []clickhouse.Binding) (clickhouse.RowScanner, error) {
	c.statements = append(c.statements, st)
	c.bindings = append(c.bindings, b)
	return &valueRows{rows: c.rows}, nil
}

func bindingOf(b []clickhouse.Binding, name string) any {
	for _, x := range b {
		if x.Name == name {
			return x.Value
		}
	}
	return nil
}

func TestRepoLabels_EmptyNameReadsAsID(t *testing.T) {
	c := &bindingClient{rows: [][]any{{"r1", "acme/web"}, {"r2", ""}}}
	got, err := repoLabels(context.Background(), c, "o", []string{"r1", "r2"})
	if err != nil {
		t.Fatal(err)
	}
	if got["r1"] != "acme/web" || got["r2"] != "r2" {
		t.Fatalf("%#v", got)
	}
}

// The trend window is clamped to 1..365 days ending today, and the first
// statement's start day shows it.
func TestResolve_TrendWindowClamp(t *testing.T) {
	now := time.Date(2026, 3, 10, 15, 0, 0, 0, time.UTC)
	cases := []struct {
		days      int
		wantStart string
	}{
		{0, "2026-03-10"}, {-4, "2026-03-10"}, {1, "2026-03-10"}, {30, "2026-02-09"},
		{365, "2025-03-11"}, {366, "2025-03-11"}, {1000, "2025-03-11"},
	}
	for _, c := range cases {
		cl := &bindingClient{}
		f := &model.CompoundingRiskFilterInput{Breakout: model.CompoundingRiskScopeRepo, TrendDays: c.days}
		if _, err := Resolve(context.Background(), cl, "o", f, now); err != nil {
			t.Fatal(err)
		}
		if got := bindingOf(cl.bindings[0], "start_day"); got != c.wantStart || bindingOf(cl.bindings[0], "end_day") != "2026-03-10" {
			t.Errorf("trendDays %d: start=%v", c.days, got)
		}
	}
}

// A filter carries at most maxRows ids to the store; Resolve refuses a caller
// list over maxRows before any statement.
func TestIDListBindsAtMostMaxRowsAndResolveRefuses501RepoIds(t *testing.T) {
	long := make([]string, 501)
	for i := range long {
		long[i] = "r"
	}
	if got := idList(long).bounded(); len(got) != 500 {
		t.Fatalf("bounded to %d", len(got))
	}
	if got := idList(long[:500]).bounded(); len(got) != 500 {
		t.Fatalf("exactly maxRows must stay whole, got %d", len(got))
	}
	cl := &bindingClient{}
	f := &model.CompoundingRiskFilterInput{Breakout: model.CompoundingRiskScopeRepo, RepoIds: long, TrendDays: 30}
	got, err := Resolve(context.Background(), cl, "o", f, time.Now())
	wantRepoIdsRefused(t, got, err, len(long))
	if len(cl.statements) != 0 {
		t.Fatalf("%d statements ran; want 0 (refused before any read)", len(cl.statements))
	}
}

// coverage is the share of the stored weights whose component norm is present
// (CHAOS-6545): derived from the row, so a row written before the score
// covered partial inputs answers the same way. It never turns a missing input
// into a zero.
func TestCoverageOf_ShareOfThePresentWeights(t *testing.T) {
	row := func(churn, complexity, ownership, review bool) storedRow {
		r := mkRow("r", fp(.5), "elevated")
		r.wChurn, r.wComplexity, r.wOwnership, r.wReview = .3, .3, .2, .2
		if churn {
			r.churnNorm = fp(.5)
		}
		if complexity {
			r.complexityNorm = fp(.5)
		}
		if ownership {
			r.ownershipNorm = fp(.5)
		}
		if review {
			r.reviewNorm = fp(.5)
		}
		return r
	}
	for _, c := range []struct {
		name string
		r    storedRow
		want float64
	}{
		{"all four", row(true, true, true, true), 1.0},
		{"review missing", row(true, true, true, false), 0.8},
		{"complexity and review missing", row(true, false, true, false), 0.5},
		{"churn only", row(true, false, false, false), 0.3},
	} {
		got := coverageOf(c.r)
		if got == nil || *got < c.want-1e-12 || *got > c.want+1e-12 {
			t.Errorf("%s: coverage = %v, want %v", c.name, got, c.want)
		}
	}
	// Coverage is served only beside a score: a row with no score has none, whether
	// it has no input at all or is an old row (norms stored, score NULL, not yet
	// recomputed).
	noScore := row(true, true, false, false)
	noScore.score = nil
	if coverageOf(noScore) != nil {
		t.Error("a row with no score has no coverage, even with component norms stored")
	}
	if coverageOf(row(false, false, false, false)) == nil || *coverageOf(row(false, false, false, false)) != 0 {
		t.Error("a scored row with no norm stored (cannot be written) reads coverage 0, not null")
	}
	zero := mkRow("r", fp(.5), "elevated")
	zero.wChurn, zero.wComplexity, zero.wOwnership, zero.wReview = 0, 0, 0, 0
	if coverageOf(zero) != nil {
		t.Error("weights that sum to zero have no coverage (null), not 0")
	}
}

// A team point carries the mean of the coverage of its rows, as it carries the
// mean of their scores.
func TestTeamPoints_CarryTheMeanCoverageOfTheirRows(t *testing.T) {
	a, b := mkRow("a", fp(.4), "elevated"), mkRow("b", fp(.2), "low")
	a.churnNorm, a.complexityNorm, a.ownershipNorm, a.reviewNorm = fp(.4), fp(.4), fp(.4), fp(.4)
	b.churnNorm = fp(.2)
	a.coverage, b.coverage = coverageOf(a), coverageOf(b)
	points := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), []storedRow{a, b},
		map[string][]string{"a": {"t"}, "b": {"t"}}, map[string]string{"t": "T"}, nil, time.Unix(0, 0))
	if len(points) != 1 || points[0].Coverage == nil || *points[0].Coverage < 0.7-1e-12 || *points[0].Coverage > 0.7+1e-12 {
		t.Fatalf("team point = %+v, want coverage (1.0 + 0.4) / 2 = 0.7", points)
	}
}

// The mean score and the mean coverage are taken over the same rows (the rows
// that carry a score): a row with no input is in neither.
func TestTeamPoints_CoverageIsTheMeanOverTheRowsThatCarryAScore(t *testing.T) {
	scored, empty := mkRow("a", fp(.4), "elevated"), mkRow("b", nil, "unknown")
	scored.churnNorm, scored.complexityNorm = fp(.4), fp(.4)
	scored.coverage = coverageOf(scored) // 0.7
	empty.coverage = coverageOf(empty)   // nil: no score, no coverage
	points := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), []storedRow{scored, empty},
		map[string][]string{"a": {"t"}, "b": {"t"}}, map[string]string{"t": "T"}, nil, time.Unix(0, 0))
	if len(points) != 1 || points[0].Score == nil || *points[0].Score != 0.4 {
		t.Fatalf("team point = %+v, want the score of the one scored row", points)
	}
	if points[0].Coverage == nil || *points[0].Coverage < 0.7-1e-12 || *points[0].Coverage > 0.7+1e-12 {
		t.Fatalf("team coverage = %v, want 0.7 (the empty row is in neither mean)", points[0].Coverage)
	}
	// full (1.0) + partial (0.6) + a row with no input: the mean is over the two
	// scored rows, (1.0 + 0.6) / 2 = 0.8, not over three.
	full, partial, none := mkRow("f", fp(.5), "elevated"), mkRow("p", fp(.5), "elevated"), mkRow("n", nil, "unknown")
	full.churnNorm, full.complexityNorm, full.ownershipNorm, full.reviewNorm = fp(.5), fp(.5), fp(.5), fp(.5)
	partial.churnNorm, partial.complexityNorm = fp(.5), fp(.5)
	full.wChurn, full.wComplexity, full.wOwnership, full.wReview = .3, .3, .2, .2
	partial.wChurn, partial.wComplexity, partial.wOwnership, partial.wReview = .3, .3, .2, .2
	none.wChurn, none.wComplexity, none.wOwnership, none.wReview = .3, .3, .2, .2
	for _, r := range []*storedRow{&full, &partial, &none} {
		r.coverage = coverageOf(*r)
	}
	mixed := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), []storedRow{full, partial, none},
		map[string][]string{"f": {"t"}, "p": {"t"}, "n": {"t"}}, map[string]string{"t": "T"}, nil, time.Unix(0, 0))
	if len(mixed) != 1 || mixed[0].Coverage == nil || *mixed[0].Coverage < 0.8-1e-12 || *mixed[0].Coverage > 0.8+1e-12 {
		t.Fatalf("team coverage with full + partial + no-input rows = %v, want 0.8", mixed)
	}
	// old rows (score NULL, norms stored) and a team with no scored row: no coverage.
	old := mkRow("o", nil, "unknown")
	old.churnNorm, old.complexityNorm = fp(.5), fp(.5)
	old.coverage = coverageOf(old)
	oldPoints := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), []storedRow{old},
		map[string][]string{"o": {"t"}}, map[string]string{"t": "T"}, nil, time.Unix(0, 0))
	if len(oldPoints) != 1 || oldPoints[0].Score != nil || oldPoints[0].Coverage != nil {
		t.Fatalf("a team with no scored row serves no score and no coverage: %+v", oldPoints)
	}
	onlyEmpty := teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), []storedRow{empty},
		map[string][]string{"b": {"t"}}, map[string]string{"t": "T"}, nil, time.Unix(0, 0))
	if len(onlyEmpty) != 1 || onlyEmpty[0].Score != nil || onlyEmpty[0].Coverage != nil {
		t.Fatalf("a team of rows with no score has no score and no coverage: %+v", onlyEmpty)
	}
}

func TestRepoReads_UseFinal(t *testing.T) {
	ctx := context.Background()
	end := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	ids := idList{"r1"}
	cases := map[string]func(c *bindingClient) error{
		"latestDay": func(c *bindingClient) error {
			_, err := latestDay(ctx, c, "o", "repo", ids, end.AddDate(0, 0, -5), end)
			return err
		},
		"repoTrend": func(c *bindingClient) error {
			_, err := repoTrend(ctx, c, "o", end, 5, ids)
			return err
		},
		"repoLabels": func(c *bindingClient) error {
			_, err := repoLabels(ctx, c, "o", []string{"r1"})
			return err
		},
	}
	for name, run := range cases {
		c := &bindingClient{}
		if err := run(c); err != nil {
			t.Fatal(name, err)
		}
		if len(c.statements) != 1 || !strings.Contains(c.statements[0], "FROM repos FINAL") {
			t.Errorf("%s: repos read lacks FINAL: %v", name, c.statements)
		}
	}
}

// CHAOS-9400: a point serves the stored 30-day review window as stored, and a
// row that holds no window serves null, never 0.
func TestPoint_ServesTheStoredReviewWindow(t *testing.T) {
	day := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	stored := mkRow("r", fp(.4), "elevated")
	stored.mergedPrs30d, stored.reviewedPrs30d, stored.reviewShare30d = fp(10), fp(4), fp(.4)
	c := point(model.CompoundingRiskScopeRepo, day, "r", "r", stored).Components
	if !reflect.DeepEqual(c.MergedPrs30d, fp(10)) || !reflect.DeepEqual(c.ReviewedPrs30d, fp(4)) || !reflect.DeepEqual(c.ReviewShare30d, fp(.4)) {
		t.Errorf("window = %v %v %v, want 10 4 0.4", c.MergedPrs30d, c.ReviewedPrs30d, c.ReviewShare30d)
	}
	none := point(model.CompoundingRiskScopeRepo, day, "n", "n", mkRow("n", fp(.4), "elevated")).Components
	if none.MergedPrs30d != nil || none.ReviewedPrs30d != nil || none.ReviewShare30d != nil {
		t.Errorf("a row with no window = %v %v %v, want null for all three", none.MergedPrs30d, none.ReviewedPrs30d, none.ReviewShare30d)
	}
}

// CHAOS-9400: a derived team point adds the review-window counts of its rows
// (the counts are additive, as on a stored team row), skips a row that holds
// no window, and takes the share of the summed counts: null when nothing
// merged, null for all three when no row holds a window.
func TestTeamPoints_AddTheReviewWindowCountsOfTheirRows(t *testing.T) {
	win := func(id string, merged, reviewed float64, share *float64) storedRow {
		r := mkRow(id, fp(.4), "elevated")
		r.mergedPrs30d, r.reviewedPrs30d, r.reviewShare30d = fp(merged), fp(reviewed), share
		return r
	}
	rows := []storedRow{
		win("a1", 10, 4, fp(.4)), win("a2", 6, 6, fp(1)), mkRow("a3", fp(.4), "elevated"),
		mkRow("b1", fp(.4), "elevated"),
		win("c1", 0, 0, nil),
	}
	teamsOf := map[string][]string{"a1": {"tA"}, "a2": {"tA"}, "a3": {"tA"}, "b1": {"tB"}, "c1": {"tC"}}
	got := map[string]*model.CompoundingRiskComponents{}
	for _, p := range teamPoints(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), rows, teamsOf, nil, nil, time.Unix(0, 0)) {
		got[p.ScopeID] = p.Components
	}
	if a := got["tA"]; a == nil || !reflect.DeepEqual(a.MergedPrs30d, fp(16)) || !reflect.DeepEqual(a.ReviewedPrs30d, fp(10)) || !reflect.DeepEqual(a.ReviewShare30d, fp(.625)) {
		t.Errorf("tA window = %+v, want 16 10 0.625", a)
	}
	if b := got["tB"]; b == nil || b.MergedPrs30d != nil || b.ReviewedPrs30d != nil || b.ReviewShare30d != nil {
		t.Errorf("tB holds no window: %+v, want null for all three", b)
	}
	if c := got["tC"]; c == nil || !reflect.DeepEqual(c.MergedPrs30d, fp(0)) || !reflect.DeepEqual(c.ReviewedPrs30d, fp(0)) || c.ReviewShare30d != nil {
		t.Errorf("tC merged nothing: %+v, want 0 0 and a null share", c)
	}
}
