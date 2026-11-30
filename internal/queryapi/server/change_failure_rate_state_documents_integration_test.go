//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/99designs/gqlgen/graphql/handler"
	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/changefailure"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/repouser"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/authctx"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/pepgate"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chquery"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// The registered texts of Home and of the operating review, run through the
// generated schema on rows the real writer stored: the CURRENT text serves
// the state of change failure rate (rateState), so unknown, not applicable
// and "no stored counts" are three answers at the wire; the text the web
// sends today (every registered legacy text) gets the same value and presence flag
// and only the keys its text selects. Routing by digest and authorization are not part of
// this test (the document tests and the route tests have them).
func TestRegisteredDocumentsServeTheStateOfChangeFailureRate(t *testing.T) {
	ctx := context.Background()
	ch, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse test dependency: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close(context.Background()) })
	chschema.Apply(ctx, t, ch)
	options, err := stdclickhouse.ParseDSN(ch.URI)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := stdclickhouse.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	client, err := chquery.NewProductionClient(ch.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	// Home reads a window that ends now; the review reads one named week.
	yesterday := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -1)
	week := time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC)
	writer, err := repouser.NewWriter(admin)
	if err != nil {
		t.Fatal(err)
	}
	// evidence is the JSON value of changeFailureEvidence (CHAOS-9630), the
	// same rule's outcome as the state: basis, D, K, coverage K / D and the
	// unknown reason, served whatever the state.
	evidence := func(basis any, deployments, withStatus float64, coverage, reason any) map[string]any {
		return map[string]any{
			"basis": basis, "deployments": deployments, "deploymentsWithStatus": withStatus,
			"coverage": coverage, "unknownReason": reason, "__typename": "ChangeFailureEvidence",
		}
	}
	cases := []struct {
		org      string
		counts   *changefailure.Counts // nil: no stored row
		ratio    float64
		hasData  bool
		state    any // the JSON value of rateState
		evidence map[string]any
	}{
		{"org-documents-unknown", &changefailure.Counts{Deployments: 4}, 0, false, "unknown_no_incident_evidence", evidence(nil, 4, 0, 0.0, "deployments_without_outcome")},
		{"org-documents-not-applicable", &changefailure.Counts{IncidentsDirect: 1}, 0, false, "not_applicable_no_deployments", evidence(nil, 0, 0, nil, "no_deployments_in_window")},
		{"org-documents-no-row", nil, 0, false, nil, evidence(nil, 0, 0, nil, "not_collected")},
		{"org-documents-measured-zero", &changefailure.Counts{Deployments: 4, IncidentsDirect: 1}, 0, true, "measured", evidence("incident", 4, 0, 0.0, nil)},
		{"org-documents-measured", &changefailure.Counts{Deployments: 4, FailedHeuristic: 1, IncidentsViaDeployment: 1}, 0.25, true, "measured", evidence("incident", 4, 0, 0.0, nil)},
		// Statuses only: the rate is failed / K (1 of 2), and the coverage K / D shows two of four.
		{"org-documents-status-only", &changefailure.Counts{Deployments: 4, StatusKnown: 2, FailedStatus: 1}, 0.5, true, "measured", evidence("status", 4, 2, 0.5, nil)},
		{"org-documents-both", &changefailure.Counts{Deployments: 4, StatusKnown: 4, FailedNative: 1, IncidentsDirect: 1}, 0.25, true, "measured", evidence("both", 4, 4, 1.0, nil)},
	}
	for _, tc := range cases {
		if tc.counts == nil {
			continue
		}
		repo := uuid.New()
		if _, err := writer.WriteChangeFailure(ctx, []repouser.ChangeFailureDaily{
			{RepoID: repo, Day: yesterday, ComputedAt: time.Now().UTC(), Counts: *tc.counts},
			{RepoID: repo, Day: week.AddDate(0, 0, 1), ComputedAt: time.Now().UTC(), Counts: *tc.counts},
		}, tc.org); err != nil {
			t.Fatal(err)
		}
	}

	server := handler.NewDefaultServer(graph.NewExecutableSchema(graph.Config{
		Resolvers: &graph.Resolver{ClickHouse: client, Postgres: noSyncRunPostgres{}},
	}))
	run := func(t *testing.T, org, document string, variables map[string]any) map[string]any {
		t.Helper()
		body, err := json.Marshal(map[string]any{"query": document, "variables": variables})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/query", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(authctx.WithClaims(req.Context(), authctx.Claims{OrgID: org, Scope: pepgate.Legacy(org)}))
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		var out struct {
			Data   map[string]any `json:"data"`
			Errors []any          `json:"errors"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode %s: %v", rec.Body.String(), err)
		}
		if len(out.Errors) != 0 || out.Data == nil {
			t.Fatalf("the document did not run: %s", rec.Body.String())
		}
		return out.Data
	}
	// The change failure rate object of each response: a Home delta, a metric
	// of a review section. (A Home signal also names the metric: not that.)
	named := func(list any, nameKey string) map[string]any {
		items, _ := list.([]any)
		for _, item := range items {
			if object, _ := item.(map[string]any); object[nameKey] == "change_failure_rate" {
				return object
			}
		}
		return nil
	}
	homeDelta := func(data map[string]any) map[string]any {
		home, _ := data["home"].(map[string]any)
		return named(home["deltas"], "metric")
	}
	reviewMetric := func(data map[string]any) map[string]any {
		review, _ := data["operatingReview"].(map[string]any)
		sections, _ := review["sections"].([]any)
		for _, section := range sections {
			object, _ := section.(map[string]any)
			if found := named(object["metrics"], "key"); found != nil {
				return found
			}
		}
		return nil
	}

	// legacyText is a registered legacy text and what it selects on the change
	// failure rate object: rateState from Home V5 / review V4 on, the evidence
	// from Home V11 / review V5 on, hasData from V2.
	type legacyText struct {
		name                         string
		document                     string
		rateState, evidence, hasData bool
	}
	for _, tc := range cases {
		t.Run(tc.org, func(t *testing.T) {
			for _, surface := range []struct {
				name      string
				current   string
				legacy    []legacyText
				variables map[string]any
				find      func(map[string]any) map[string]any
				value     float64
			}{
				// Home serves the rate in percent, the review as a ratio.
				{"home", registeredHomeDocument, []legacyText{
					{"V13", registeredHomeV13Document, true, true, true},
					{"V12", registeredHomeV12Document, true, true, true},
					{"V11", registeredHomeV11Document, true, true, true},
					{"V10", registeredHomeV10Document, true, false, true},
					{"V9", registeredHomeV9Document, true, false, true},
					{"V8", registeredHomeV8Document, true, false, true},
					{"V7", registeredHomeV7Document, true, false, true},
					{"V6", registeredHomeV6Document, true, false, true},
					{"V5", registeredHomeV5Document, true, false, true},
					{"V4", registeredHomeV4Document, false, false, true},
					{"V3", registeredHomeV3Document, false, false, true},
					{"V2", registeredHomeV2Document, false, false, true},
					{"V1", registeredHomeV1Document, false, false, false},
				}, map[string]any{"orgId": tc.org, "window": map[string]any{"rangeDays": 7}}, homeDelta, tc.ratio * 100},
				{"operatingReview", registeredOperatingReviewDocument, []legacyText{
					{"V6", registeredOperatingReviewV6Document, true, true, true},
					{"V5", registeredOperatingReviewV5Document, true, true, true},
					{"V4", registeredOperatingReviewV4Document, true, false, true},
					{"V3", registeredOperatingReviewV3Document, false, false, true},
					{"V2", registeredOperatingReviewV2Document, false, false, true},
					{"V1", registeredOperatingReviewV1Document, false, false, false},
				}, map[string]any{"orgId": tc.org, "input": map[string]any{"weekStart": "2026-08-24"}}, reviewMetric, tc.ratio},
			} {
				current := surface.find(run(t, tc.org, surface.current, surface.variables))
				if current == nil {
					t.Fatalf("%s: no change_failure_rate in the current response", surface.name)
				}
				state, selected := current["rateState"]
				if !selected || state != tc.state {
					t.Errorf("%s, current text: rateState %v (selected %v), want %v", surface.name, state, selected, tc.state)
				}
				if current["value"] != surface.value || current["hasData"] != tc.hasData {
					t.Errorf("%s, current text: value %v hasData %v, want %v %v", surface.name, current["value"], current["hasData"], surface.value, tc.hasData)
				}
				if got := current["changeFailureEvidence"]; !reflect.DeepEqual(got, tc.evidence) {
					t.Errorf("%s, current text: changeFailureEvidence %v, want %v", surface.name, got, tc.evidence)
				}
				for _, legacy := range surface.legacy {
					found := surface.find(run(t, tc.org, legacy.document, surface.variables))
					if found == nil {
						t.Errorf("%s %s: no change_failure_rate in the legacy response", surface.name, legacy.name)
						continue
					}
					got, selected := found["rateState"]
					if selected != legacy.rateState || (selected && got != tc.state) {
						t.Errorf("%s %s: rateState %v (selected %v), want %v (selected %v)", surface.name, legacy.name, got, selected, tc.state, legacy.rateState)
					}
					got, selected = found["changeFailureEvidence"]
					if selected != legacy.evidence || (selected && !reflect.DeepEqual(got, tc.evidence)) {
						t.Errorf("%s %s: changeFailureEvidence %v (selected %v), want %v (selected %v)", surface.name, legacy.name, got, selected, tc.evidence, legacy.evidence)
					}
					if found["value"] != current["value"] || (legacy.hasData && found["hasData"] != current["hasData"]) {
						t.Errorf("%s %s: the legacy text reads value %v hasData %v, the current one %v %v", surface.name, legacy.name, found["value"], found["hasData"], current["value"], current["hasData"])
					}
				}
			}
		})
	}
}

// noSyncRunPostgres answers Home's one Postgres read (the newest successful
// sync) with no row. No other read of these two operations uses Postgres.
type noSyncRunPostgres struct{}

func (noSyncRunPostgres) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("this test serves no Postgres rows")
}

func (noSyncRunPostgres) QueryRow(context.Context, string, ...any) pgx.Row { return noPostgresRow{} }

type noPostgresRow struct{}

func (noPostgresRow) Scan(...any) error { return pgx.ErrNoRows }
