package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/investmentexplain"
)

// CHAOS-9257: a list the cap cut carries the truncated header; a whole list carries none and the same bare array.
func TestWorkUnitsListSaysWhenTheCapCutIt(t *testing.T) {
	at := time.Date(2024, 1, 20, 0, 0, 0, 0, time.UTC)
	row := func(id string, count float64) []any {
		return []any{
			id, (*string)(nil), strPtr("Name"), at.Add(-24 * time.Hour), at,
			(*string)(nil), (*string)(nil), strPtr("churn_loc"), floatPtr(1), count,
			[]string{"feature_delivery"}, []float64{1}, []string{}, []float64{},
			strPtr(`{"note":"x"}`), floatPtr(0.75), strPtr("high"),
			strPtr("ok"), strPtr("v1"), (*string)(nil), at,
		}
	}
	for _, tc := range []struct {
		name      string
		limit     int
		truncated bool
	}{{"cut", 1, true}, {"whole", 5, false}} {
		t.Run(tc.name, func(t *testing.T) {
			reader, err := investmentexplain.NewReader(&fixtureWorkUnitsClient{fixtureRows: [][]any{row("u1", 1), row("u2", 0.5)}})
			if err != nil {
				t.Fatal(err)
			}
			page, err := reader.BuildWorkUnitInvestmentsPage(t.Context(), investmentexplain.BuildWorkUnitInvestmentsOptions{
				OrgID: "org-1", StartTS: at.AddDate(0, 0, -3), EndTS: at, Limit: tc.limit,
			})
			if err != nil {
				t.Fatal(err)
			}
			rec := httptest.NewRecorder()
			writeWorkUnitsPage(rec, httptest.NewRequest(http.MethodGet, "/api/v1/work-units", nil), "org-1", page)
			if got := rec.Header().Get(workUnitsTruncatedHeader) == "true"; got != tc.truncated {
				t.Errorf("truncated header = %v, want %v", got, tc.truncated)
			}
		})
	}
}
