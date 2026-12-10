package policy

import (
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// TestARouteWritingANonFiniteFloatAnswers200WithNull serves a route through a
// mux: a NaN and an infinity in the body are written as null and the status
// stays 200.
func TestARouteWritingANonFiniteFloatAnswers200WithNull(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/synthetic/ratio", func(w http.ResponseWriter, _ *http.Request) {
		body := pyjson.NewObject()
		body.Set("ratio", pyjson.Float(math.NaN()))
		body.Set("rates", []pyjson.Value{pyjson.Float(math.Inf(1)), pyjson.Float(1.5), pyjson.Float(2)})
		WriteJSON(w, http.StatusOK, body, nil)
	})
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/synthetic/ratio", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", recorder.Code, recorder.Body.String())
	}
	if got, want := recorder.Body.String(), `{"ratio":null,"rates":[null,1.5,2]}`; got != want {
		t.Fatalf("body %s, want %s", got, want)
	}
}
