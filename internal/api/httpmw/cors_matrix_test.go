package httpmw

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

type corsMatrixCase struct {
	method  string
	vary    int
	headers map[string]string
}

func corsMatrixCases() []corsMatrixCase {
	var absent *string
	text := func(s string) *string { return &s }
	var cases []corsMatrixCase
	for _, origin := range []*string{absent, text(""), text("https://a.example"), text("http://localhost:3000"), text("https://evil.example")} {
		withOrigin := func() map[string]string {
			if origin == nil {
				return map[string]string{}
			}
			return map[string]string{"Origin": *origin}
		}
		for vary := 0; vary <= 2; vary++ {
			cases = append(cases, corsMatrixCase{http.MethodGet, vary, withOrigin()})
			preflight := withOrigin()
			preflight["Access-Control-Request-Method"] = "POST"
			cases = append(cases, corsMatrixCase{http.MethodOptions, vary, preflight})
			cases = append(cases, corsMatrixCase{http.MethodPost, vary, withOrigin()})
		}
	}
	return cases
}

// TestCORSMatrix pins every Origin shape x handler Vary count x simple/preflight answer for five origin
// configurations (225 answers).
func TestCORSMatrix(t *testing.T) {
	var want map[string]struct {
		AllowOrigins []string `json:"allow_origins"`
		Answers      []struct {
			Status  int                 `json:"status"`
			Headers map[string][]string `json:"headers"`
		} `json:"answers"`
	}
	if err := json.Unmarshal([]byte(corsMatrixExpected), &want); err != nil {
		t.Fatal(err)
	}
	cases := corsMatrixCases()
	if len(cases) != 45 || len(want) != 5 {
		t.Fatalf("matrix is %d cases x %d configs, want 45 x 5", len(cases), len(want))
	}
	compared := 0
	for name, config := range want {
		cors := NewCORS(config.AllowOrigins)
		for index, c := range cases {
			vary := c.vary
			handler := cors.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for _, value := range []string{"Accept-Encoding", "X-Two"}[:vary] {
					w.Header().Add("Vary", value)
				}
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				_, _ = w.Write([]byte("ok"))
			}))
			request := httptest.NewRequest(c.method, "/v", nil)
			for key, value := range c.headers {
				request.Header.Set(key, value)
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			got := map[string][]string{}
			for key, values := range recorder.Result().Header {
				key = strings.ToLower(key)
				if key == "vary" || strings.HasPrefix(key, "access-control-") {
					got[key] = values
				}
			}
			expected := config.Answers[index].Headers
			if expected == nil {
				expected = map[string][]string{}
			}
			if recorder.Code != config.Answers[index].Status || !reflect.DeepEqual(got, expected) {
				t.Errorf("config=%s %s vary=%d headers=%v:\n got  %d %v\n want %d %v", name, c.method, c.vary, c.headers,
					recorder.Code, got, config.Answers[index].Status, expected)
			}
			compared++
		}
	}
	if compared != 225 {
		t.Fatalf("compared %d of 225 answers", compared)
	}
}
