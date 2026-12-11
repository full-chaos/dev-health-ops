package httpmw

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCORSPreflightMatrix(t *testing.T) {
	const allowHeaders = "Accept, Accept-Language, Authorization, Content-Language, Content-Type, X-Org-Id, X-Request-ID"
	for _, tc := range []struct {
		name    string
		origins []string
		origin  string
		method  string
		status  int
		body    string
		acao    string
	}{
		{"allowed origin", []string{"https://a.example"}, "https://a.example", "POST", 200, "OK", "https://a.example"},
		{"foreign origin", []string{"https://a.example"}, "https://evil.example", "POST", 400, "Disallowed CORS origin", ""},
		{"bad method", []string{"https://a.example"}, "https://a.example", "TRACE", 400, "Disallowed CORS method", "https://a.example"},
		{"star echoes the origin", []string{"*"}, "https://b.example", "GET", 200, "OK", "https://b.example"},
		{"no allowed origins", nil, "https://a.example", "GET", 400, "Disallowed CORS origin", ""},
	} {
		request := httptest.NewRequest(http.MethodOptions, "/v", nil)
		request.Header.Set("Origin", tc.origin)
		request.Header.Set("Access-Control-Request-Method", tc.method)
		recorder := httptest.NewRecorder()
		NewCORS(tc.origins).Wrap(http.NotFoundHandler()).ServeHTTP(recorder, request)
		got := recorder.Result().Header
		if recorder.Code != tc.status || recorder.Body.String() != tc.body || got.Get("Access-Control-Allow-Origin") != tc.acao {
			t.Errorf("%s: %d %q ACAO %q, want %d %q %q", tc.name, recorder.Code, recorder.Body.String(), got.Get("Access-Control-Allow-Origin"), tc.status, tc.body, tc.acao)
		}
		if got.Get("Access-Control-Allow-Headers") != allowHeaders || got.Get("Access-Control-Max-Age") != "600" || got.Get("Access-Control-Allow-Credentials") != "true" {
			t.Errorf("%s: fixed preflight headers %v", tc.name, got)
		}
	}
}
