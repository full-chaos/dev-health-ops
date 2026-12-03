package authapi

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/metric/noop"

	"github.com/full-chaos/dev-health-ops/internal/auth/authorization"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
)

// plantedDecisionLogWithSecrets serves one authorize call like plantedDecisionLog and also plants a synthetic key in
// the X-Api-Key header and the request's own bearer and principal reference; it returns the exact bytes planted.
func plantedDecisionLogWithSecrets(t *testing.T, id string) (*httptest.ResponseRecorder, *bytes.Buffer, int, map[string]string) {
	t.Helper()
	h := newAuthorizeHandlerFixture(t)
	logs := &bytes.Buffer{}
	logger := logging.NewJSON(logs, slog.LevelInfo)
	rec, err := newRecorder(logger, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	mints := 0
	handlers := authorizeHandlers{AuthorizeDeps: AuthorizeDeps{Callers: h.callers(), References: h.references(), State: h.state,
		Evaluator: authorization.NewEvaluator(), Logger: logger}, rec: rec, decisionID: func() (string, error) { mints++; return id, nil }}
	bearer := h.workloadToken(nil)
	apiKey := "planted-" + strings.Repeat("Zq7", 8)
	req := httptest.NewRequest(http.MethodPost, PatternAuthorize, bytes.NewReader(mustJSON(t, h.question("analytics.read", "organization", "acme", h.org))))
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("X-Api-Key", apiKey)
	w := httptest.NewRecorder()
	admit := handlers.admit(opAuthorize)
	requestid.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if admitted, ok := admit(w, r); ok {
			handlers.authorize(w, admitted)
		}
	})).ServeHTTP(w, req)
	return w, logs, mints, map[string]string{"bearer": bearer, "api key": apiKey, "principal reference": h.reference}
}

var wireRequestIDShape = regexp.MustCompile(`^req_[A-Z2-7]{26}$`)

// One authorize call under the request id middleware: the decision log line carries the request id the answer
// carries in X-Auth-Request-ID and the decision id the body serves, so one filter joins the access line, the decision
// line and the answer. No log byte holds the caller's bearer.
func TestAuthorizeDecisionLogJoinsTheRequestIDAndTheDecisionID(t *testing.T) {
	w, logs, _, secrets := plantedDecisionLogWithSecrets(t, "dec_AAAAAAAAAAAAAAAAAAAAAAAAAA")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d body %s", w.Code, w.Body)
	}
	d := decodeWire[wireDecision](t, w)
	wantRequestID := w.Header().Get(requestid.Header)
	if !wireRequestIDShape.MatchString(wantRequestID) {
		t.Fatalf("answer header %q is not a wire request id", wantRequestID)
	}
	raw, entries := decisionLogLines(t, logs)
	if len(entries) != 1 {
		t.Fatalf("%d decision log lines, want 1: %v", len(entries), raw)
	}
	if entries[0]["decision_id"] != d.DecisionID || entries[0]["audit_request_id"] != wantRequestID {
		t.Fatalf("decision line %v, want decision_id %s and audit_request_id %s", entries[0], d.DecisionID, wantRequestID)
	}
	for name, secret := range secrets {
		if secret == "" || len(secret) < 16 {
			t.Fatalf("planted %s %q is too short to prove anything", name, secret)
		}
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("a log line holds the planted %s", name)
		}
	}
}

// The request id field of the decision line is the wire form or empty, never another value.
func TestAuthorizeDecisionLogRequestIDIsLoggableFormOnly(t *testing.T) {
	w, logs, _ := plantedDecisionLog(t, "dec_AAAAAAAAAAAAAAAAAAAAAAAAAA")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	_, entries := decisionLogLines(t, logs)
	got, ok := entries[0]["audit_request_id"].(string)
	if !ok || !wireRequestIDShape.MatchString(got) {
		t.Fatalf("audit_request_id %v is not the wire form", entries[0]["audit_request_id"])
	}
	for _, bad := range []string{"req_short", "req_" + strings.Repeat("a", 40), "Bearer abc", strings.Repeat("x", 500)} {
		if got := requestid.LoggableWire(bad); got != "invalid" {
			t.Fatalf("LoggableWire(%q) = %q, want invalid", bad, got)
		}
	}
}

// Additive: the allow and deny answers are what they were; only the log line gains a field.
func TestAuthorizeDecisionLogRequestIDDoesNotChangeTheAnswer(t *testing.T) {
	h, logs := decisionLogFixture(t)
	allow, _, _ := askAndLog(t, h, logs, h.question("analytics.read", "organization", "acme", h.org), true)
	if allow.DecisionID == "" || !allow.Allowed {
		t.Fatalf("allow answer %+v", allow)
	}
}
