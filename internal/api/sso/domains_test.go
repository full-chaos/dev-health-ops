package sso

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// domainCall is one call the fake SSO domain proof client got, as it would be sent to auth-service.
type domainCall struct {
	op         string
	org, actor uuid.UUID
	domain     string
	list       authprovision.SSODomainListRequest
}

type fakeDomains struct {
	calls  []domainCall
	err    error
	answer string
}

func (f *fakeDomains) reply() (json.RawMessage, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.answer != "" {
		return json.RawMessage(f.answer), nil
	}
	return json.RawMessage(`{"domain":"corp.example.test","state":"pending"}`), nil
}

func (f *fakeDomains) List(_ context.Context, in authprovision.SSODomainListRequest) (json.RawMessage, error) {
	f.calls = append(f.calls, domainCall{op: "list", org: in.Org, actor: in.Actor, list: in})
	return f.reply()
}

func (f *fakeDomains) Issue(_ context.Context, org, actor uuid.UUID, domain json.RawMessage) (json.RawMessage, error) {
	f.calls = append(f.calls, domainCall{op: "issue", org: org, actor: actor, domain: string(domain)})
	return f.reply()
}

func (f *fakeDomains) Verify(_ context.Context, org, actor uuid.UUID, domain string) (json.RawMessage, error) {
	f.calls = append(f.calls, domainCall{op: "verify", org: org, actor: actor, domain: domain})
	return f.reply()
}

func (f *fakeDomains) Delete(_ context.Context, org, actor uuid.UUID, domain string) error {
	f.calls = append(f.calls, domainCall{op: "delete", org: org, actor: actor, domain: domain})
	return f.err
}

type domainFixture struct {
	h    handlers
	fake *fakeDomains
	logs *bytes.Buffer
	org  uuid.UUID
}

func newDomainFixture(t *testing.T, entitled bool) *domainFixture {
	t.Helper()
	logs := &bytes.Buffer{}
	fake := &fakeDomains{}
	h := newHandlers(Deps{Domains: fake, Logger: slog.New(slog.NewTextHandler(logs, nil)),
		OrgEntitled: func(context.Context, string) (bool, error) { return entitled, nil }})
	return &domainFixture{h: h, fake: fake, logs: logs, org: uuid.New()}
}

// do serves handler as user (role, the fixture's org) with a query, the {domain} path value and a body (nil = none).
func (f *domainFixture) do(handler http.HandlerFunc, user uuid.UUID, role, query, pathDomain string, body any) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/x"+query, nil)
	request.SetPathValue("domain", pathDomain)
	ctx := policy.WithUser(request.Context(), &policy.User{ID: user, UserID: user.String(), OrgID: f.org.String(), Role: role})
	if body != nil {
		raw, _ := json.Marshal(body)
		value, _ := pyjson.DecodeString(string(raw))
		ctx = policy.WithBody(ctx, pybody.Body{Value: value})
	}
	recorder := httptest.NewRecorder()
	handler(recorder, request.WithContext(ctx))
	return recorder
}

func (f *domainFixture) handlersByOp() map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{"list": f.h.listDomains, "issue": f.h.issueDomain, "verify": f.h.verifyDomain, "delete": f.h.deleteDomain}
}

func domainBodyFor(op string) any {
	if op == "issue" {
		return map[string]any{"domain": "corp.example.test"}
	}
	return nil
}

func reasonCodeOf(t *testing.T, raw []byte) string {
	t.Helper()
	var doc struct {
		Detail struct {
			ReasonCode string `json:"reason_code"`
		} `json:"detail"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("not JSON: %q", raw)
	}
	return doc.Detail.ReasonCode
}

var domainPatterns = map[string]string{
	"list":   "GET /api/v1/auth/sso/domains",
	"issue":  "POST /api/v1/auth/sso/domains",
	"verify": "POST /api/v1/auth/sso/domains/{domain}/verify",
	"delete": "DELETE /api/v1/auth/sso/domains/{domain}",
}

// PIN (green at base: the routes are absent there). With no domain proof client (AUTH_SSO_DOMAIN_PROOFS off on go-api) none
// of the four routes is registered, so each answers 404.
func TestSSODomainRoutesAreAbsentWhileTheSwitchIsOff(t *testing.T) {
	routes := Routes(Deps{Pool: &pgxpool.Pool{}, Guard: policy.NewGuard(&policy.Authenticator{}, slog.New(slog.DiscardHandler))})
	if len(routes) == 0 {
		t.Fatal("no SSO route mounted at all: the cell cannot see the absence")
	}
	for _, route := range routes {
		if strings.Contains(route.Pattern, "/sso/domains") {
			t.Errorf("%s %s is registered with the switch off", route.Method, route.Pattern)
		}
	}
}

// With the client the four routes are registered under /api/v1/auth/sso/domains.
func TestSSODomainRoutesAreRegisteredWithTheClient(t *testing.T) {
	routes := Routes(Deps{Pool: &pgxpool.Pool{}, Guard: policy.NewGuard(&policy.Authenticator{}, slog.New(slog.DiscardHandler)), Domains: &fakeDomains{}})
	got := map[string]bool{}
	for _, route := range routes {
		got[route.Method+" "+route.Pattern] = true
	}
	for op, pattern := range domainPatterns {
		if !got[pattern] {
			t.Errorf("%s: %s is not registered with the client", op, pattern)
		}
	}
}

// The organization and the actor come from the session alone. A body that names an organization or an actor is refused
// 400 and nothing is forwarded.
func TestSSODomainRoutesForwardOrgAndActorFromTheSession(t *testing.T) {
	f := newDomainFixture(t, true)
	user := uuid.New()
	for op, handler := range f.handlersByOp() {
		f.fake.calls = nil
		response := f.do(handler, user, "owner", "", "corp.example.test", domainBodyFor(op))
		if len(f.fake.calls) != 1 || f.fake.calls[0].op != op || f.fake.calls[0].org != f.org || f.fake.calls[0].actor != user {
			t.Errorf("%s: forwarded %+v (answer %d), want one %s call for the session's organization and user", op, f.fake.calls, response.Code, op)
		}
	}
	other := uuid.NewString()
	for _, body := range []map[string]any{
		{"domain": "corp.example.test", "organization_id": other},
		{"domain": "corp.example.test", "actor_principal_id": other},
		{"domain": "corp.example.test", "extra": true},
	} {
		f.fake.calls = nil
		response := f.do(f.h.issueDomain, user, "owner", "", "", body)
		if response.Code != http.StatusBadRequest || len(f.fake.calls) != 0 {
			t.Errorf("issue with %v: %d, %d calls; want 400 and nothing forwarded", body, response.Code, len(f.fake.calls))
		}
	}
}

// go-api holds no copy of the role rule (auth-service is its one owner): an owner's and a member's request reach
// auth-service the same, byte for byte but the actor, and the four go-api rows carry no decision-point action, so the
// enforcer is never asked.
func TestSSODomainForwardedBodiesAreByteEqualAcrossRoles(t *testing.T) {
	f := newDomainFixture(t, true)
	user := uuid.New()
	for op, handler := range f.handlersByOp() {
		var seen []domainCall
		for _, role := range []string{"owner", "member", "viewer", ""} {
			f.fake.calls = nil
			f.do(handler, user, role, "?limit=5&offset=2", "corp.example.test", domainBodyFor(op))
			if len(f.fake.calls) != 1 {
				t.Errorf("%s as %q: %d calls, want 1 (go-api refuses no role)", op, role, len(f.fake.calls))
				continue
			}
			seen = append(seen, f.fake.calls[0])
		}
		for i := 1; i < len(seen); i++ {
			a, b := seen[0], seen[i]
			if a.org != b.org || a.actor != b.actor || a.domain != b.domain || string(a.list.Limit) != string(b.list.Limit) || string(a.list.Offset) != string(b.list.Offset) {
				t.Errorf("%s: the forwarded request differs across roles: %+v vs %+v", op, a, b)
			}
		}
	}
	var document struct {
		Rows []map[string]any `json:"rows"`
	}
	if err := json.Unmarshal(authv1.GoAPIEndpointProfiles, &document); err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, row := range document.Rows {
		id, _ := row["id"].(string)
		for op, pattern := range domainPatterns {
			if id == pattern+" [dev-health-ops-api @api]" {
				found[op] = true
				if action, present := row["action"]; !present || action != nil {
					t.Errorf("%s: the go-api row carries action %v, want null (no decision point: auth-service owns the role rule)", op, action)
				}
			}
		}
	}
	for op := range domainPatterns {
		if !found[op] {
			t.Errorf("%s: no go-api endpoint-profile row", op)
		}
	}
}

// The list query's limit and offset go to auth-service raw (auth-service checks them).
func TestSSODomainListForwardsLimitAndOffsetRaw(t *testing.T) {
	f := newDomainFixture(t, true)
	f.do(f.h.listDomains, uuid.New(), "owner", "?limit=7&offset=0", "", nil)
	if len(f.fake.calls) != 1 || string(f.fake.calls[0].list.Limit) != "7" || string(f.fake.calls[0].list.Offset) != "0" {
		t.Fatalf("forwarded %+v, want limit 7 and offset 0 raw", f.fake.calls)
	}
	f.fake.calls = nil
	f.do(f.h.listDomains, uuid.New(), "owner", "", "", nil)
	if len(f.fake.calls) != 1 || f.fake.calls[0].list.Limit != nil || f.fake.calls[0].list.Offset != nil {
		t.Fatalf("forwarded %+v, want no limit and no offset when the query names none", f.fake.calls)
	}
}

// Every auth-service refusal comes out with the same status and the same reason_code, in one fixed go-api body; a 429
// keeps its Retry-After. go-api holds no table of auth-service's reasons.
func TestSSODomainRefusalsPassThroughStatusAndReason(t *testing.T) {
	for _, refused := range []*authprovision.Refused{
		{Status: http.StatusForbidden, Reason: "admin_required"},
		{Status: http.StatusForbidden, Reason: "principal_deactivated"},
		{Status: http.StatusNotFound, Reason: "sso_domain_proof_not_found"},
		{Status: http.StatusNotFound, Reason: "organization_not_found"},
		{Status: http.StatusConflict, Reason: "sso_domain_already_verified"},
		{Status: http.StatusConflict, Reason: "sso_domain_claimed"},
		{Status: http.StatusConflict, Reason: "sso_domain_proof_changed"},
		{Status: http.StatusConflict, Reason: "organization_conflict"},
		{Status: http.StatusBadRequest, Reason: "sso_domain_not_public"},
		{Status: http.StatusBadRequest, Reason: "malformed"},
		{Status: http.StatusTooManyRequests, Reason: "rate_limited", RetryAfter: 3 * time.Second},
		{Status: http.StatusTeapot, Reason: "a_reason_go_api_never_heard_of"},
	} {
		f := newDomainFixture(t, true)
		f.fake.err = refused
		for op, handler := range f.handlersByOp() {
			response := f.do(handler, uuid.New(), "owner", "", "corp.example.test", domainBodyFor(op))
			if response.Code != refused.Status || reasonCodeOf(t, response.Body.Bytes()) != refused.Reason {
				t.Errorf("%s, auth-service %d %s: go-api %d %s", op, refused.Status, refused.Reason, response.Code, response.Body)
			}
			// Result().Header is the header as sent: one set after the status is written does not count.
			if got := response.Result().Header.Get("Retry-After"); refused.Status == http.StatusTooManyRequests && got != "3" {
				t.Errorf("%s: a 429 lost its Retry-After (%q)", op, got)
			}
		}
	}
}

// A compact auth-service success answer with no <, > or & comes out byte for byte plus the encoder's newline: the issue
// answer (with the record to publish), the list, the verify answer; the delete is a 204 with no body.
func TestSSODomainCompactSuccessBodiesGainOnlyTheEncoderNewline(t *testing.T) {
	answer := `{"domain":"corp.example.test","record_name":"_devhealth-sso.corp.example.test","record_value":"devhealth-sso=synthetic-token-value","state":"pending","expires_at":"2026-12-12T10:00:00Z"}`
	f := newDomainFixture(t, true)
	f.fake.answer = answer
	for _, op := range []string{"list", "issue", "verify"} {
		response := f.do(f.handlersByOp()[op], uuid.New(), "owner", "", "corp.example.test", domainBodyFor(op))
		if response.Code != http.StatusOK || response.Body.String() != answer+"\n" {
			t.Errorf("%s: %d %q, want 200 and auth-service's body plus a newline", op, response.Code, response.Body)
		}
	}
	response := f.do(f.h.deleteDomain, uuid.New(), "owner", "", "corp.example.test", nil)
	if response.Code != http.StatusNoContent || response.Body.Len() != 0 {
		t.Errorf("delete: %d %q, want 204 with no body", response.Code, response.Body)
	}
}

// An auth-service that has not mounted its routes (its mux 404 has no reason_code), a 401 (go-api's own workload fault), a
// 5xx and a transport fault are the one named 503, never a 404 a user would read as "no proof".
func TestSSODomainUnmountedAuthServiceIsTheNamed503(t *testing.T) {
	for name, err := range map[string]error{
		"auth-service mux 404 (routes not mounted)": &authprovision.Refused{Status: http.StatusNotFound},
		"401 workload refusal":                      &authprovision.Refused{Status: http.StatusUnauthorized, Reason: "invalid_credentials"},
		"5xx or transport":                          authprovision.ErrUnavailable,
	} {
		f := newDomainFixture(t, true)
		f.fake.err = err
		for op, handler := range f.handlersByOp() {
			response := f.do(handler, uuid.New(), "owner", "", "corp.example.test", domainBodyFor(op))
			// The literal, not the constant: a rename of the wire reason must fail here.
			retryAfter := response.Result().Header.Get("Retry-After")
			if response.Code != http.StatusServiceUnavailable || reasonCodeOf(t, response.Body.Bytes()) != "sso_domain_proof_unavailable" ||
				retryAfter != "5" {
				t.Errorf("%s, %s: %d %s (Retry-After %q), want 503 sso_domain_proof_unavailable with Retry-After 5", op, name,
					response.Code, response.Body, retryAfter)
			}
		}
	}
}

// The routes need the SSO entitlement (the provider routes' 402, byte for byte) before anything is forwarded.
func TestSSODomainRoutesNeedTheSSOEntitlement(t *testing.T) {
	f := newDomainFixture(t, false)
	for op := range domainPatterns {
		request := httptest.NewRequest(http.MethodPost, "/x", nil)
		ctx := policy.WithUser(request.Context(), &policy.User{ID: uuid.New(), OrgID: f.org.String(), Role: "owner"})
		recorder := httptest.NewRecorder()
		if f.h.domainGate(recorder, request.WithContext(ctx)) || recorder.Code != http.StatusPaymentRequired {
			t.Errorf("%s: gate passed or answered %d, want 402", op, recorder.Code)
		}
	}
	if len(f.fake.calls) != 0 {
		t.Fatalf("an unentitled organization reached auth-service %d times", len(f.fake.calls))
	}
	entitled := newDomainFixture(t, true)
	request := httptest.NewRequest(http.MethodPost, "/x", nil)
	ctx := policy.WithUser(request.Context(), &policy.User{ID: uuid.New(), OrgID: entitled.org.String(), Role: "owner"})
	if !entitled.h.domainGate(httptest.NewRecorder(), request.WithContext(ctx)) {
		t.Fatal("an entitled organization is refused by the gate")
	}
}

// A delegated (impersonation) session's bearer is refused by the Guard on the three writes before any forward; the list
// admits it. The rule is the go-api rows' delegated_bearer.
func TestSSODomainDelegatedWritesAreRefusedBeforeAnyForward(t *testing.T) {
	var document struct {
		Rows []map[string]any `json:"rows"`
	}
	if err := json.Unmarshal(authv1.GoAPIEndpointProfiles, &document); err != nil {
		t.Fatal(err)
	}
	delegated := map[string]string{}
	for _, row := range document.Rows {
		method, _ := row["method"].(string)
		route, _ := row["route"].(string)
		value, _ := row["delegated_bearer"].(string)
		delegated[method+" "+route] = value
	}
	auth := &policy.Authenticator{}
	auth.DelegatedRows(func(profile string) bool { return delegated[profile] == "allowed" })
	g := policy.NewGuard(auth, slog.New(slog.DiscardHandler))
	admin := uuid.NewString()
	for op, pattern := range domainPatterns {
		request := httptest.NewRequest(http.MethodPost, "/x", nil)
		request.Pattern = pattern
		recorder := httptest.NewRecorder()
		refused := g.RefuseDelegated(recorder, request, &policy.User{ID: uuid.New(), ImpersonatedBy: &admin})
		wantRefused := op != "list"
		if refused != wantRefused || (wantRefused && recorder.Code != http.StatusForbidden) {
			t.Errorf("%s (row delegated_bearer %q): refused %v (%d), want refused %v", op, delegated[pattern], refused, recorder.Code, wantRefused)
		}
	}
}
