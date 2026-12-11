package authapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/apiservice"
	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/clientaddr"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity/local"
)

// The go-api proxy is the one trusted peer; every other peer is a client.
const (
	proxyPeer  = "10.0.0.1:4000"
	clientPeer = "203.0.113.9:5000"
)

func trustedProxy(t *testing.T, next http.Handler) http.Handler {
	t.Helper()
	trust, err := clientaddr.ParseTrust("10.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	return clientaddr.Middleware(trust)(next)
}

func send(h http.Handler, peer, forwarded, method, path, body string, header map[string]string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.RemoteAddr = peer
	if forwarded != "" {
		request.Header.Set("X-Forwarded-For", forwarded)
	}
	for k, v := range header {
		request.Header.Set(k, v)
	}
	response := httptest.NewRecorder()
	h.ServeHTTP(response, request)
	return response
}

const testRateLimitSecret = "rate-limit-test-signing-secret-0123456789"

func mustLimits(t *testing.T, store httpapi.CounterStore) *Limits {
	t.Helper()
	limits, err := NewLimits(store, testRateLimitSecret)
	if err != nil {
		t.Fatal(err)
	}
	return limits
}

// failingStore answers every count with a store error.
type failingStore struct{}

func (failingStore) Increment(context.Context, httpapi.Hit) (int64, error) {
	return 0, errors.New("valkey down for sentinel-person@example.com")
}
func (failingStore) Peek(context.Context, httpapi.Hit) (int64, error) {
	return 0, errors.New("valkey down")
}
func (failingStore) Backend() string { return "redis" }

// recordingStore counts in memory and keeps every hit it saw.
type recordingStore struct {
	httpapi.CounterStore
	mu   sync.Mutex
	hits []httpapi.Hit
}

func (r *recordingStore) Increment(ctx context.Context, hit httpapi.Hit) (int64, error) {
	r.mu.Lock()
	r.hits = append(r.hits, hit)
	r.mu.Unlock()
	return r.CounterStore.Increment(ctx, hit)
}

func newRecording() *recordingStore {
	return &recordingStore{CounterStore: httpapi.NewMemoryCounters(time.Now)}
}

func noLeak(t *testing.T, name, body string) {
	t.Helper()
	for _, leak := range []string{"auth_svc", "per hour", "per 15", "sentinel", "@", "203.0.113", "10.0.0"} {
		if strings.Contains(body, leak) {
			t.Fatalf("%s 429 names %q: %s", name, leak, body)
		}
	}
}

// assertRateLimited is a refusal of a route go-api also serves: go-api's own
// bytes, no Retry-After.
func assertRateLimited(t *testing.T, name string, response *httptest.ResponseRecorder) {
	t.Helper()
	if response.Code != http.StatusTooManyRequests {
		t.Fatalf("%s = %d, want 429: %s", name, response.Code, response.Body)
	}
	if got := response.Body.String(); got != `{"detail":{"message":"Rate limit exceeded. Please try again later."}}` {
		t.Fatalf("%s 429 body is not go-api's: %s", name, got)
	}
	if response.Header().Get("Retry-After") != "" {
		t.Fatalf("%s 429 carries Retry-After", name)
	}
	noLeak(t, name, response.Body.String())
}

// assertRateLimitedV1 is a refusal of a /v1 route: the service's own envelope.
func assertRateLimitedV1(t *testing.T, name string, response *httptest.ResponseRecorder) {
	t.Helper()
	if response.Code != http.StatusTooManyRequests {
		t.Fatalf("%s = %d, want 429: %s", name, response.Code, response.Body)
	}
	if !strings.Contains(response.Body.String(), `"rate_limited"`) {
		t.Fatalf("%s 429 is not the rate_limited envelope: %s", name, response.Body)
	}
	noLeak(t, name, response.Body.String())
}

func TestTheLimitTableIsPinned(t *testing.T) {
	want := map[string]httpapi.Limit{
		"login ip":          {ID: "auth_svc_login_ip", Count: 20, Window: 15 * time.Minute},
		"login account":     {ID: "auth_svc_login_ip_account", Count: 10, Window: 15 * time.Minute},
		"verify":            {ID: "auth_svc_verify", Count: 10, Window: time.Hour},
		"resend":            {ID: "auth_svc_resend_verification", Count: 3, Window: time.Hour},
		"forgot":            {ID: "auth_svc_forgot_password", Count: 3, Window: time.Hour},
		"resend ip":         {ID: "auth_svc_resend_verification_ip", Count: 20, Window: time.Hour},
		"forgot ip":         {ID: "auth_svc_forgot_password_ip", Count: 20, Window: time.Hour},
		"reset ip":          {ID: "auth_svc_reset_ip", Count: 20, Window: time.Hour},
		"reset token":       {ID: "auth_svc_reset_ip_token", Count: 5, Window: time.Hour},
		"change":            {ID: "auth_svc_change_password", Count: 5, Window: time.Hour},
		"social link":       {ID: "auth_svc_social_link_ip_principal", Count: 10, Window: time.Hour},
		"refresh":           {ID: "auth_svc_refresh", Count: 10, Window: 15 * time.Minute},
		"refresh addr":      {ID: "auth_svc_refresh_addr", Count: 100, Window: 15 * time.Minute},
		"validate":          {ID: "auth_svc_validate", Count: httpapi.ValidateLimitCount, Window: httpapi.ValidateLimitWindow},
		"switch org":        {ID: "auth_svc_switch_org", Count: 30, Window: 15 * time.Minute},
		"sso domain verify": {ID: "auth_svc_sso_domain_verify", Count: 10, Window: time.Hour},
	}
	got := map[string]httpapi.Limit{
		"login ip": loginIPLimit, "login account": loginAccountLimit, "verify": verifyLimit, "resend": resendLimit,
		"forgot": forgotLimit, "resend ip": resendIPLimit, "forgot ip": forgotIPLimit, "reset ip": resetIPLimit, "reset token": resetTokenLimit,
		"change": changePasswordLimit, "social link": socialLinkLimit, "refresh": refreshLimit, "refresh addr": refreshAddrLimit, "validate": validateLimit,
		"switch org": switchOrgLimit, "sso domain verify": ssoDomainVerifyLimit,
	}
	for name, limit := range want {
		if got[name] != limit {
			t.Errorf("%s limit = %+v, want %+v", name, got[name], limit)
		}
		if !strings.HasPrefix(limit.ID, "auth_svc_") {
			t.Errorf("%s id %q is outside the auth_svc_ ACL prefix", name, limit.ID)
		}
	}
}

func TestLimitIDsListEveryLimiter(t *testing.T) {
	got := LimitIDs()
	if len(got) != 17 {
		t.Fatalf("%d ids, want the table's 17", len(got))
	}
	if !slices.Contains(got, registerIPLimit.ID) {
		t.Fatalf("LimitIDs lacks the register limiter %q", registerIPLimit.ID)
	}
	seen := map[string]bool{}
	for _, id := range got {
		if seen[id] || !strings.HasPrefix(id, "auth_svc_") {
			t.Errorf("id %q is duplicated or outside the auth_svc_ prefix", id)
		}
		seen[id] = true
	}
}

func TestLimitedRoutesRefuseToBuildWithoutACounterStore(t *testing.T) {
	f := newCompatFixture(t)
	deps := CompatDeps{Sessions: f.sessions, Users: f.users, Issuer: f.issuer, Projector: f.projector,
		AppendAudit: func(context.Context, audit.AuditEvent) error { return nil },
		Login:       &LoginConfig{Users: f.loginUsers, Attempts: f.attempts, LockoutKey: contracts.NewSecretString(testLockoutKey)}}
	if _, err := CompatRoutes(deps); !errors.Is(err, errNoLimits) {
		t.Fatalf("login without counters: %v", err)
	}
	deps.Login = nil
	if _, err := CompatRoutes(deps); !errors.Is(err, errNoLimits) {
		t.Fatalf("refresh without counters: %v", err)
	}
	if _, err := CredentialRoutes(CredentialDeps{Flows: &local.Flows{}, Sessions: f.sessions, Users: f.users, Issuer: f.issuer, Actors: &fakeActors{}}); !errors.Is(err, errNoLimits) {
		t.Fatalf("credentials without counters: %v", err)
	}
	if _, err := SocialLinkRoutes(SocialLinkDeps{Sessions: f.sessions, Users: f.users, Issuer: f.issuer, Social: &fakeLinkDomain{}}); !errors.Is(err, errNoLimits) {
		t.Fatalf("social link without counters: %v", err)
	}
}

func TestLoginLimitsPerClientAddressAndPerAccount(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	login := func(peer, forwarded, email string) *httptest.ResponseRecorder {
		return send(h, peer, forwarded, http.MethodPost, PatternCompatLogin, loginBody(email, "wrong password", ""), nil)
	}
	for i := 0; i < 10; i++ {
		if r := login(clientPeer, "", compatEmail); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	assertRateLimited(t, "11th attempt, one address and account", login(clientPeer, "", compatEmail))
	assertRateLimited(t, "same account, case and space variant", login(clientPeer, "", " Alice@Example.com "))
	if r := login(clientPeer, "", "other@example.com"); r.Code != http.StatusUnauthorized {
		t.Fatalf("another account from the same address = %d, want 401", r.Code)
	}
	if r := login("198.51.100.7:5000", "", compatEmail); r.Code != http.StatusUnauthorized {
		t.Fatalf("the same account from another address = %d, want 401", r.Code)
	}
	for i := 0; i < 20; i++ {
		_ = login("198.51.100.8:5000", "", "person"+string(rune('a'+i%26))+"@example.com")
	}
	assertRateLimited(t, "21st attempt from one address", login("198.51.100.8:5000", "", "fresh@example.com"))
}

// A refused body is charged to the address (never the account) before its
// audit row: the burst is limited, and the account budget is untouched.
func TestMalformedLoginBodiesAreChargedToTheAddressOnly(t *testing.T) {
	f := newCompatFixture(t)
	for i := 0; i < 10; i++ {
		if r := f.do(http.MethodPost, PatternCompatLogin, `{"email":"not an address","password":"x"}`, nil); r.Code != http.StatusUnprocessableEntity {
			t.Fatalf("malformed login = %d", r.Code)
		}
	}
	if r := f.do(http.MethodPost, PatternCompatLogin, loginBody(compatEmail, "wrong password", ""), nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("valid body after refused ones within the budget = %d, want 401", r.Code)
	}
}

func TestAForwardedAddressIsBelievedOnlyFromTheTrustedPeer(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	attempt := func(peer, forwarded string, i int) *httptest.ResponseRecorder {
		email := "user" + string(rune('a'+i%26)) + string(rune('a'+i/26)) + "@example.com"
		return send(h, peer, forwarded, http.MethodPost, PatternCompatLogin, loginBody(email, "wrong password", ""), nil)
	}
	// An untrusted peer cannot pick its bucket: a new spoofed address on each
	// request still counts against the peer's own address.
	for i := 0; i < 20; i++ {
		attempt(clientPeer, "192.0.2."+string(rune('1'+i%9)), i)
	}
	assertRateLimited(t, "spoofed forwarded address from an untrusted peer", attempt(clientPeer, "192.0.2.200", 30))
	// Behind the trusted go-api peer, the forwarded client is the key, so
	// the proxy's own address never becomes one bucket for every user.
	for i := 0; i < 20; i++ {
		attempt(proxyPeer, "198.51.100.50", i)
	}
	assertRateLimited(t, "the 21st request of one forwarded client", attempt(proxyPeer, "198.51.100.50", 31))
	if r := attempt(proxyPeer, "198.51.100.51", 32); r.Code != http.StatusUnauthorized {
		t.Fatalf("another client behind the same proxy = %d, want 401: the proxy address is not the key", r.Code)
	}
}

func TestTwoReplicasShareOneLoginBudget(t *testing.T) {
	first := newCompatFixture(t)
	second := newCompatFixture(t)
	second.counters = first.counters
	second.buildCompat()
	replicas := []*compatFixture{first, second}
	for i := 0; i < 10; i++ {
		if r := replicas[i%2].do(http.MethodPost, PatternCompatLogin, loginBody(compatEmail, "wrong password", ""), nil); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	for i, replica := range replicas {
		assertRateLimited(t, "replica "+string(rune('1'+i)), replica.do(http.MethodPost, PatternCompatLogin, loginBody(compatEmail, "wrong password", ""), nil))
	}
}

func TestResetPasswordLimitsPerClientAddressAndPerLinkSecret(t *testing.T) {
	c := newCredFixture(t)
	h := trustedProxy(t, c.routes)
	reset := func(peer, token string) *httptest.ResponseRecorder {
		return send(h, peer, "", http.MethodPost, PatternResetPassword, `{"token":"`+token+`","new_password":"another-password-1"}`, nil)
	}
	for i := 0; i < 5; i++ {
		if r := reset(clientPeer, "same-link-secret"); r.Code != http.StatusBadRequest {
			t.Fatalf("reset %d = %d, want 400", i+1, r.Code)
		}
	}
	assertRateLimited(t, "6th reset of one link secret", reset(clientPeer, "same-link-secret"))
	if r := reset("198.51.100.7:5000", "same-link-secret"); r.Code != http.StatusBadRequest {
		t.Fatalf("the same secret from another address = %d, want 400", r.Code)
	}
	for i := 0; i < 14; i++ {
		reset(clientPeer, "link-secret-"+string(rune('a'+i)))
	}
	assertRateLimited(t, "21st reset from one address", reset(clientPeer, "link-secret-z"))
	for i := 0; i < 8; i++ {
		if r := send(h, "198.51.100.9:5000", "", http.MethodPost, PatternResetPassword, `{"token":"x","new_password":"short"}`, nil); r.Code != http.StatusUnprocessableEntity {
			t.Fatalf("malformed reset = %d", r.Code)
		}
	}
}

func TestSocialLinkAndUnlinkShareOneBudgetPerAddressAndPrincipal(t *testing.T) {
	f, _ := linkFixture(t)
	h := trustedProxy(t, f.server)
	header := f.bearer(f.grant())
	for i := 0; i < 10; i++ {
		path := PatternSocialLink
		method := http.MethodPost
		body := linkBody
		if i%2 == 1 {
			method, path, body = http.MethodDelete, "/v1/identities/social/"+uuid.NewString(), ""
		}
		if r := send(h, clientPeer, "", method, path, body, header); r.Code == http.StatusTooManyRequests {
			t.Fatalf("request %d was limited early", i+1)
		}
	}
	assertRateLimitedV1(t, "11th link call", send(h, clientPeer, "", http.MethodPost, PatternSocialLink, linkBody, header))
	assertRateLimitedV1(t, "11th call on a fresh unlink id", send(h, clientPeer, "", http.MethodDelete, "/v1/identities/social/"+uuid.NewString(), "", header))
	if r := send(h, "198.51.100.7:5000", "", http.MethodPost, PatternSocialLink, linkBody, header); r.Code == http.StatusTooManyRequests {
		t.Fatal("another address was limited by the first one's budget")
	}
}

func TestAStoreErrorRefusesEveryLimitedRouteAndCountsItWithoutValues(t *testing.T) {
	compat := newCompatFixture(t)
	compat.counters = failingStore{}
	compat.buildCompat()
	cred := newCredFixtureWith(t, failingStore{})
	link, _ := linkFixtureWith(t, failingStore{})
	calls := map[string]*httptest.ResponseRecorder{
		"login":   compat.do(http.MethodPost, PatternCompatLogin, loginBody(compatEmail, "wrong password", ""), nil),
		"refresh": compat.do(http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+credential()+`"}`, nil),
		"verify":  cred.call(http.MethodGet, PatternVerifyEmail+"?token=sentinel-token", "", nil),
		"resend":  cred.call(http.MethodPost, PatternResendVerification, `{"email":"sentinel-person@example.com"}`, nil),
		"forgot":  cred.call(http.MethodPost, PatternForgotPassword, `{"email":"sentinel-person@example.com"}`, nil),
		"reset":   cred.call(http.MethodPost, PatternResetPassword, `{"token":"sentinel-token","new_password":"another-password-1"}`, nil),
		"change":  cred.call(http.MethodPost, PatternChangePassword, `{"current_password":"a-password-1","new_password":"Brand-new-pass-77!"}`, cred.bearer(cred.grant())),
		"link":    link.do(http.MethodPost, PatternSocialLink, linkBody, link.bearer(link.grant())),
	}
	for name, response := range calls {
		if response.Code != http.StatusInternalServerError {
			t.Errorf("%s with the store down = %d, want a closed 500", name, response.Code)
		}
		if strings.Contains(response.Body.String(), "sentinel") {
			t.Errorf("%s 500 names the request: %s", name, response.Body)
		}
	}
	if compat.attempts.failures != 0 {
		t.Error("the login handler ran with the store down")
	}
	var metrics bytes.Buffer
	if err := httpapi.RateLimitStoreErrors.WritePrometheus(&metrics); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"auth_svc_login_ip", "auth_svc_verify", "auth_svc_resend_verification", "auth_svc_forgot_password", "auth_svc_reset_ip", "auth_svc_change_password", "auth_svc_social_link_ip_principal"} {
		if !strings.Contains(metrics.String(), `limit="`+id+`"`) {
			t.Errorf("no store-error series for %s", id)
		}
	}
	for _, leak := range []string{"sentinel", "@", "203.0.113", "valkey"} {
		if strings.Contains(metrics.String(), leak) {
			t.Errorf("the store-error metric carries %q", leak)
		}
	}
}

func TestNoCounterKeyHoldsAnEmailALinkSecretOrAPrincipal(t *testing.T) {
	store := newRecording()
	compat := newCompatFixture(t)
	compat.counters = store
	compat.buildCompat()
	cred := newCredFixtureWith(t, store)
	link, _ := linkFixtureWith(t, store)
	const email, secret = "Sentinel.Person@Example.com", "sentinel-link-secret-4711"
	compat.do(http.MethodPost, PatternCompatLogin, loginBody(email, "wrong password", ""), nil)
	cred.call(http.MethodGet, PatternVerifyEmail+"?token="+secret, "", nil)
	cred.call(http.MethodPost, PatternResendVerification, `{"email":"`+email+`"}`, nil)
	cred.call(http.MethodPost, PatternForgotPassword, `{"email":"`+email+`"}`, nil)
	cred.call(http.MethodPost, PatternResetPassword, `{"token":"`+secret+`","new_password":"another-password-1"}`, nil)
	cred.call(http.MethodPost, PatternChangePassword, `{"current_password":"a-password-1","new_password":"Brand-new-pass-77!"}`, cred.bearer(cred.grant()))
	link.do(http.MethodPost, PatternSocialLink, linkBody, link.bearer(link.grant()))
	if len(store.hits) < 9 {
		t.Fatalf("only %d hits recorded: a route did not count", len(store.hits))
	}
	principals := []string{cred.principal.String(), link.principal.String(), compat.principal.String()}
	for _, hit := range store.hits {
		for _, text := range []string{hit.Key, hit.Path, hit.Limit.ID} {
			lower := strings.ToLower(text)
			for _, sentinel := range append([]string{"sentinel", "example.com", "@", secret}, principals...) {
				if strings.Contains(lower, strings.ToLower(sentinel)) {
					t.Errorf("limit %s: counter scope %q holds %q", hit.Limit.ID, text, sentinel)
				}
			}
		}
	}
}

// The derivation, pinned by vectors computed outside this package: HKDF-SHA256
// (empty salt, info dev-health/auth-service/ratelimit-key/v1) of the signing
// secret, then HMAC-SHA256 of domain, a zero byte and the value, cut to 128
// bits. A change to the info string, the salt, the domain framing or the cut
// moves every bucket and fails here.
func TestTheDigestDerivationIsPinned(t *testing.T) {
	limits := mustLimits(t, httpapi.NewMemoryCounters(nil))
	if got := hex.EncodeToString(limits.key); got != "700764053683047808a60fe857857ef78898fddd8e781c25f281363770d34ad7" {
		t.Fatalf("derived key = %s", got)
	}
	for _, tc := range []struct{ domain, value, want string }{
		{"email", "alice@example.com", "941c792325217e1be5602103d8d5cbd8"},
		{"link-secret", "alice@example.com", "e7a9c0b98c9fc070539a55c7207b27ca"},
		{"principal", "3f2b8c1e-0000-4000-8000-000000000001", "83a689039a013268ef5d3eade3494f7f"},
	} {
		if got := limits.digest(tc.domain, tc.value); got != tc.want {
			t.Errorf("digest(%s, %s) = %s, want %s", tc.domain, tc.value, got, tc.want)
		}
	}
}

func TestTheDigestOfOneIdentifierDiffersPerSecretAndPerDomain(t *testing.T) {
	store := httpapi.NewMemoryCounters(nil)
	first, err := NewLimits(store, testRateLimitSecret)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewLimits(store, "another-signing-secret-0123456789-abcdef")
	if err != nil {
		t.Fatal(err)
	}
	const email = "alice@example.com"
	if first.digest("email", email) == second.digest("email", email) {
		t.Fatal("one e-mail digests alike under two secrets: the key is not the secret's")
	}
	if first.digest("email", email) == first.digest("link-secret", email) {
		t.Fatal("an e-mail and a link secret of one value share a digest")
	}
	if got := first.digest("email", email); len(got) != 32 {
		t.Fatalf("digest %q is %d hex characters, want 32 (128 bits)", got, len(got))
	}
	if strings.Contains(hex.EncodeToString(first.key), testRateLimitSecret) || string(first.key) == testRateLimitSecret {
		t.Fatal("the derived key is the secret")
	}
}

func TestLimitsRefuseABadStoreOrSecret(t *testing.T) {
	if _, err := NewLimits(nil, testRateLimitSecret); err == nil {
		t.Error("limits without a store")
	}
	if _, err := NewLimits(httpapi.NewMemoryCounters(nil), "too-short"); err == nil {
		t.Error("limits under a short secret")
	}
}

// The verify route reads the link secret only; a caller-chosen e-mail in the
// query must not open a fresh budget (round 1, P1).
func TestVerifyIsOneBudgetPerAddressWhateverTheQueryEmail(t *testing.T) {
	c := newCredFixture(t)
	h := trustedProxy(t, c.routes)
	for i := 0; i < 10; i++ {
		email := "variant" + string(rune('a'+i)) + "@example.com"
		if r := send(h, clientPeer, "", http.MethodGet, PatternVerifyEmail+"?token=x&email="+email, "", nil); r.Code != http.StatusBadRequest {
			t.Fatalf("verify %d = %d, want 400", i+1, r.Code)
		}
	}
	assertRateLimited(t, "11th verify with a new query e-mail", send(h, clientPeer, "", http.MethodGet, PatternVerifyEmail+"?token=x&email=fresh@example.com", "", nil))
	assertRateLimited(t, "11th verify with none", send(h, clientPeer, "", http.MethodGet, PatternVerifyEmail+"?token=y", "", nil))
	if r := send(h, "198.51.100.7:5000", "", http.MethodGet, PatternVerifyEmail+"?token=x", "", nil); r.Code != http.StatusBadRequest {
		t.Fatalf("another address = %d, want 400", r.Code)
	}
}

// A link or unlink that fails validation costs nothing (round 1, P1).
func TestRefusedSocialLinkRequestsCostNoAllowance(t *testing.T) {
	f, _ := linkFixture(t)
	h := trustedProxy(t, f.server)
	header := f.bearer(f.grant())
	for i := 0; i < 15; i++ {
		if r := send(h, clientPeer, "", http.MethodPost, PatternSocialLink, `{}`, header); r.Code != http.StatusUnprocessableEntity {
			t.Fatalf("empty link body = %d, want 422", r.Code)
		}
		if r := send(h, clientPeer, "", http.MethodDelete, "/v1/identities/social/not-a-uuid", "", header); r.Code != http.StatusNotFound {
			t.Fatalf("unlink of a non-id = %d, want 404", r.Code)
		}
	}
	if r := send(h, clientPeer, "", http.MethodPost, PatternSocialLink, linkBody, header); r.Code == http.StatusTooManyRequests {
		t.Fatalf("a valid link after 30 refused requests was limited: %s", r.Body)
	}
}

// One client address cannot start mail to more mailboxes than the cap, however
// many different e-mails it names (acp, after round 1).
func TestMailRoutesCapTheMailOneAddressCanStart(t *testing.T) {
	for _, route := range []struct{ name, path string }{{"resend", PatternResendVerification}, {"forgot", PatternForgotPassword}} {
		c := newCredFixture(t)
		h := trustedProxy(t, c.routes)
		spray := func(peer string, i int) *httptest.ResponseRecorder {
			return send(h, peer, "", http.MethodPost, route.path, `{"email":"person`+strings.Repeat("x", i)+`@example.com"}`, nil)
		}
		for i := 1; i <= 20; i++ {
			if r := spray(clientPeer, i); r.Code != http.StatusOK {
				t.Fatalf("%s: e-mail %d = %d, want 200", route.name, i, r.Code)
			}
		}
		for i := 21; i <= 25; i++ {
			assertRateLimited(t, route.name+" e-mail "+string(rune('0'+i%10)), spray(clientPeer, i))
		}
		if r := spray("198.51.100.7:5000", 1); r.Code != http.StatusOK {
			t.Fatalf("%s: another address = %d, want 200", route.name, r.Code)
		}
	}
}

// The cap cannot be dodged by rotating inside one IPv6 /64, or by naming a
// forwarded address from a peer that is not the trusted proxy.
func TestTheAddressKeyHoldsAgainstRotationAndSpoofing(t *testing.T) {
	t.Parallel()
	c := newCredFixture(t)
	h := trustedProxy(t, c.routes)
	forgot := func(peer, forwarded string, i int) *httptest.ResponseRecorder {
		return send(h, peer, forwarded, http.MethodPost, PatternForgotPassword, `{"email":"rot`+strings.Repeat("y", i)+`@example.com"}`, nil)
	}
	for i := 1; i <= 20; i++ {
		forgot("[2001:db8:1:2::"+string(rune('a'+i%6))+strings.Repeat("1", i%3)+"]:5000", "", i)
	}
	assertRateLimited(t, "21st request, rotating inside one /64", forgot("[2001:db8:1:2:ffff:ffff:ffff:1]:5000", "", 21))
	if r := forgot("[2001:db8:1:3::1]:5000", "", 22); r.Code != http.StatusOK {
		t.Fatalf("another /64 = %d, want 200", r.Code)
	}
	for i := 1; i <= 20; i++ {
		forgot(clientPeer, "192.0.2."+strings.Repeat("1", i%3+1), i+100)
	}
	assertRateLimited(t, "21st request with a new spoofed forwarded address each time", forgot(clientPeer, "192.0.2.250", 130))
}

// Every spelling of one mailbox lands in one bucket: NFC against NFD local part,
// case, display-name form, surrounding space.
func TestEverySpellingOfOneMailboxSharesOneBucket(t *testing.T) {
	c := newCredFixture(t)
	h := trustedProxy(t, c.routes)
	spellings := []string{"josé@example.com", "jose\u0301@example.com", "JOSÉ@EXAMPLE.COM", "José <josé@Example.com>", " josé@example.com "}
	for i, email := range spellings[:3] {
		if r := send(h, clientPeer, "", http.MethodPost, PatternForgotPassword, `{"email":"`+email+`"}`, nil); r.Code != http.StatusOK {
			t.Fatalf("spelling %d = %d, want 200: %s", i+1, r.Code, r.Body)
		}
	}
	for i, email := range spellings[3:] {
		assertRateLimited(t, "spelling "+string(rune('4'+i)), send(h, clientPeer, "", http.MethodPost, PatternForgotPassword, `{"email":"`+email+`"}`, nil))
	}
}

// A route go-api also serves answers go-api's refusal byte for byte and header
// for header (apiservice.WriteError, the writer the api mounts); a /v1 route
// answers the service's own envelope.
func TestRefusalsMatchGoAPIOnTheSharedRoutes(t *testing.T) {
	for _, code := range []httpapi.Code{httpapi.CodeRateLimited, httpapi.CodeInternal} {
		want := httptest.NewRecorder()
		apiservice.WriteError(want, httptest.NewRequest(http.MethodPost, PatternCompatLogin, nil), code)
		got := httptest.NewRecorder()
		goAPIRefusal(got, httptest.NewRequest(http.MethodPost, PatternCompatLogin, nil), code)
		if got.Code != want.Code || got.Body.String() != want.Body.String() {
			t.Errorf("%s: status %d body %q, go-api answers %d %q", code, got.Code, got.Body, want.Code, want.Body)
		}
		if !reflect.DeepEqual(got.Header(), want.Header()) {
			t.Errorf("%s: headers %v, go-api sends %v", code, got.Header(), want.Header())
		}
	}
}

// Every shared route answers its refusal in go-api's shape, through the real
// handler: login, resend, forgot, reset, change-password and verify.
func TestEverySharedRouteRefusesInGoAPIShape(t *testing.T) {
	compat := newCompatFixture(t)
	compat.counters = failingStore{}
	compat.buildCompat()
	cred := newCredFixtureWith(t, failingStore{})
	for name, response := range map[string]*httptest.ResponseRecorder{
		"login":  compat.do(http.MethodPost, PatternCompatLogin, loginBody(compatEmail, "wrong password", ""), nil),
		"verify": cred.call(http.MethodGet, PatternVerifyEmail+"?token=x", "", nil),
		"resend": cred.call(http.MethodPost, PatternResendVerification, `{"email":"a@example.com"}`, nil),
		"forgot": cred.call(http.MethodPost, PatternForgotPassword, `{"email":"a@example.com"}`, nil),
		"reset":  cred.call(http.MethodPost, PatternResetPassword, `{"token":"x","new_password":"another-password-1"}`, nil),
		"change": cred.call(http.MethodPost, PatternChangePassword, `{"current_password":"a-password-1","new_password":"Brand-new-pass-77!"}`, cred.bearer(cred.grant())),
	} {
		if response.Code != http.StatusInternalServerError || response.Body.String() != `{"detail":"Internal Server Error"}` ||
			response.Header().Get(policy.UnhandledErrorHeader) != "1" || response.Header().Get("Content-Type") != "application/json" {
			t.Errorf("%s with the store down: %d %q %v", name, response.Code, response.Body, response.Header())
		}
	}
	link, _ := linkFixtureWith(t, failingStore{})
	response := link.do(http.MethodPost, PatternSocialLink, linkBody, link.bearer(link.grant()))
	if response.Code != http.StatusInternalServerError || !strings.Contains(response.Body.String(), `"internal_error"`) {
		t.Errorf("link with the store down answers %d %q, want the service envelope", response.Code, response.Body)
	}
}

// The counter scopes are a closed, pinned set with neutral codes: no code
// names or abbreviates its route, and a route outside the set is refused with
// the generic 500 and counts nothing.
func TestCounterScopesAreAClosedSetOfNeutralCodes(t *testing.T) {
	want := map[string]string{oauthAuthorizeScope: "s05", oauthDecideScope: "s06", PatternCompatLogin: "s01", PatternResetPassword: "s02", socialLinkRoute: "s03", PatternCompatRefresh: "s04", PatternCompatValidate: "s07", PatternCompatSwitchOrg: "s08", PatternSSODomainVerify: "s09"}
	if !reflect.DeepEqual(scopeCodes, want) {
		t.Fatalf("scope codes %v, pinned %v", scopeCodes, want)
	}
	seen := map[string]bool{}
	for route, code := range scopeCodes {
		if seen[code] {
			t.Errorf("code %q is not unique", code)
		}
		seen[code] = true
		if len(code) != 3 || code[0] != 's' || strings.Trim(code[1:], "0123456789") != "" {
			t.Errorf("code %q for %q is not neutral", code, route)
		}
	}
	store := newRecording()
	compat := newCompatFixture(t)
	compat.counters = store
	compat.buildCompat()
	compat.do(http.MethodPost, PatternCompatLogin, loginBody(compatEmail, "wrong password", ""), nil)
	if len(store.hits) == 0 {
		t.Fatal("the login counted nothing")
	}
	for _, hit := range store.hits {
		if hit.Path != "s01" {
			t.Errorf("hit path %q is not a scope code", hit.Path)
		}
	}
	rec := httptest.NewRecorder()
	if admit(rec, httptest.NewRequest(http.MethodPost, "/unknown", nil), goAPIRefusal, "/unknown") {
		t.Fatal("an unknown scope was admitted")
	}
	if rec.Code != http.StatusInternalServerError || rec.Body.String() != `{"detail":"Internal Server Error"}` {
		t.Fatalf("unknown scope = %d %q", rec.Code, rec.Body)
	}
}

func TestGoAPIRefusalBodiesAndContentType(t *testing.T) {
	for code, want := range map[httpapi.Code]struct {
		status int
		body   string
	}{
		httpapi.CodeRateLimited: {http.StatusTooManyRequests, `{"detail":{"message":"Rate limit exceeded. Please try again later."}}`},
		httpapi.CodeInternal:    {http.StatusInternalServerError, `{"detail":"Internal Server Error"}`},
	} {
		rec := httptest.NewRecorder()
		goAPIRefusal(rec, httptest.NewRequest(http.MethodPost, PatternCompatLogin, nil), code)
		if rec.Code != want.status || rec.Body.String() != want.body || rec.Header().Get("Content-Type") != "application/json" {
			t.Errorf("%s: %d %q %v", code, rec.Code, rec.Body, rec.Header())
		}
	}
}

var refreshCredentials atomic.Uint64

// nextCredential is a credential no earlier call returned, so the per-credential budget never refuses it.
func nextCredential() string {
	return "dhr1_fresh_" + strconv.FormatUint(refreshCredentials.Add(1), 10)
}

// refreshAttempt sends a fresh credential each time: it exercises the per-address ceiling, never the per-credential
// budget.
func refreshAttempt(h http.Handler, peer, forwarded string) *httptest.ResponseRecorder {
	return send(h, peer, forwarded, http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+nextCredential()+`"}`, nil)
}

func refreshWith(h http.Handler, peer, token string) *httptest.ResponseRecorder {
	return send(h, peer, "", http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+token+`"}`, nil)
}

// assertRefreshRateLimited is assertRateLimited for the refresh route: go-api's bytes, and Retry-After the
// refresh window in seconds (CHAOS-8441).
func assertRefreshRateLimited(t *testing.T, name string, response *httptest.ResponseRecorder) {
	t.Helper()
	if response.Code != http.StatusTooManyRequests {
		t.Fatalf("%s = %d, want 429: %s", name, response.Code, response.Body)
	}
	if got := response.Body.String(); got != `{"detail":{"message":"Rate limit exceeded. Please try again later."}}` {
		t.Fatalf("%s 429 body is not go-api's: %s", name, got)
	}
	if got := response.Header().Get("Retry-After"); got != "900" {
		t.Fatalf("%s 429 Retry-After = %q, want 900", name, got)
	}
	noLeak(t, name, response.Body.String())
}

func sha256Hex(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// addrCeiling is the per-address refresh ceiling.
const addrCeiling = 100

func TestCompatRefreshLimitsPerCredential(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	a, b := nextCredential(), nextCredential()
	for i := 0; i < 10; i++ {
		if r := refreshWith(h, clientPeer, a); r.Code != http.StatusUnauthorized {
			t.Fatalf("credential A attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	if r := refreshWith(h, clientPeer, b); r.Code != http.StatusUnauthorized {
		t.Fatalf("credential B from the same address after A's 10 = %d, want 401 (its own budget)", r.Code)
	}
	assertRefreshRateLimited(t, "credential A 11th", refreshWith(h, clientPeer, a))
	assertRefreshRateLimited(t, "credential A from another address", refreshWith(h, "198.51.100.7:5000", a))
}

// Nothing another caller sends selects a victim's bucket: forged forwarding values from an untrusted peer, and
// forwarded values naming the victim's address through the trusted proxy, spend only the attacker's credentials.
func TestCompatRefreshAnotherCallerCannotDrainAVictimsCredential(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	victim := nextCredential()
	for i := 0; i < 10; i++ {
		refreshAttempt(h, "198.51.100.66:5000", "192.0.2.10")
		refreshAttempt(h, proxyPeer, "192.0.2.10")
	}
	if r := send(h, proxyPeer, "192.0.2.10", http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+victim+`"}`, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("the victim's credential after 20 attacker refreshes = %d, want 401 (not limited)", r.Code)
	}
}

func TestCompatRefreshRetryAfterOnlyOnTheRefreshRoute(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	for i := 0; i < addrCeiling; i++ {
		if r := refreshAttempt(h, clientPeer, ""); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	assertRefreshRateLimited(t, "the ceiling's refusal", refreshAttempt(h, clientPeer, ""))
	login := func(i int) *httptest.ResponseRecorder {
		return send(h, clientPeer, "", http.MethodPost, PatternCompatLogin, loginBody("user"+strconv.Itoa(i)+"@example.com", "wrong password", ""), nil)
	}
	for i := 0; i < 20; i++ {
		login(i)
	}
	assertRateLimited(t, "login 21st", login(99))
}

// The counter keys and every log line at debug level carry neither the credential nor any hash of it.
func TestCompatRefreshKeysAndLogsCarryNoCredential(t *testing.T) {
	f := newCompatFixture(t)
	store := newRecording()
	f.counters = store
	f.buildCompat()
	var global bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&global, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	h := trustedProxy(t, f.server)
	token, other := nextCredential(), nextCredential()
	for i := 0; i < 11; i++ {
		refreshWith(h, clientPeer, token)
	}
	refreshWith(h, clientPeer, other)
	keys := map[string]bool{}
	for _, hit := range store.hits {
		if hit.Limit.ID == refreshLimit.ID {
			keys[hit.Key] = true
		}
	}
	if len(keys) != 2 {
		t.Fatalf("%d per-credential keys for two credentials, want 2", len(keys))
	}
	sum := sha256Hex(token)
	forbidden := []string{token, other, sum, sum[:32]}
	for key := range keys {
		forbidden = append(forbidden, key)
	}
	for key := range keys {
		for _, text := range []string{token, other, sum} {
			if strings.Contains(key, text) {
				t.Fatalf("counter key %q carries %q", key, text)
			}
		}
	}
	logs := f.logs.String() + global.String()
	for _, text := range forbidden {
		if strings.Contains(logs, text) {
			t.Fatalf("a log line carries %q:\n%s", text, logs)
		}
	}
}

func TestCompatRefreshLimitsPerClientAddress(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	for i := 0; i < addrCeiling; i++ {
		if r := refreshAttempt(h, clientPeer, ""); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	assertRefreshRateLimited(t, "101st refresh from one address", refreshAttempt(h, clientPeer, ""))
	if r := refreshAttempt(h, "198.51.100.7:5000", ""); r.Code != http.StatusUnauthorized {
		t.Fatalf("another address = %d, want 401", r.Code)
	}
	// An untrusted peer cannot pick its bucket; behind the trusted proxy the forwarded client is the key.
	assertRefreshRateLimited(t, "spoofed forwarded address from an untrusted peer", refreshAttempt(h, clientPeer, "192.0.2.200"))
	for i := 0; i < addrCeiling; i++ {
		refreshAttempt(h, proxyPeer, "198.51.100.50")
	}
	assertRefreshRateLimited(t, "101st refresh of one forwarded client", refreshAttempt(h, proxyPeer, "198.51.100.50"))
	if r := refreshAttempt(h, proxyPeer, "198.51.100.51"); r.Code != http.StatusUnauthorized {
		t.Fatalf("another client behind the proxy = %d, want 401", r.Code)
	}
}

func TestCompatRefreshKeysAnIPv6ClientByItsSlash64(t *testing.T) {
	f := newCompatFixture(t)
	h := trustedProxy(t, f.server)
	for i := 0; i < addrCeiling; i++ {
		refreshAttempt(h, "[2001:db8:1:2::"+strconv.FormatInt(int64(i+1), 16)+"]:5000", "")
	}
	assertRefreshRateLimited(t, "another address inside the same /64", refreshAttempt(h, "[2001:db8:1:2:ffff::9]:5000", ""))
	if r := refreshAttempt(h, "[2001:db8:1:3::1]:5000", ""); r.Code != http.StatusUnauthorized {
		t.Fatalf("a different /64 = %d, want 401", r.Code)
	}
}

func TestMalformedRefreshBodiesCostNoAllowance(t *testing.T) {
	f := newCompatFixture(t)
	for i := 0; i < 30; i++ {
		if r := f.do(http.MethodPost, PatternCompatRefresh, `{}`, nil); r.Code != http.StatusUnprocessableEntity {
			t.Fatalf("malformed refresh = %d", r.Code)
		}
	}
	if r := f.do(http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+credential()+`"}`, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("valid body after refused ones = %d, want 401", r.Code)
	}
}

func TestTwoReplicasShareOneRefreshBudget(t *testing.T) {
	first := newCompatFixture(t)
	second := newCompatFixture(t)
	second.counters = first.counters
	second.buildCompat()
	replicas := []*compatFixture{first, second}
	for i := 0; i < 10; i++ {
		if r := replicas[i%2].do(http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+credential()+`"}`, nil); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	for i, replica := range replicas {
		assertRefreshRateLimited(t, "replica "+string(rune('1'+i)), replica.do(http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+credential()+`"}`, nil))
	}
}

func TestCompatRefreshCountsUnderItsOwnAuthSvcIDWithoutTheAddressInTheID(t *testing.T) {
	f := newCompatFixture(t)
	store := newRecording()
	f.counters = store
	f.buildCompat()
	refreshAttempt(trustedProxy(t, f.server), clientPeer, "")
	if len(store.hits) != 2 {
		t.Fatalf("%d hits, want 2", len(store.hits))
	}
	for i, want := range []httpapi.Limit{
		{ID: "auth_svc_refresh", Count: 10, Window: 15 * time.Minute},
		{ID: "auth_svc_refresh_addr", Count: 100, Window: 15 * time.Minute},
	} {
		hit := store.hits[i]
		if hit.Limit != want {
			t.Fatalf("hit %d limit = %+v, want %+v", i, hit.Limit, want)
		}
		if hit.Path != "s04" {
			t.Fatalf("hit %d scope = %q, want the neutral code s04", i, hit.Path)
		}
		if strings.Contains(hit.Key, "203.0.113") != (i == 1) {
			t.Fatalf("hit %d key %q: the address belongs to the ceiling's key only", i, hit.Key)
		}
	}
}

func TestCompatRefreshFailsClosedWhenTheStoreFails(t *testing.T) {
	f := newCompatFixture(t)
	f.counters = failingStore{}
	f.buildCompat()
	r := f.do(http.MethodPost, PatternCompatRefresh, `{"refresh_token":"`+credential()+`"}`, nil)
	if r.Code != http.StatusInternalServerError || r.Body.String() != `{"detail":"Internal Server Error"}` {
		t.Fatalf("refresh with the store down = %d %s, want go-api's closed 500", r.Code, r.Body)
	}
	if strings.Contains(r.Body.String(), "sentinel") {
		t.Fatalf("500 names the request: %s", r.Body)
	}
}

func TestCompatRoutesRefuseToBuildWithoutLimitsEvenWithoutLogin(t *testing.T) {
	f := newCompatFixture(t)
	_, err := CompatRoutes(CompatDeps{
		Sessions: f.sessions, Users: f.users, Issuer: f.issuer, Projector: f.projector,
		AppendAudit: func(context.Context, audit.AuditEvent) error { return nil },
	})
	if err == nil {
		t.Fatal("the refresh route built without the shared limits")
	}
}

func TestCompatRefreshTwoClientsThroughTheTrustedProxyKeepSeparateBuckets(t *testing.T) {
	h := trustedProxy(t, newCompatFixture(t).server)
	for i := 0; i < addrCeiling; i++ {
		if r := refreshAttempt(h, proxyPeer, "198.51.100.10"); r.Code != http.StatusUnauthorized {
			t.Fatalf("client A attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	assertRefreshRateLimited(t, "client A 101st", refreshAttempt(h, proxyPeer, "198.51.100.10"))
	for i := 0; i < addrCeiling; i++ {
		if r := refreshAttempt(h, proxyPeer, "198.51.100.11"); r.Code != http.StatusUnauthorized {
			t.Fatalf("client B attempt %d = %d, want 401 (the proxy peer is not the key)", i+1, r.Code)
		}
	}
	assertRefreshRateLimited(t, "client B 101st", refreshAttempt(h, proxyPeer, "198.51.100.11"))
}

func TestCompatRefreshSpoofedForwardedValuesFromADirectClientShareOneBucket(t *testing.T) {
	h := trustedProxy(t, newCompatFixture(t).server)
	for i := 0; i < addrCeiling; i++ {
		if r := refreshAttempt(h, clientPeer, "192.0.2."+strconv.Itoa(i+1)); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	for i := addrCeiling; i < addrCeiling+30; i++ {
		assertRefreshRateLimited(t, "spoofed value "+strconv.Itoa(i), refreshAttempt(h, clientPeer, "192.0.2."+strconv.Itoa(i+1)))
	}
	assertRefreshRateLimited(t, "a spoofed chain", refreshAttempt(h, clientPeer, "192.0.2.99, 192.0.2.98"))
}

func TestLoginTwoClientsThroughTheTrustedProxyKeepSeparateBuckets(t *testing.T) {
	h := trustedProxy(t, newCompatFixture(t).server)
	login := func(forwarded string, i int) *httptest.ResponseRecorder {
		email := "user" + string(rune('a'+i%26)) + string(rune('a'+i/26)) + "@example.com"
		return send(h, proxyPeer, forwarded, http.MethodPost, PatternCompatLogin, loginBody(email, "wrong password", ""), nil)
	}
	for i := 0; i < 20; i++ {
		if r := login("198.51.100.10", i); r.Code != http.StatusUnauthorized {
			t.Fatalf("client A attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	assertRateLimited(t, "client A 21st", login("198.51.100.10", 30))
	for i := 0; i < 20; i++ {
		if r := login("198.51.100.11", i+40); r.Code != http.StatusUnauthorized {
			t.Fatalf("client B attempt %d = %d, want 401 (the proxy peer is not the key)", i+1, r.Code)
		}
	}
	assertRateLimited(t, "client B 21st", login("198.51.100.11", 90))
}

func TestLoginSpoofedForwardedValuesFromADirectClientShareOneBucket(t *testing.T) {
	h := trustedProxy(t, newCompatFixture(t).server)
	login := func(forwarded string, i int) *httptest.ResponseRecorder {
		email := "user" + string(rune('a'+i%26)) + string(rune('a'+i/26)) + "@example.com"
		return send(h, clientPeer, forwarded, http.MethodPost, PatternCompatLogin, loginBody(email, "wrong password", ""), nil)
	}
	for i := 0; i < 20; i++ {
		if r := login("192.0.2."+strconv.Itoa(i+1), i); r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, r.Code)
		}
	}
	for i := 20; i < 50; i++ {
		assertRateLimited(t, "spoofed value "+strconv.Itoa(i), login("192.0.2."+strconv.Itoa(i+1), i))
	}
}

// A trusted peer's X-Forwarded-For is one chain read from the right: the right-most untrusted hop is the client, so
// whatever a client wrote left of it cannot split the bucket, and a second header line extends the same chain.
func TestAForwardedChainIsKeyedByItsRightMostUntrustedHop(t *testing.T) {
	h := trustedProxy(t, newCompatFixture(t).server)
	post := func(lines ...string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, PatternCompatRefresh, strings.NewReader(`{"refresh_token":"`+nextCredential()+`"}`))
		request.RemoteAddr = proxyPeer
		for _, line := range lines {
			request.Header.Add("X-Forwarded-For", line)
		}
		response := httptest.NewRecorder()
		h.ServeHTTP(response, request)
		return response
	}
	half := addrCeiling / 2
	for i := 0; i < half; i++ {
		if r := post("203.0.113." + strconv.Itoa(i+1) + ", 198.51.100.1"); r.Code != http.StatusUnauthorized {
			t.Fatalf("chain %d = %d, want 401", i+1, r.Code)
		}
	}
	for i := 0; i < addrCeiling-half; i++ {
		if r := post("203.0.113."+strconv.Itoa(i+half+1), "198.51.100.1"); r.Code != http.StatusUnauthorized {
			t.Fatalf("two lines %d = %d, want 401", i+1, r.Code)
		}
	}
	assertRefreshRateLimited(t, "the 101st request of the right-most hop", post("203.0.113.200, 198.51.100.1"))
	assertRefreshRateLimited(t, "a rotated left entry", post("203.0.113.201, 198.51.100.1"))
	if r := post("203.0.113.77, 198.51.100.4"); r.Code != http.StatusUnauthorized {
		t.Fatalf("another right-most hop = %d, want its own bucket (401)", r.Code)
	}
}

// The refund returned by admitRefundable gives each charge back once, however
// often it is called.
func TestAdmitRefundableRefundsEachChargeOnce(t *testing.T) {
	store := newRefundCounters()
	limits := mustLimits(t, store)
	request := httptest.NewRequest(http.MethodPost, PatternCompatLogin, nil)
	refund, ok := admitRefundable(httptest.NewRecorder(), request, goAPIRefusal, PatternCompatLogin, slog.New(slog.DiscardHandler),
		charge{limits.limiter(loginIPLimit), "ip"}, charge{limits.limiter(loginAccountLimit), "acct"})
	if !ok {
		t.Fatal("not admitted")
	}
	refund(request.Context())
	refund(request.Context())
	if n := store.refunded(loginIPLimit.ID) + store.refunded(loginAccountLimit.ID); n != 2 {
		t.Fatalf("%d refunds for two charges called twice, want 2", n)
	}
}
