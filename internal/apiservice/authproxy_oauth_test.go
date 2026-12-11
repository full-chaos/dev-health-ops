package apiservice

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/auth/clientaddr"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
)

const (
	oauthForm     = "application/x-www-form-urlencoded"
	oauthQuery    = "response_type=code&client_id=client-1&redirect_uri=https%3A%2F%2Fclient.example.test%2Fcb&state=s%2B1&state=s2"
	oauthDecision = "action=approve&request_id=3a6f0c52-9b0e-4d7a-8f3b-2c1d5e6f7a8b&csrf_token=csrf-1"
	oauthConsent  = "https://web.example.test/oauth/consent?request_id=r-1"
)

// newOAuthFixture is the api listener as configureWith builds it (go-api's routes, the scope layers and the scope
// exemption of cfg); Routes logs to logger. A non-nil refuse stands in for the guard's impersonating-caller refusal: the
// OAuth authorize routes Routes mounted are replaced by a proxy's built with it.
func newOAuthFixture(t *testing.T, cfg AuthProxyConfig, logger *slog.Logger, refuse func(http.Handler) http.Handler) *ownerFixture {
	t.Helper()
	reads := &atomic.Int64{}
	store := scopeStore{admin: uuid.New(), target: uuid.New(), targetOrg: uuid.New()}
	auth := proxyTokens.AuthenticatorOver(t, countingScopeStore{scopeStore: store, reads: reads}, quietLogger())
	pool, err := pgxpool.New(context.Background(), "postgres://u:p@127.0.0.1:1/db?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	guard := policy.NewGuard(auth, quietLogger())
	limits := httpapi.NewMemoryCounters(time.Now)
	routes := Routes(Deps{Pool: pool, Auth: auth, Guard: guard, AuthProxy: cfg, Limits: limits}, logger)
	if refuse != nil {
		var kept []httpapi.Route
		for _, route := range routes {
			if route.Pattern != "/oauth/authorize" {
				kept = append(kept, route)
			}
		}
		proxy := newAuthProxy(cfg, logger)
		proxy.refuseImpersonating = refuse
		routes = append(kept, markResponseModels(proxy.oauthRoutes(limits))...)
	}
	scope := policy.NewScope(auth, quietLogger())
	server, err := newServer(config.Config{APIAddress: "127.0.0.1:0", CORSAllowedOrigins: []string{proxyOrigin}}, quietLogger(), routes,
		nil, cfg.ScopeExemptRoutes(), scope.Layers()...)
	if err != nil {
		t.Fatal(err)
	}
	return &ownerFixture{handler: server.Handler(), reads: reads, store: store}
}

func (f *ownerFixture) serve(request *http.Request) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	f.handler.ServeHTTP(recorder, request)
	return recorder
}

// oauthGet is a browser's GET /oauth/authorize: a top-level navigation, with no Origin and no bearer.
func oauthGet(query string) *http.Request {
	request := httptest.NewRequest(http.MethodGet, "/oauth/authorize?"+query, nil)
	request.RemoteAddr = "192.0.2.10:4711"
	return request
}

// oauthPost is web's consent decision: a form posted with the web-session bearer auth-service issued.
func oauthPost(bearer, contentType, body string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, "/oauth/authorize", strings.NewReader(body))
	request.RemoteAddr = "192.0.2.10:4711"
	request.Header.Set("Origin", proxyOrigin)
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	return request
}

// oauthEnv is every flag on but AUTH_PROXY_OAUTH, which is on.
func oauthEnv(upstream string, oauth bool) map[string]string {
	env := allOn(upstream)
	if !oauth {
		env[AuthProxyFlagEnv(AuthOAuth)] = "false"
	}
	return env
}

// The proxy's OAuth routes are the authorize pair alone, with auth-service's own bounds: the GET takes no body, the
// POST at most 16 KiB; the limit in front of the GET is pinned. With the flag off there is none.
func TestAuthProxyOAuthRoutesAreTheAuthorizePairOnly(t *testing.T) {
	routes := guardedProxy(t, mustProxyConfig(t, oauthEnv("http://127.0.0.1:1", true)), quietLogger()).oauthRoutes(httpapi.NewMemoryCounters(time.Now))
	if len(routes) != len(wantOAuthProxyRoutes) {
		t.Fatalf("%d OAuth routes, want %d", len(routes), len(wantOAuthProxyRoutes))
	}
	for _, route := range routes {
		key := route.Method + " " + route.Pattern
		if wantOAuthProxyRoutes[key] != AuthOAuth {
			t.Errorf("%s is mounted, but it is not in the OAuth map", key)
		}
		if proxiedRouteKeys[key] != AuthOAuth {
			t.Errorf("%s: no oauth series is seeded for it", key)
		}
		switch route.Method {
		case http.MethodGet:
			if !route.EmptyBody {
				t.Errorf("%s takes a body", key)
			}
		case http.MethodPost:
			if route.EmptyBody || route.MaxBodyBytes != 16<<10 {
				t.Errorf("%s: body bound %d (empty %v), want 16 KiB", key, route.MaxBodyBytes, route.EmptyBody)
			}
		}
	}
	if oauthAuthorizeLimit != (httpapi.Limit{ID: "auth_oauth_authorize_ip", Count: 60, Window: time.Minute}) {
		t.Errorf("the GET /oauth/authorize limit is %+v", oauthAuthorizeLimit)
	}
	for _, key := range []string{"GET /oauth/token", "POST /oauth/token", "POST /oauth/revoke", "GET /oauth/.well-known/jwks.json",
		"GET /oauth/.well-known/openid-configuration", "GET /.well-known/oauth-authorization-server/oauth"} {
		if _, ok := proxiedRouteKeys[key]; ok {
			t.Errorf("%s is proxied", key)
		}
	}
	if routes := newAuthProxy(mustProxyConfig(t, oauthEnv("http://127.0.0.1:1", false)), quietLogger()).oauthRoutes(nil); len(routes) != 0 {
		t.Errorf("flag off: %d OAuth routes, want none", len(routes))
	}
}

// guardedProxy is the proxy of cfg with go-api's impersonating-caller refusal, as Routes builds it.
func guardedProxy(t *testing.T, cfg AuthProxyConfig, logger *slog.Logger) *authProxy {
	t.Helper()
	guard := policy.NewGuard(proxyTokens.AuthenticatorOver(t, scopeStore{}, quietLogger()), quietLogger())
	return newAuthProxy(cfg, logger).withImpersonatingCallerRefusal(guard)
}

// With the flag on, the OAuth routes are not built without go-api's rate limit store (a nil limiter admits every
// request) or its impersonating-caller refusal (the decision is scope-exempt): no route, so go-api serves no
// /oauth/authorize, and one ERROR line naming the flag and what is missing. Both present: the pair.
func TestAuthProxyOAuthRoutesAreNotBuiltWithoutALimiterStoreOrGuard(t *testing.T) {
	on := mustProxyConfig(t, oauthEnv("http://127.0.0.1:1", true))
	for _, c := range []struct {
		name, missing string
		guarded       bool
		limits        httpapi.CounterStore
	}{
		{"no rate limit store", "rate_limit_store", true, nil},
		{"no guard", "guard", false, httpapi.NewMemoryCounters(time.Now)},
	} {
		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		proxy := newAuthProxy(on, logger)
		if c.guarded {
			proxy = guardedProxy(t, on, logger)
		}
		if routes := proxy.oauthRoutes(c.limits); len(routes) != 0 {
			t.Errorf("%s: %d OAuth routes, want none", c.name, len(routes))
		}
		text := logs.String()
		if strings.Count(text, `"level":"ERROR"`) != 1 || !strings.Contains(text, "AUTH_PROXY_OAUTH") || !strings.Contains(text, `"`+c.missing+`":false`) {
			t.Errorf("%s: want one ERROR line naming AUTH_PROXY_OAUTH and %s=false:\n%s", c.name, c.missing, text)
		}
	}
	if routes := guardedProxy(t, on, quietLogger()).oauthRoutes(httpapi.NewMemoryCounters(time.Now)); len(routes) != 2 {
		t.Errorf("both present: %d OAuth routes, want the pair", len(routes))
	}
}

// With AUTH_PROXY_OAUTH on, Routes mounts the authorize pair, each route once and wrapped once (one request counts once,
// forwarded, under oauth), and seeds the oauth series and both per-route request series. Off, Routes mounts no /oauth route.
func TestRoutesMountsTheOAuthAuthorizePairWithItsFlag(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	counter, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("oauth-mount").Int64Counter("devhealth_api_auth_proxy_requests_total")
	if err != nil {
		t.Fatal(err)
	}
	previous := authProxyRequests
	authProxyRequests = counter
	t.Cleanup(func() { authProxyRequests = previous })
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	routes := proxyFixtureRoutesLogging(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger())
	mounted := map[string]int{}
	for _, route := range routes {
		if strings.HasPrefix(route.Pattern, "/oauth") {
			mounted[route.Method+" "+route.Pattern]++
		}
	}
	if len(mounted) != len(wantOAuthProxyRoutes) {
		t.Errorf("Routes mounts %v under /oauth, want the authorize pair", mounted)
	}
	seeds := map[string]bool{}
	for _, seed := range authProxyRequestSeeds(routes) {
		seeds[seed.Method+" "+seed.Route] = true
	}
	for key := range wantOAuthProxyRoutes {
		if mounted[key] != 1 {
			t.Errorf("Routes mounts %s %d times, want once", key, mounted[key])
		}
		if !seeds[key] {
			t.Errorf("no request series is seeded for %s", key)
		}
	}
	points := counterPoints(t, reader, "devhealth_api_auth_proxy_requests_total")
	for _, outcome := range []string{outcomeForwarded, outcomeLocal, outcomeUpstreamError} {
		if value, ok := points["aggregate=oauth,outcome="+outcome]; !ok || value != 0 {
			t.Errorf("oauth %s series before any request = %d (present %v), want present at 0", outcome, value, ok)
		}
	}
	server, err := NewServer(config.Config{APIAddress: "127.0.0.1:0", CORSAllowedOrigins: []string{proxyOrigin}}, quietLogger(), routes)
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []*http.Request{oauthGet(oauthQuery), oauthPost(sessionRouteBearer, oauthForm, oauthDecision)} {
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusTeapot {
			t.Errorf("%s /oauth/authorize = %d %s, want forwarded", request.Method, recorder.Code, recorder.Body.String())
		}
	}
	points = counterPoints(t, reader, "devhealth_api_auth_proxy_requests_total")
	if forwarded, local := points["aggregate=oauth,outcome=forwarded"], points["aggregate=oauth,outcome=local"]; forwarded != 2 || local != 0 {
		t.Errorf("two requests counted forwarded %d, local %d under oauth, want 2 and 0 (one wrapper per route)", forwarded, local)
	}
	if got := len(stub.requests()); got != 2 {
		t.Errorf("upstream saw %d requests, want 2", got)
	}
	for _, route := range proxyFixtureRoutesLogging(t, mustProxyConfig(t, oauthEnv(stub.URL, false)), quietLogger()) {
		if strings.HasPrefix(route.Pattern, "/oauth") {
			t.Errorf("flag off: Routes mounts %s %s", route.Method, route.Pattern)
		}
	}
}

// With AUTH_PROXY_OAUTH on and no guard (no API_DATABASE_URI, so no pool), Routes mounts no /oauth route and logs exactly
// one ERROR line naming the flag and the missing guard; the rest of the route set is still built.
func TestRoutesWithTheOAuthFlagOnAndNoGuardMountsNoOAuthRoute(t *testing.T) {
	var logs bytes.Buffer
	routes := Routes(Deps{AuthProxy: mustProxyConfig(t, oauthEnv("http://127.0.0.1:1", true))}, slog.New(slog.NewJSONHandler(&logs, nil)))
	if len(routes) == 0 {
		t.Fatal("Routes built no route")
	}
	for _, route := range routes {
		if strings.HasPrefix(route.Pattern, "/oauth") {
			t.Errorf("%s %s is mounted with no guard", route.Method, route.Pattern)
		}
	}
	var lines []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `"level":"ERROR"`) && strings.Contains(line, "AUTH_PROXY_OAUTH") {
			lines = append(lines, line)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], `"guard":false`) || !strings.Contains(lines[0], `"rate_limit_store":true`) {
		t.Errorf("%d ERROR lines naming AUTH_PROXY_OAUTH, want one with guard=false and rate_limit_store=true:\n%s", len(lines), logs.String())
	}
}

// AUTH_PROXY_OAUTH needs AUTH_PROXY_SESSIONS like every aggregate after sessions; a value that is not a bool reads as off
// without sessions and refuses nothing.
func TestAuthProxyOAuthNeedsTheSessionsFlag(t *testing.T) {
	_, err := ParseAuthProxyConfig(lookupFrom(map[string]string{EnvAuthProxyURL: "http://auth-service:8095", AuthProxyFlagEnv(AuthOAuth): "true"}))
	if err == nil || !strings.Contains(err.Error(), "AUTH_PROXY_OAUTH needs AUTH_PROXY_SESSIONS") {
		t.Fatalf("oauth without sessions: err = %v, want the needs-sessions refusal", err)
	}
	cfg := mustProxyConfig(t, map[string]string{EnvAuthProxyURL: "http://auth-service:8095", AuthProxyFlagEnv(AuthOAuth): "maybe"})
	if cfg.Enabled(AuthOAuth) {
		t.Error("an invalid oauth flag without sessions reads as on")
	}
	cfg = mustProxyConfig(t, map[string]string{EnvAuthProxyURL: "http://auth-service:8095", AuthProxyFlagEnv(AuthSessions): "true",
		AuthProxyFlagEnv(AuthOAuth): "true"})
	if !cfg.Enabled(AuthOAuth) {
		t.Error("oauth with sessions is off")
	}
}

// With the flag on, the GET reaches auth-service with its query byte for byte and its answer (a redirect) comes back;
// the POST reaches it with the bearer and the form as sent. The client address is the one go-api trusts, never a
// header the client wrote; upstream CORS and correlation headers do not reach the client.
func TestAuthProxyForwardsTheOAuthAuthorizePairByteForByte(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Auth-Request-ID", "req_AAAAAAAAAAAAAAAAAAAAAAAAAA")
		w.Header().Set("Access-Control-Allow-Origin", "https://evil.example")
		if r.Method == http.MethodGet {
			w.Header().Set("Location", oauthConsent)
			w.WriteHeader(http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"from":"auth-service"}`)
	})
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	before := proxyMetrics(t)
	claims := func(request *http.Request) *http.Request {
		request.Header.Set("X-Request-ID", "client-correlation-1")
		request.Header.Set("X-Forwarded-For", "203.0.113.99")
		request.Header.Set("X-Real-IP", "203.0.113.98")
		request.Header.Set("Forwarded", "for=203.0.113.97")
		for _, name := range clientClaimHeaders {
			request.Header.Set(name, "client-supplied")
		}
		request.Header.Set("Cookie", "dho_web=c0")
		return request
	}
	checkSeen := func(what string, seen seenRequest) {
		t.Helper()
		if got := seen.header.Values("X-Forwarded-For"); len(got) != 1 || got[0] != "192.0.2.10" {
			t.Errorf("%s: X-Forwarded-For = %v, want only the trusted client 192.0.2.10", what, got)
		}
		for _, name := range append([]string{"X-Real-IP", "Forwarded"}, clientClaimHeaders...) {
			if got := seen.header.Values(name); len(got) != 0 {
				t.Errorf("%s: %s reached upstream: %v", what, name, got)
			}
		}
		if seen.header.Get("X-Request-ID") != "client-correlation-1" || seen.header.Get("Cookie") != "dho_web=c0" {
			t.Errorf("%s: X-Request-ID %q Cookie %q upstream", what, seen.header.Get("X-Request-ID"), seen.header.Get("Cookie"))
		}
	}

	get := f.serve(claims(oauthGet(oauthQuery)))
	if get.Code != http.StatusFound || get.Header().Get("Location") != oauthConsent {
		t.Fatalf("GET = %d Location %q, want auth-service's 302 to the consent page", get.Code, get.Header().Get("Location"))
	}
	seen := stub.last(t)
	if seen.method != http.MethodGet || seen.path != "/oauth/authorize" || seen.query != oauthQuery || seen.body != "" {
		t.Errorf("GET reached upstream as %s %s?%s body %q", seen.method, seen.path, seen.query, seen.body)
	}
	checkSeen("GET", seen)
	if got := get.Header().Values("Access-Control-Allow-Origin"); len(got) != 0 {
		t.Errorf("GET: upstream CORS reached the client: %v", got)
	}

	post := f.serve(claims(oauthPost(sessionRouteBearer, oauthForm, oauthDecision)))
	if post.Code != http.StatusOK || post.Body.String() != `{"from":"auth-service"}` {
		t.Fatalf("POST = %d %s, want auth-service's 200", post.Code, post.Body.String())
	}
	seen = stub.last(t)
	if seen.method != http.MethodPost || seen.path != "/oauth/authorize" || seen.query != "" || seen.body != oauthDecision {
		t.Errorf("POST reached upstream as %s %s?%s body %q", seen.method, seen.path, seen.query, seen.body)
	}
	if seen.header.Get("Authorization") != "Bearer "+sessionRouteBearer || seen.header.Get("Content-Type") != oauthForm {
		t.Errorf("POST: Authorization %q Content-Type %q upstream", seen.header.Get("Authorization"), seen.header.Get("Content-Type"))
	}
	checkSeen("POST", seen)
	if got := post.Header().Values("Access-Control-Allow-Origin"); len(got) != 1 || got[0] != proxyOrigin {
		t.Errorf("POST: Access-Control-Allow-Origin to the client = %v, want only go-api's own", got)
	}
	for _, recorder := range []*httptest.ResponseRecorder{get, post} {
		if got := recorder.Header().Values("X-Auth-Request-ID"); len(got) != 0 {
			t.Errorf("upstream X-Auth-Request-ID reached the client: %v", got)
		}
		if got := recorder.Header().Values("X-Request-ID"); len(got) != 1 || got[0] != "client-correlation-1" {
			t.Errorf("X-Request-ID to the client = %v, want go-api's own", got)
		}
	}
	if got := len(stub.requests()); got != 2 {
		t.Errorf("upstream saw %d requests, want 2", got)
	}
	if got := f.reads.Load(); got != 0 {
		t.Errorf("go-api made %d store reads for routes auth-service authenticates", got)
	}
	series := proxySeries(AuthOAuth, "forwarded")
	if delta := seriesValue(proxyMetrics(t), series) - seriesValue(before, series); delta != 2 {
		t.Errorf("%s moved by %v, want 2", series, delta)
	}
}

// With AUTH_PROXY_OAUTH off go-api serves no /oauth/authorize, whatever the other flags, and exempts nothing for it.
func TestAuthProxyOAuthFlagOffServesNoAuthorizeRoute(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	for name, env := range map[string]map[string]string{
		"every other flag on": oauthEnv(stub.URL, false),
		"every flag off":      {EnvAuthProxyURL: stub.URL},
		"no proxy":            {},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := mustProxyConfig(t, env)
			if cfg.Enabled(AuthOAuth) || cfg.ScopeExemptRoutes()["POST /oauth/authorize"] {
				t.Fatal("the oauth aggregate is on")
			}
			f := newOAuthFixture(t, cfg, quietLogger(), nil)
			for _, request := range []*http.Request{oauthGet(oauthQuery), oauthPost("", oauthForm, oauthDecision)} {
				if recorder := f.serve(request); recorder.Code != http.StatusNotFound {
					t.Errorf("%s /oauth/authorize = %d %s, want 404", request.Method, recorder.Code, recorder.Body.String())
				}
			}
			if recorder := f.serve(oauthPost(sessionRouteBearer, oauthForm, oauthDecision)); recorder.Code == http.StatusTeapot {
				t.Error("POST with a bearer was forwarded")
			}
		})
	}
	if seen := stub.requests(); len(seen) != 0 {
		t.Fatalf("upstream saw %d requests with the oauth flag off", len(seen))
	}
}

// AUTH_PROXY_OAUTH moves the OAuth pair only; the sessions flag it needs moves only its own routes.
func TestAuthProxyOAuthFlagMovesOnlyItsAggregate(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	cfg := mustProxyConfig(t, map[string]string{EnvAuthProxyURL: stub.URL, AuthProxyFlagEnv(AuthSessions): "true", AuthProxyFlagEnv(AuthOAuth): "true"})
	f := newOAuthFixture(t, cfg, quietLogger(), nil)
	for _, call := range proxyCalls {
		forwarded := f.serve(call.request(t)).Code == http.StatusTeapot
		if forwarded != (call.aggregate == AuthSessions) {
			t.Errorf("%s %s forwarded=%v with only the sessions and oauth flags on", call.method, call.target, forwarded)
		}
	}
	for _, request := range []*http.Request{oauthGet(oauthQuery), oauthPost(sessionRouteBearer, oauthForm, oauthDecision)} {
		if recorder := f.serve(request); recorder.Code != http.StatusTeapot {
			t.Errorf("%s /oauth/authorize = %d, want forwarded", request.Method, recorder.Code)
		}
	}
}

// go-api's limit stays in front of the forwarded GET, per client address; the POST has none of go-api's own
// (auth-service limits it per principal).
func TestAuthProxyKeepsAGoAPIRateLimitInFrontOfTheOAuthAuthorize(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusFound) })
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	for i := 0; i <= oauthAuthorizeLimit.Count; i++ {
		recorder := f.serve(oauthGet(oauthQuery))
		want := http.StatusFound
		if i == oauthAuthorizeLimit.Count {
			want = http.StatusTooManyRequests
		}
		if recorder.Code != want {
			t.Fatalf("GET %d = %d %s, want %d", i+1, recorder.Code, recorder.Body.String(), want)
		}
		if want == http.StatusTooManyRequests &&
			recorder.Body.String() != `{"detail":{"message":"Rate limit exceeded. Please try again later."}}` {
			t.Errorf("limited GET body %s", recorder.Body.String())
		}
	}
	if got := len(stub.requests()); got != oauthAuthorizeLimit.Count {
		t.Fatalf("upstream saw %d GETs, want %d (the limited one stays in go-api)", got, oauthAuthorizeLimit.Count)
	}
	other := oauthGet(oauthQuery)
	other.RemoteAddr = "192.0.2.11:4711"
	if recorder := f.serve(other); recorder.Code != http.StatusFound {
		t.Fatalf("another client address = %d, want its own budget", recorder.Code)
	}
	for i := 0; i < oauthAuthorizeLimit.Count+5; i++ {
		if recorder := f.serve(oauthPost(sessionRouteBearer, oauthForm, oauthDecision)); recorder.Code != http.StatusFound {
			t.Fatalf("POST %d = %d %s: go-api limits the forwarded decision", i+1, recorder.Code, recorder.Body.String())
		}
	}
}

// An unreachable, slow or unfinished auth-service is a refusal in go-api's shape counted upstream_error, never a go-api
// answer to the same request.
func TestAuthProxyOAuthFailsClosed(t *testing.T) {
	slow := newStubUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	})
	cut := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"partial"`)
	})
	for _, testCase := range []struct {
		name, upstream   string
		timeout          time.Duration
		status           int
		body, retryAfter string
	}{
		{"unreachable", "http://" + closedAddress(t), 0, http.StatusServiceUnavailable, `{"detail":"Authentication service unavailable"}`, "1"},
		{"timeout", slow.URL, 200 * time.Millisecond, http.StatusGatewayTimeout, `{"detail":"Authentication service timed out"}`, ""},
		{"incomplete answer", cut.URL, 0, http.StatusBadGateway, `{"detail":"Authentication service unavailable"}`, ""},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := mustProxyConfig(t, oauthEnv(testCase.upstream, true))
			cfg.Timeout = testCase.timeout
			f := newOAuthFixture(t, cfg, quietLogger(), nil)
			before := proxyMetrics(t)
			for _, request := range []*http.Request{oauthGet(oauthQuery), oauthPost(sessionRouteBearer, oauthForm, oauthDecision)} {
				recorder := f.serve(request)
				if recorder.Code != testCase.status || recorder.Body.String() != testCase.body {
					t.Errorf("%s = %d %s, want %d %s", request.Method, recorder.Code, recorder.Body.String(), testCase.status, testCase.body)
				}
				if got := recorder.Header().Get("Retry-After"); got != testCase.retryAfter {
					t.Errorf("%s: Retry-After %q, want %q", request.Method, got, testCase.retryAfter)
				}
			}
			series := proxySeries(AuthOAuth, "upstream_error")
			if delta := seriesValue(proxyMetrics(t), series) - seriesValue(before, series); delta != 2 {
				t.Errorf("%s moved by %v, want 2", series, delta)
			}
		})
	}
}

// An auth-service refusal is its decision and passes through as written.
func TestAuthProxyOAuthPassesUpstreamRefusalsThrough(t *testing.T) {
	const refusal = `{"error":"invalid_request"}`
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, refusal)
	})
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	for _, request := range []*http.Request{oauthGet(oauthQuery), oauthPost(sessionRouteBearer, oauthForm, oauthDecision)} {
		recorder := f.serve(request)
		if recorder.Code != http.StatusTooManyRequests || recorder.Body.String() != refusal || recorder.Header().Get("Retry-After") != "7" {
			t.Errorf("%s = %d %v %s, want auth-service's 429", request.Method, recorder.Code, recorder.Header(), recorder.Body.String())
		}
	}
}

// A decision body that is not a form is go-api's 415 and never reaches auth-service.
func TestAuthProxyOAuthDecisionRefusesANonFormBodyBeforeTheForward(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	for _, contentType := range []string{"", "application/json", "text/plain", "multipart/form-data; boundary=x",
		"application/x-www-form-urlencoded-x", "application/x-www-form-urlencoded; charset"} {
		recorder := f.serve(oauthPost(sessionRouteBearer, contentType, oauthDecision))
		if recorder.Code != http.StatusUnsupportedMediaType || recorder.Body.String() != `{"detail":"Unsupported Media Type"}` {
			t.Errorf("Content-Type %q = %d %s, want go-api's 415", contentType, recorder.Code, recorder.Body.String())
		}
	}
	if seen := stub.requests(); len(seen) != 0 {
		t.Fatalf("upstream saw %d decisions that are not a form", len(seen))
	}
	for _, contentType := range []string{oauthForm, "Application/X-WWW-Form-Urlencoded; charset=utf-8"} {
		if recorder := f.serve(oauthPost(sessionRouteBearer, contentType, oauthDecision)); recorder.Code != http.StatusTeapot {
			t.Errorf("Content-Type %q = %d, want forwarded", contentType, recorder.Code)
		}
	}
}

// A decision body over 16 KiB, declared or chunked, is go-api's 413 and never reaches auth-service; one at the bound
// is forwarded whole.
func TestAuthProxyOAuthDecisionRefusesABodyOverTheBoundBeforeTheForward(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	at := oauthDecision + "&pad=" + strings.Repeat("x", 16<<10-len(oauthDecision)-len("&pad="))
	if recorder := f.serve(oauthPost(sessionRouteBearer, oauthForm, at)); recorder.Code != http.StatusTeapot || stub.last(t).body != at {
		t.Fatalf("a body at the bound = %d, want forwarded whole", recorder.Code)
	}
	declared := oauthPost(sessionRouteBearer, oauthForm, at+"x")
	chunked := oauthPost(sessionRouteBearer, oauthForm, "")
	chunked.Body = io.NopCloser(strings.NewReader(at + "x"))
	chunked.ContentLength = -1
	for name, request := range map[string]*http.Request{"declared": declared, "chunked": chunked} {
		recorder := f.serve(request)
		if recorder.Code != http.StatusRequestEntityTooLarge || recorder.Body.String() != `{"detail":"Request Entity Too Large"}` {
			t.Errorf("%s body one byte over = %d %s, want go-api's 413", name, recorder.Code, recorder.Body.String())
		}
	}
	if got := len(stub.requests()); got != 1 {
		t.Fatalf("upstream saw %d decisions, want only the one at the bound", got)
	}
}

// The decision is auth-service's to authenticate: go-api forwards it whatever the bearer, reads no store for a bearer it
// cannot verify, and runs none of its scope layers.
func TestAuthProxyOAuthDecisionIsForwardedUnread(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte(ownerUpstreamBody))
	})
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	for name, bearer := range map[string]string{
		"no bearer": "", "go-api access token": proxyBearer(t), "session-route bearer": sessionRouteBearer, "broken bearer": "not-a-token",
	} {
		t.Run(name, func(t *testing.T) {
			readsBefore := f.reads.Load()
			recorder := f.serve(oauthPost(bearer, oauthForm, oauthDecision))
			if name != "go-api access token" && f.reads.Load() != readsBefore {
				t.Fatal("go-api read its store for a bearer it cannot verify")
			}
			if recorder.Code != http.StatusTeapot || recorder.Body.String() != ownerUpstreamBody {
				t.Fatalf("answer %d %s, want auth-service's 418", recorder.Code, recorder.Body.String())
			}
			want := ""
			if bearer != "" {
				want = "Bearer " + bearer
			}
			if seen := stub.last(t); seen.header.Get("Authorization") != want || seen.body != oauthDecision {
				t.Fatalf("forwarded Authorization %q body %q", seen.header.Get("Authorization"), seen.body)
			}
			if recorder.Header().Get("X-Impersonating") != "" {
				t.Fatal("go-api's impersonation layer ran on a route it forwards unread")
			}
		})
	}
}

// The decision runs the guard's impersonating-caller refusal before the forward, as switch-org does; the GET does not.
func TestAuthProxyOAuthDecisionRunsTheImpersonationRefusal(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	refuse := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "Bearer impersonating" {
				policy.WriteDetail(w, http.StatusForbidden, "Not allowed in an impersonation session", nil)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), refuse)
	if recorder := f.serve(oauthPost("impersonating", oauthForm, oauthDecision)); recorder.Code != http.StatusForbidden {
		t.Fatalf("impersonating caller = %d %s, want the refusal", recorder.Code, recorder.Body.String())
	}
	if seen := stub.requests(); len(seen) != 0 {
		t.Fatal("the refused decision reached auth-service")
	}
	if recorder := f.serve(oauthPost(sessionRouteBearer, oauthForm, oauthDecision)); recorder.Code != http.StatusTeapot {
		t.Fatalf("control caller = %d, want forwarded", recorder.Code)
	}
	if proxy := newAuthProxy(mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger()).withImpersonatingCallerRefusal(
		policy.NewGuard(proxyTokens.AuthenticatorOver(t, scopeStore{}, quietLogger()), quietLogger())); proxy.refuseImpersonating == nil {
		t.Fatal("the proxy built with go-api's guard has no impersonating-caller refusal")
	}
}

// The proxy's lines for the OAuth pair carry no client-written text: no query, form, bearer or client request id, and
// auth-service's id only in its wire form; they name the route pattern. A flag-on local answer is logged the same way.
func TestAuthProxyOAuthLogsCarryNoClientWrittenText(t *testing.T) {
	const clientText = "client-written-state"
	const credential = "client-written-request-id"
	const upstreamJunk = "upstream-written-junk"
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Auth-Request-ID", upstreamJunk)
		w.WriteHeader(http.StatusFound)
	})
	for upstream, wantMsg := range map[string]string{stub.URL: "auth proxy forwarded", "http://" + closedAddress(t): "auth proxy: upstream failed; refused"} {
		var logs bytes.Buffer
		f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(upstream, true)), slog.New(slog.NewJSONHandler(&logs, nil)), nil)
		for _, request := range []*http.Request{
			oauthGet("client_id=" + clientText + "&state=" + clientText),
			oauthPost(sessionRouteBearer, oauthForm, "action=describe&request_id="+clientText),
			oauthPost(sessionRouteBearer, "text/plain", clientText),
		} {
			request.Header.Set("X-Request-ID", credential)
			f.serve(request)
		}
		text := logs.String()
		for _, want := range []string{wantMsg, "auth proxy: answered by go-api with the aggregate on", "/oauth/authorize"} {
			if !strings.Contains(text, want) {
				t.Errorf("no %q in the log:\n%s", want, text)
			}
		}
		for _, leaked := range []string{clientText, credential, upstreamJunk, sessionRouteBearer} {
			if strings.Contains(text, leaked) {
				t.Errorf("the log carries client-written or unchecked text %q:\n%s", leaked, text)
			}
		}
	}
}

// With AUTH_CLIENT_ADDR_SIGNING_KEY set the OAuth pair carries go-api's proof of the client address it forwards, and a
// client's own proof header never reaches auth-service.
func TestAuthProxyOAuthProvesTheClientAddressItForwards(t *testing.T) {
	keys, err := clientaddr.ParseProofKeys(clientaddr.EnvVerifyKey, proxyProofEntry, clientaddr.MaxVerifyKeys)
	if err != nil {
		t.Fatal(err)
	}
	verify := clientaddr.Policy{Mode: clientaddr.ModeSigned, Verifier: clientaddr.NewVerifier(keys)}
	var mu sync.Mutex
	outcomes := map[string]clientaddr.Outcome{}
	bound := map[string]string{}
	stub := newStubUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, outcome := verify.Verifier.Check(r)
		mu.Lock()
		outcomes[r.Method] = outcome
		bound[r.Method] = verify.Resolve(r).String()
		mu.Unlock()
		w.WriteHeader(http.StatusFound)
	})
	env := oauthEnv(stub.URL, true)
	env[clientaddr.EnvSigningKey] = proxyProofEntry
	f := newOAuthFixture(t, mustProxyConfig(t, env), quietLogger(), nil)
	for _, request := range []*http.Request{oauthGet(oauthQuery), oauthPost(sessionRouteBearer, oauthForm, oauthDecision)} {
		request.Header.Set(clientaddr.ProofHeader, "v1.k1.1800000000.client-written")
		request.Header.Set("X-Forwarded-For", "203.0.113.99")
		if recorder := f.serve(request); recorder.Code != http.StatusFound {
			t.Errorf("%s = %d, want the upstream 302", request.Method, recorder.Code)
			continue
		}
		if got := stub.last(t).header.Values(clientaddr.ProofHeader); len(got) != 1 || strings.Contains(got[0], "client-written") {
			t.Errorf("%s: proof lines %q, want go-api's one", request.Method, got)
		}
		mu.Lock()
		outcome, addr := outcomes[request.Method], bound[request.Method]
		mu.Unlock()
		if outcome != clientaddr.OutcomeValid || addr != "192.0.2.10" {
			t.Errorf("%s: proof %s, bound %s, want valid and 192.0.2.10", request.Method, outcome, addr)
		}
	}
}

// No other route of auth-service's OAuth server is reachable through go-api with the flag on.
func TestAuthProxyOAuthForwardsNothingElseOfTheOAuthServer(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	f := newOAuthFixture(t, mustProxyConfig(t, oauthEnv(stub.URL, true)), quietLogger(), nil)
	for _, target := range []string{"GET /oauth/.well-known/jwks.json", "GET /oauth/.well-known/openid-configuration",
		"GET /.well-known/oauth-authorization-server/oauth", "POST /oauth/token", "POST /oauth/revoke", "PUT /oauth/authorize",
		"POST /oauth/authorize/x", "POST /internal/v1/oauth/authorize", "GET /oauth/authorize/"} {
		method, path, _ := strings.Cut(target, " ")
		request := oauthPost(sessionRouteBearer, oauthForm, oauthDecision)
		request.Method, request.URL.Path, request.RequestURI = method, path, path
		if recorder := f.serve(request); recorder.Code == http.StatusTeapot {
			t.Errorf("%s was forwarded", target)
		}
	}
	if seen := stub.requests(); len(seen) != 0 {
		t.Fatalf("upstream saw %d requests outside the authorize pair (first %s %s)", len(seen), seen[0].method, seen[0].path)
	}
}
