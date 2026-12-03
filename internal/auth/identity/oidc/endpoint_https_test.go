package oidc

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/externalurl"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
)

const (
	epSecret = "synthetic-client-secret"
	epCode   = "synthetic-auth-code"
	epAccess = "synthetic-access-token"
)

type epHit struct {
	path                                          string
	secret, code, bearer, userinfoHeader, jwksAny bool
}

type epRecorder struct {
	mu   sync.Mutex
	hits []epHit
}

func (r *epRecorder) add(h epHit) { r.mu.Lock(); r.hits = append(r.hits, h); r.mu.Unlock() }

func (r *epRecorder) total() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.hits) }

func (r *epRecorder) saw(f func(epHit) bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range r.hits {
		if f(h) {
			return true
		}
	}
	return false
}

// epStandIn serves discovery, token, jwks and userinfo and records what each request carried.
func epStandIn(t *testing.T, secure bool, signer *unitIdP, doc func() map[string]any, idToken func() string) (*httptest.Server, *epRecorder) {
	t.Helper()
	rec := &epRecorder{}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		rec.add(epHit{path: r.URL.Path})
		_ = json.NewEncoder(w).Encode(doc())
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		rec.add(epHit{path: r.URL.Path, secret: r.PostForm.Get("client_secret") == epSecret, code: r.PostForm.Get("code") == epCode})
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": epAccess, "token_type": "Bearer", "expires_in": 300, "id_token": idToken()})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		rec.add(epHit{path: r.URL.Path, jwksAny: true})
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{{
			"kty": "RSA", "kid": "k1", "use": "sig", "alg": "RS256",
			"n": base64.RawURLEncoding.EncodeToString(signer.key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(signer.key.E)).Bytes()),
		}}})
	})
	mux.HandleFunc("/userinfo", func(w http.ResponseWriter, r *http.Request) {
		rec.add(epHit{path: r.URL.Path, bearer: strings.Contains(r.Header.Get("Authorization"), epAccess)})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"sub":"sub-1"}`))
	})
	var srv *httptest.Server
	if secure {
		srv = httptest.NewTLSServer(mux)
	} else {
		srv = httptest.NewServer(mux)
	}
	t.Cleanup(srv.Close)
	return srv, rec
}

func epService(t *testing.T, now time.Time, roots ...*httptest.Server) *Service {
	t.Helper()
	t.Setenv("SSO_EGRESS_ALLOW_CIDRS", "127.0.0.1/32")
	pool := x509.NewCertPool()
	for _, s := range roots {
		pool.AddCert(s.Certificate())
	}
	transport := externalurl.IdPTransport()
	transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	client := &http.Client{Timeout: 30 * time.Second, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var secret contracts.SecretString
	raw, _ := json.Marshal(uuid.NewString())
	if err := json.Unmarshal(raw, &secret); err != nil {
		t.Fatal(err)
	}
	svc, err := New(Config{
		Providers: &fakeProviders{}, Flows: &scriptedFlows{}, Identities: &orderIdentities{linked: true},
		Memberships: resolveMembers{found: true, role: "member"}, Entitlements: &countingEntitlements{allowed: true},
		Sessions: &resolveSessions{}, SignInRecord: noSignInRecord{}, StateSecret: secret, AppBaseURL: "https://app.example",
		HTTPClient: client, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

// epEndpoints are the URLs a scenario hands the client for its token, jwks and userinfo endpoints.
type epEndpoints struct{ token, jwks, userinfo string }

type epWorld struct {
	a, b, plain *httptest.Server
	recA, recB  *epRecorder
	recPlain    *epRecorder
}

// plainLocalhost is the plain-http stand-in addressed by name: a name is never a literal loopback IP.
func (w epWorld) plainLocalhost() string {
	return strings.Replace(w.plain.URL, "127.0.0.1", "localhost", 1)
}

// epRun: issuer = TLS stand-in A. pick builds the three endpoint URLs; stored puts them in the row, else the discovery document names them.
func epRun(t *testing.T, stored bool, pick func(w epWorld) epEndpoints, opts ...func(*Service)) (epWorld, *Error) {
	t.Helper()
	now := time.Unix(1_800_000_000, 0)
	signer := &unitIdP{key: unitKey(t)}
	var w epWorld
	idToken := func() string {
		return signer.sign(t, map[string]any{"alg": "RS256", "kid": "k1", "typ": "JWT"}, map[string]any{
			"iss": w.a.URL, "aud": unitClient, "sub": "sub-1", "nonce": unitNonce, "iat": now.Unix(),
			"exp": now.Add(5 * time.Minute).Unix(), "email": "u@example.test", "email_verified": true})
	}
	doc := func() map[string]any {
		e := pick(w)
		return map[string]any{"issuer": w.a.URL, "token_endpoint": e.token, "jwks_uri": e.jwks, "userinfo_endpoint": e.userinfo}
	}
	w.a, w.recA = epStandIn(t, true, signer, doc, idToken)
	w.b, w.recB = epStandIn(t, true, signer, doc, idToken)
	w.plain, w.recPlain = epStandIn(t, false, signer, doc, idToken)
	svc := epService(t, now, w.a, w.b)
	for _, opt := range opts {
		opt(svc)
	}
	cfg := ProviderConfig{ClientID: unitClient, Issuer: w.a.URL}
	if stored {
		e := pick(w)
		cfg.TokenEndpoint, cfg.JWKSURI, cfg.UserinfoEndpoint = e.token, e.jwks, e.userinfo
	}
	row := Provider{ID: uuid.New(), OrgID: uuid.New(), Protocol: "oidc", AutoProvision: true, Config: cfg,
		EncryptedSecrets: `{"client_secret":"` + epSecret + `"}`}
	_, failure := svc.exchangeAndValidate(context.Background(), row,
		flowState{Nonce: unitNonce, RedirectURI: "https://app.example/cb", CodeVerifier: "synthetic-verifier"}, epCode)
	return w, failure
}

func (w epWorld) all() int { return w.recB.total() + w.recPlain.total() }

func epWantRefused(t *testing.T, w epWorld, failure *Error) {
	t.Helper()
	if failure == nil {
		t.Fatal("the flow went on with an endpoint that is not an https URL")
	}
	if got := w.recPlain.total() + w.recB.total(); got != 0 {
		t.Fatalf("the non-https stand-in received %d request(s), want 0", got)
	}
	if w.recPlain.saw(func(h epHit) bool { return h.secret || h.code || h.bearer }) {
		t.Fatal("a credential reached the non-https stand-in")
	}
	if failure.Detail != detailAuthFailed {
		t.Fatalf("user-facing detail %v, want the generic text", failure.Detail)
	}
}

// Cross-host https endpoints stay allowed: the document may name another host.
func TestDiscoveryEndpointsOnAnotherHTTPSHostStayAllowed(t *testing.T) {
	w, failure := epRun(t, false, func(w epWorld) epEndpoints {
		return epEndpoints{w.b.URL + "/token", w.b.URL + "/jwks", w.b.URL + "/userinfo"}
	})
	if failure != nil {
		t.Fatalf("https endpoints on another host were refused: %s", failure.Reason)
	}
	if !w.recB.saw(func(h epHit) bool { return h.path == "/token" && h.secret && h.code }) ||
		!w.recB.saw(func(h epHit) bool { return h.path == "/userinfo" && h.bearer }) || !w.recB.saw(func(h epHit) bool { return h.jwksAny }) {
		t.Fatal("the https stand-in on another host did not receive the three calls")
	}
}

func TestDiscoveryTokenEndpointOverPlainHTTPIsRefused(t *testing.T) {
	w, failure := epRun(t, false, func(w epWorld) epEndpoints {
		return epEndpoints{w.plainLocalhost() + "/token", w.a.URL + "/jwks", w.a.URL + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestDiscoveryUserinfoEndpointOverPlainHTTPIsRefused(t *testing.T) {
	w, failure := epRun(t, false, func(w epWorld) epEndpoints {
		return epEndpoints{w.a.URL + "/token", w.a.URL + "/jwks", w.plainLocalhost() + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestDiscoveryJWKSEndpointOverPlainHTTPIsRefused(t *testing.T) {
	w, failure := epRun(t, false, func(w epWorld) epEndpoints {
		return epEndpoints{w.a.URL + "/token", w.plainLocalhost() + "/jwks", w.a.URL + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestStoredTokenEndpointOverPlainHTTPIsRefused(t *testing.T) {
	w, failure := epRun(t, true, func(w epWorld) epEndpoints {
		return epEndpoints{w.plainLocalhost() + "/token", w.a.URL + "/jwks", w.a.URL + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestStoredUserinfoEndpointOverPlainHTTPIsRefused(t *testing.T) {
	w, failure := epRun(t, true, func(w epWorld) epEndpoints {
		return epEndpoints{w.a.URL + "/token", w.a.URL + "/jwks", w.plainLocalhost() + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestStoredJWKSEndpointOverPlainHTTPIsRefused(t *testing.T) {
	w, failure := epRun(t, true, func(w epWorld) epEndpoints {
		return epEndpoints{w.a.URL + "/token", w.plainLocalhost() + "/jwks", w.a.URL + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestDiscoveryEndpointWithUserinfoInTheURLIsRefused(t *testing.T) {
	w, failure := epRun(t, false, func(w epWorld) epEndpoints {
		host := strings.TrimPrefix(w.b.URL, "https://")
		return epEndpoints{"https://synthetic-user:synthetic-pass@" + host + "/token", w.a.URL + "/jwks", w.a.URL + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func TestStoredEndpointWithUserinfoInTheURLIsRefused(t *testing.T) {
	w, failure := epRun(t, true, func(w epWorld) epEndpoints {
		host := strings.TrimPrefix(w.b.URL, "https://")
		return epEndpoints{w.a.URL + "/token", w.a.URL + "/jwks", "https://synthetic-user@" + host + "/userinfo"}
	})
	epWantRefused(t, w, failure)
}

func epAuthorizeRow(config map[string]any) StoredProvider {
	raw, _ := json.Marshal(config)
	return StoredProvider{ID: uuid.New(), OrgID: uuid.New(), Protocol: "oidc", Status: "active", Config: string(raw)}
}

func TestAuthorizationEndpointOverPlainHTTPIsRefused(t *testing.T) {
	svc := epService(t, time.Unix(1_800_000_000, 0))
	for name, config := range map[string]map[string]any{
		"stored endpoint": {"client_id": unitClient, "issuer": "https://idp.example", "authorization_endpoint": "http://idp.example/authorize"},
		"issuer default":  {"client_id": unitClient, "issuer": "http://idp.example"},
		"userinfo in URL": {"client_id": unitClient, "issuer": "https://idp.example", "authorization_endpoint": "https://synthetic-user@idp.example/authorize"},
	} {
		t.Run(name, func(t *testing.T) {
			result, failure := svc.authorize(context.Background(), epAuthorizeRow(config), "")
			if failure == nil {
				t.Fatalf("an authorization URL was built: %q", fmt.Sprint(result.AuthorizationURL != ""))
			}
			if failure.Detail != detailAuthFailed {
				t.Fatalf("detail %v, want the generic text", failure.Detail)
			}
		})
	}
}

func TestAuthorizationEndpointOverHTTPSIsBuilt(t *testing.T) {
	svc := epService(t, time.Unix(1_800_000_000, 0))
	for name, config := range map[string]map[string]any{
		"stored endpoint": {"client_id": unitClient, "issuer": "https://idp.example", "authorization_endpoint": "https://auth.other.example/authorize"},
		"issuer default":  {"client_id": unitClient, "issuer": "https://idp.example"},
	} {
		t.Run(name, func(t *testing.T) {
			result, failure := svc.authorize(context.Background(), epAuthorizeRow(config), "")
			if failure != nil {
				t.Fatalf("refused: %s", failure.Reason)
			}
			if u, err := url.Parse(result.AuthorizationURL); err != nil || u.Scheme != "https" {
				t.Fatalf("authorization URL %q", result.AuthorizationURL)
			}
		})
	}
}

func epLogged(buf *bytes.Buffer) func(*Service) {
	return func(s *Service) { s.cfg.Logger = slog.New(slog.NewTextHandler(buf, nil)) }
}

func epWantKindOnlyLog(t *testing.T, logged, kind string, forbidden ...string) {
	t.Helper()
	if !strings.Contains(logged, "endpoint="+kind) || !strings.Contains(logged, "non-https") {
		t.Fatalf("log %q does not name the %s endpoint and non-https", logged, kind)
	}
	for _, word := range append(forbidden, epSecret, epCode, epAccess, "synthetic-user", "/token", "/userinfo", "/jwks") {
		if strings.Contains(logged, word) {
			t.Fatalf("log %q holds %q", logged, word)
		}
	}
}

func TestRefusedEndpointLogNamesTheKindAndHoldsNoURL(t *testing.T) {
	var logged bytes.Buffer
	w, failure := epRun(t, false, func(w epWorld) epEndpoints {
		return epEndpoints{w.plainLocalhost() + "/token", w.a.URL + "/jwks", w.a.URL + "/userinfo"}
	}, epLogged(&logged))
	epWantRefused(t, w, failure)
	epWantKindOnlyLog(t, logged.String(), "token", strings.TrimPrefix(w.plain.URL, "http://"))
}

func TestRefusedAuthorizationEndpointLogNamesTheKindAndHoldsNoURL(t *testing.T) {
	var logged bytes.Buffer
	svc := epService(t, time.Unix(1_800_000_000, 0))
	epLogged(&logged)(svc)
	_, failure := svc.authorize(context.Background(), epAuthorizeRow(map[string]any{"client_id": unitClient, "issuer": "https://idp.example",
		"authorization_endpoint": "http://synthetic-user@idp.example/authorize"}), "")
	if failure == nil {
		t.Fatal("an authorization URL was built")
	}
	epWantKindOnlyLog(t, logged.String(), "authorization", "idp.example")
}

func TestPlainHTTPOnALiteralLoopbackAddressIsRefused(t *testing.T) {
	for name, pick := range map[string]func(w epWorld) epEndpoints{
		"token":    func(w epWorld) epEndpoints { return epEndpoints{w.plain.URL + "/token", w.a.URL + "/jwks", w.a.URL + "/userinfo"} },
		"userinfo": func(w epWorld) epEndpoints { return epEndpoints{w.a.URL + "/token", w.a.URL + "/jwks", w.plain.URL + "/userinfo"} },
		"jwks":     func(w epWorld) epEndpoints { return epEndpoints{w.a.URL + "/token", w.plain.URL + "/jwks", w.a.URL + "/userinfo"} },
	} {
		t.Run(name, func(t *testing.T) {
			w, failure := epRun(t, false, pick)
			epWantRefused(t, w, failure)
		})
	}
}
