package authplane

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-go/pep"
	"github.com/full-chaos/dev-health-go/workloadtoken"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/authruntime"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
	"github.com/full-chaos/dev-health-ops/internal/token"
)

// goAPIClientService is the client_service go-api's decision point client names.
const goAPIClientService = "dev-health-ops-api"

// The rig's deadlines are above go-api's 2 s decision deadlines on purpose: hosted CI runners stall a database commit
// for 2 s and more, and a cell judges the decision, not the latency budget. A rig go-api gives its Enforcer
// RigClientTimeout too; a cell that pins go-api's deadlines passes AuthorizeOptions.ClientTimeout and leaves the
// Enforcer at its default. The server's request timeout stays above the client's, so the client always ends first.
const (
	RigClientTimeout  = 10 * time.Second
	rigRequestTimeout = 15 * time.Second
	// drainLimit bounds Take's wait for a decision call still being served.
	drainLimit = 15 * time.Second
)

// Authorize is a running decision point: auth-service's authorize routes, built by authruntime's production builder
// (AuthorizeRoutesWithoutFeed) over the auth schema of a test database, with the plane's access token key as the
// signer. Client is go-api's decision point client for it, presenting a workload token the routes' caller gate admits.
type Authorize struct {
	Client        *pep.Client
	clientTimeout time.Duration
	server        *httptest.Server
	mu            sync.Mutex
	seen          []string
	// inflight counts the calls being served; idle is closed while it is 0.
	inflight int
	idle     chan struct{}
}

// AuthorizeOptions are the decision point's switches.
type AuthorizeOptions struct {
	// PlatformRolesOwned is auth-service's AUTH_PLATFORM_ROLES_OWNED (the decision input's users read, authapi.PGUsers,
	// branches on it).
	PlatformRolesOwned bool
	// Wrap, when set, wraps the decision state the routes read (a planted defect).
	Wrap func(authapi.DecisionState) authapi.DecisionState
	// ClientTimeout is Client's deadline; 0 is RigClientTimeout.
	ClientTimeout time.Duration
}

// StartAuthorize serves the decision point over the database at adminURI, whose auth schema (Schema) is already
// applied. Tokens minted by key.Tokens are the principal references it resolves.
func StartAuthorize(t testing.TB, ctx context.Context, adminURI string, key Key, opts AuthorizeOptions) *Authorize {
	t.Helper()
	pool, err := pgxpool.New(ctx, adminURI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema, err := authschema.NewValidatedIdentifier(Schema)
	if err != nil {
		t.Fatal(err)
	}
	signer := token.NewFileSigner(token.FileConfig{KeyPath: key.path, KeyID: keyID})
	caller := uuid.New()
	subject := session.WirePrincipalID(caller)
	// The audit rows of a high-risk decision name the caller workload.
	if _, err := pool.Exec(ctx, `INSERT INTO auth.principals (id, kind, display_name) VALUES ($1, 'workload', 'go-api-authorize')`,
		caller.String()); err != nil {
		t.Fatal(err)
	}
	cfg := authconfig.Config{TokenIssuerURL: IssuerURL, AuthorizeCallerSubjects: []string{subject},
		PlatformRolesOwned: opts.PlatformRolesOwned}
	routes, err := authruntime.AuthorizeRoutesWithoutFeed(cfg, slog.New(slog.DiscardHandler), pool, schema, signer, opts.Wrap)
	if err != nil {
		t.Fatal(err)
	}
	if len(routes) == 0 {
		t.Fatal("authplane: the production builder mounted no authorize route")
	}
	// Served as auth-service serves its routes (the authorize handler fixture's server options).
	served, err := httpapi.NewServer(httpapi.ServerOptions{Address: "127.0.0.1:0", Logger: slog.New(slog.DiscardHandler), Routes: routes,
		RequestTimeout: rigRequestTimeout, MaxBodyBytes: 1 << 20, RateLimit: 1000, RateLimitBurst: 1000})
	if err != nil {
		t.Fatal(err)
	}
	a := &Authorize{clientTimeout: opts.ClientTimeout, idle: make(chan struct{})}
	if a.clientTimeout == 0 {
		a.clientTimeout = RigClientTimeout
	}
	close(a.idle)
	a.server = httptest.NewServer(a.record(served.Handler()))
	t.Cleanup(a.server.Close)
	workload := authorizeWorkloadClient(t, signer, subject)
	httpClient, err := workload.HTTPClient(&http.Transport{}, a.server.URL, authprovision.WorkloadAudience)
	if err != nil {
		t.Fatal(err)
	}
	if a.Client, err = pep.New(pep.Config{BaseURL: a.server.URL, AllowPlainHTTP: true, HTTPClient: httpClient,
		ClientService: goAPIClientService, Timeout: a.clientTimeout}); err != nil {
		t.Fatal(err)
	}
	return a
}

// Stop closes the decision point: every later call fails, as an outage does.
func (a *Authorize) Stop() { a.server.Close() }

// ClientTimeout is Client's deadline.
func (a *Authorize) ClientTimeout() time.Duration { return a.clientTimeout }

// Take returns the decisions made since the last Take, one line each: "<action> <resource type>[/<org>]
// allowed=<bool> reason=<code>", and forgets them. It first waits for every call still being served: a call its
// client gave up on ends after the client's answer, and its line belongs to the cell that made it, not the next one.
// A call still served after drainLimit is an error, never a silent return.
func (a *Authorize) Take() ([]string, error) {
	a.mu.Lock()
	idle := a.idle
	a.mu.Unlock()
	timer := time.NewTimer(drainLimit)
	defer timer.Stop()
	select {
	case <-idle:
	case <-timer.C:
		return nil, fmt.Errorf("authplane: a decision call is still being served after %s", drainLimit)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := slices.Clone(a.seen)
	a.seen = nil
	return out, nil
}

func (a *Authorize) begin() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.inflight == 0 {
		a.idle = make(chan struct{})
	}
	a.inflight++
}

// end runs with a.mu held.
func (a *Authorize) end() {
	a.inflight--
	if a.inflight == 0 {
		close(a.idle)
	}
}

type wireQuestion struct {
	Action   string `json:"action"`
	Resource struct {
		Type string `json:"type"`
		Org  string `json:"organization_id"`
	} `json:"resource"`
}

type wireAnswer struct {
	Allowed bool   `json:"allowed"`
	Reason  string `json:"reason_code"`
}

// record keeps each decision of a single or batch call: the question from the request, the verdict from the answer.
func (a *Authorize) record(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.begin()
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		next.ServeHTTP(rec, r)
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		// Test stub: copies a recorded handler response, not HTML built from input.
		// nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter
		_, _ = w.Write(rec.Body.Bytes())

		var questions []wireQuestion
		var answers []wireAnswer
		if r.URL.Path == pep.PathAuthorizeBatch {
			var in struct{ Requests []wireQuestion }
			var out struct {
				Decisions []struct {
					Index    int        `json:"index"`
					Decision wireAnswer `json:"decision"`
				}
			}
			_ = json.Unmarshal(raw, &in)
			_ = json.Unmarshal(rec.Body.Bytes(), &out)
			questions = in.Requests
			answers = make([]wireAnswer, len(questions))
			for _, d := range out.Decisions {
				if d.Index >= 0 && d.Index < len(answers) {
					answers[d.Index] = d.Decision
				}
			}
			if len(out.Decisions) != len(questions) {
				answers = nil
			}
		} else {
			var in wireQuestion
			var out wireAnswer
			_ = json.Unmarshal(raw, &in)
			_ = json.Unmarshal(rec.Body.Bytes(), &out)
			questions, answers = []wireQuestion{in}, []wireAnswer{out}
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		defer a.end()
		for i, q := range questions {
			line := q.Action + " " + q.Resource.Type
			if q.Resource.Org != "" {
				line += "/" + q.Resource.Org
			}
			if rec.Code != http.StatusOK || i >= len(answers) {
				line += fmt.Sprintf(" status=%d", rec.Code)
			} else {
				line += fmt.Sprintf(" allowed=%v reason=%s", answers[i].Allowed, answers[i].Reason)
			}
			a.seen = append(a.seen, line)
		}
	})
}

// authorizeWorkloadClient is go-api's workload token client whose exchange answers a workload token for subject,
// signed by the plane's access key under IssuerURL: the token the authorize caller gate verifies.
func authorizeWorkloadClient(t testing.TB, signer *token.Signer, subject string) *workloadtoken.Client {
	t.Helper()
	exchange := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		claims, err := json.Marshal(contracts.WorkloadTokenClaims{
			Iss: IssuerURL, Aud: authprovision.WorkloadAudience, Sub: subject, PrincipalType: "workload", Jti: uuid.NewString(),
			Iat: now.Unix(), Nbf: now.Unix(), Exp: now.Unix() + 300,
		})
		if err != nil {
			http.Error(w, "claims", http.StatusInternalServerError)
			return
		}
		minted, _, err := signer.Sign(r.Context(), contracts.WorkloadTokenTyp, claims)
		if err != nil {
			http.Error(w, "sign", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": minted, "issued_token_type": workloadtoken.TokenTypeJWT,
			"token_type": "Bearer", "expires_in": 300})
	}))
	t.Cleanup(exchange.Close)
	path := filepath.Join(t.TempDir(), "authorize-bootstrap")
	if err := os.WriteFile(path, []byte(workloadtoken.BootstrapPrefix+random(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := workloadtoken.New(workloadtoken.Config{ExchangeURL: exchange.URL, AllowPlainHTTP: true, Issuer: IssuerURL,
		Subject: workloadtoken.BootstrapCredentialFile(path), Transport: &http.Transport{}})
	if err != nil {
		t.Fatal(err)
	}
	return client
}
