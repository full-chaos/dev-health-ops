package authapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
	"github.com/full-chaos/dev-health-ops/internal/auth/ssodomainproof"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/usertokens"
)

// fakeDomainProofs keeps the store's rules over a map keyed by organization and domain: an issue never replaces a
// verified current proof, a check holds only while the row keeps its digest and state, one verified organization per
// domain, and every read and write is keyed by the organization.
type fakeDomainProofs struct {
	mu      sync.Mutex
	rows    map[[2]string]ssodomainproof.Proof
	calls   int
	checks  int
	err     error
	actors  []ssodomainproof.Actor
	clock   func() time.Time
	issued  []string
	deleted int
}

func newFakeDomainProofs(clock func() time.Time) *fakeDomainProofs {
	return &fakeDomainProofs{rows: map[[2]string]ssodomainproof.Proof{}, clock: clock}
}

func proofKey(org uuid.UUID, domain string) [2]string { return [2]string{org.String(), domain} }

func (f *fakeDomainProofs) put(org uuid.UUID, domain, hash, state string, expires time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := ssodomainproof.Proof{ID: uuid.New(), OrganizationID: org, Domain: domain, TokenHash: hash, State: state, ExpiresAt: expires,
		CreatedAt: f.clock(), UpdatedAt: f.clock()}
	if state == ssodomainproof.StateVerified {
		at := f.clock()
		p.VerifiedAt = &at
	}
	f.rows[proofKey(org, domain)] = p
}

func (f *fakeDomainProofs) row(org uuid.UUID, domain string) (ssodomainproof.Proof, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.rows[proofKey(org, domain)]
	return p, ok
}

func (f *fakeDomainProofs) Get(_ context.Context, org uuid.UUID, domain string) (ssodomainproof.Proof, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return ssodomainproof.Proof{}, f.err
	}
	p, ok := f.rows[proofKey(org, domain)]
	if !ok {
		return ssodomainproof.Proof{}, ssodomainproof.ErrNotFound
	}
	return p, nil
}

func (f *fakeDomainProofs) List(_ context.Context, org uuid.UUID, limit, offset int64) ([]ssodomainproof.Proof, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	var out []ssodomainproof.Proof
	for k, p := range f.rows {
		if k[0] == org.String() {
			out = append(out, p)
		}
	}
	return out, int64(len(out)), f.err
}

func (f *fakeDomainProofs) Issue(_ context.Context, org uuid.UUID, domain, hash string, a ssodomainproof.Actor) (ssodomainproof.Proof, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.actors = append(f.actors, a)
	if f.err != nil {
		return ssodomainproof.Proof{}, f.err
	}
	now := f.clock()
	p, ok := f.rows[proofKey(org, domain)]
	if ok && p.Current(now) {
		return ssodomainproof.Proof{}, ssodomainproof.ErrAlreadyVerified
	}
	if !ok {
		p = ssodomainproof.Proof{ID: uuid.New(), OrganizationID: org, Domain: domain, CreatedAt: now}
	}
	p.TokenHash, p.State, p.CheckedAt, p.VerifiedAt, p.ExpiresAt, p.UpdatedAt = hash, ssodomainproof.StatePending, nil, nil, now.Add(ssodomainproof.PendingWindow), now
	f.rows[proofKey(org, domain)] = p
	f.issued = append(f.issued, hash)
	return p, nil
}

func (f *fakeDomainProofs) RecordCheck(_ context.Context, org uuid.UUID, p ssodomainproof.Proof, res ssodomainproof.Result, a ssodomainproof.Actor) (ssodomainproof.Proof, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.checks++
	f.actors = append(f.actors, a)
	row, ok := f.rows[proofKey(org, p.Domain)]
	if !ok || row.TokenHash != p.TokenHash || row.State != p.State {
		return ssodomainproof.Proof{}, ssodomainproof.ErrChanged
	}
	now := f.clock()
	row.CheckedAt, row.UpdatedAt = &now, now
	switch {
	case res.Outcome == ssodomainproof.Verified:
		for k, other := range f.rows {
			if k[1] == p.Domain && k[0] != org.String() && other.State == ssodomainproof.StateVerified {
				return ssodomainproof.Proof{}, ssodomainproof.ErrClaimed
			}
		}
		row.State, row.VerifiedAt, row.ExpiresAt = ssodomainproof.StateVerified, &now, now.Add(ssodomainproof.VerifiedValidity)
	case res.Outcome == ssodomainproof.NotVerified && row.State == ssodomainproof.StateVerified:
		row.State, row.VerifiedAt, row.ExpiresAt = ssodomainproof.StatePending, nil, now.Add(ssodomainproof.PendingWindow)
	case res.Outcome != ssodomainproof.NotVerified:
		return ssodomainproof.Proof{}, errors.New("an indeterminate check reached the store")
	}
	f.rows[proofKey(org, p.Domain)] = row
	return row, nil
}

func (f *fakeDomainProofs) Delete(_ context.Context, org uuid.UUID, domain string, a ssodomainproof.Actor) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.actors = append(f.actors, a)
	if f.err != nil {
		return f.err
	}
	if _, ok := f.rows[proofKey(org, domain)]; !ok {
		return ssodomainproof.ErrNotFound
	}
	delete(f.rows, proofKey(org, domain))
	f.deleted++
	return nil
}

// fakeTXT answers by lookup name; it counts every lookup.
type fakeTXT struct {
	mu      sync.Mutex
	answers map[string][]string
	err     error
	names   []string
}

func (f *fakeTXT) LookupTXT(_ context.Context, name string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.names = append(f.names, name)
	if f.err != nil {
		return nil, f.err
	}
	answer, ok := f.answers[name]
	if !ok {
		return nil, &net.DNSError{Err: "no such host", Name: name, IsNotFound: true}
	}
	return answer, nil
}

func (f *fakeTXT) lookups() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.names)
}

type domainFixture struct {
	*provFixture
	proofs *fakeDomainProofs
	txt    *fakeTXT
	now    time.Time
	routes int
}

func testLimits(t *testing.T, store httpapi.CounterStore) *Limits {
	t.Helper()
	limits, err := NewLimits(store, testRateLimitSecret)
	if err != nil {
		t.Fatal(err)
	}
	return limits
}

// newDomainFixture mounts the SSO domain proof routes over rows (nil: the embedded document) beside the provisioning
// fixture's users, organizations and workload path.
func newDomainFixture(t *testing.T, rows []byte, store httpapi.CounterStore) *domainFixture {
	t.Helper()
	f := newProvFixtureFor(t, nil, nil)
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	d := &domainFixture{provFixture: f, proofs: newFakeDomainProofs(clock), txt: &fakeTXT{answers: map[string][]string{}}, now: now}
	routes, err := SSODomainProofRoutes(ProvisioningDeps{Users: f.users, Reader: noRows{}, Organizations: f.orgs, ProfileRows: rows,
		Workload: f.w.workload, Logger: slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Meter: sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())).Meter("test")},
		SSODomainProofDeps{Proofs: d.proofs, Resolver: d.txt, Random: rand.Reader, Limits: testLimits(t, store), Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	d.routes = len(routes)
	for _, route := range routes {
		f.mux.Handle(route.Method+" "+route.Pattern, requestid.Middleware(route.Handler))
	}
	return d
}

// domainRows is the embedded document: it holds the four rows.
func domainRows(t *testing.T) []byte {
	t.Helper()
	return nil
}

// domainDocWithoutRows is the embedded document without the four rows.
func domainDocWithoutRows(t *testing.T) []byte {
	t.Helper()
	return embeddedDocWithoutRoutes(t, SSODomainPatterns()...)
}

func newMountedDomainFixture(t *testing.T) *domainFixture {
	t.Helper()
	d := newDomainFixture(t, domainRows(t), httpapi.NewMemoryCounters(nil))
	if d.routes != SSODomainRouteCount() {
		t.Fatalf("%d routes mounted with their rows, want %d", d.routes, SSODomainRouteCount())
	}
	return d
}

func domainBody(org, actor uuid.UUID, domain string) string {
	return encode(map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String(), "domain": domain})
}

func listBody(org, actor uuid.UUID) string {
	return encode(map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String()})
}

type domainRouteCase struct {
	op, path string
	body     func(d *domainFixture, actor uuid.UUID) string
}

func domainRouteCases() []domainRouteCase {
	named := func(d *domainFixture, actor uuid.UUID) string { return domainBody(d.org, actor, "corp.example.test") }
	return []domainRouteCase{
		{opSSODomainIssue, PatternSSODomainIssue, named},
		{opSSODomainVerify, PatternSSODomainVerify, named},
		{opSSODomainList, PatternSSODomainList, func(d *domainFixture, actor uuid.UUID) string { return listBody(d.org, actor) }},
		{opSSODomainDelete, PatternSSODomainDelete, named},
	}
}

func decodeJSON(t *testing.T, response *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &doc); err != nil {
		t.Fatalf("not JSON: %d %s", response.Code, response.Body)
	}
	return doc
}

// The embedded document holds a row for each route, admitting the go-api workload token only, so the four mount on it;
// without the rows (a document that drops them) none mounts and no refusal is raised.
func TestSSODomainRoutesMountOnTheEmbeddedDocument(t *testing.T) {
	if err := SSODomainRowsError(nil); err != nil {
		t.Fatalf("the embedded document lacks an SSO domain proof row: %v", err)
	}
	if d := newDomainFixture(t, nil, httpapi.NewMemoryCounters(nil)); d.routes != SSODomainRouteCount() {
		t.Fatalf("%d SSO domain proof routes mounted on the embedded document, want %d", d.routes, SSODomainRouteCount())
	}
	d := newDomainFixture(t, domainDocWithoutRows(t), httpapi.NewMemoryCounters(nil))
	if d.routes != 0 {
		t.Fatalf("%d SSO domain proof routes mounted without their rows, want none", d.routes)
	}
	for _, c := range domainRouteCases() {
		if response := d.post(c.path, c.body(d, d.owner), nil); response.Code != http.StatusNotFound && response.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s without its row: %d, want the route unmounted", c.op, response.Code)
		}
	}
	if d.proofs.calls != 0 || d.txt.lookups() != 0 {
		t.Fatalf("an unmounted route reached the store (%d) or the resolver (%d)", d.proofs.calls, d.txt.lookups())
	}
}

// Without the shared limits the routes refuse to build: an in-process counter is per replica, so it is no limit.
func TestSSODomainRoutesRefuseToBuildWithoutLimits(t *testing.T) {
	f := newProvFixtureFor(t, nil, nil)
	_, err := SSODomainProofRoutes(ProvisioningDeps{Users: f.users, Reader: noRows{}, Organizations: f.orgs, ProfileRows: domainRows(t), Workload: f.w.workload},
		SSODomainProofDeps{Proofs: newFakeDomainProofs(time.Now), Resolver: &fakeTXT{}, Random: rand.Reader})
	if !errors.Is(err, errNoLimits) {
		t.Fatalf("no limits: %v, want errNoLimits", err)
	}
}

// Only the go-api workload token is served. Every user token, the retired session issuer credential, and a workload
// token with the wrong audience or subject is the one 401 invalid_credentials before any actor, store or resolver read,
// and no token is echoed in an answer or a log line.
func TestSSODomainRoutesRefuseEveryCredentialButTheGoAPIWorkloadToken(t *testing.T) {
	d := newMountedDomainFixture(t)
	tokens := userTokensWithIssuer(t)
	headers := map[string]map[string]string{"session issuer credential": {"Authorization": "Bearer " + compatPrefix + "sso-domain-test"}}
	for _, tok := range tokens {
		headers["user token "+tok.Kind] = map[string]string{"Authorization": "Bearer " + tok.Value}
	}
	headers["workload token, wrong audience"], _ = d.w.mint("workload+jwt", func(c *contracts.WorkloadTokenClaims) { c.Aud = "dev-health-api" })
	headers["workload token, wrong subject"], _ = d.w.mint("workload+jwt", func(c *contracts.WorkloadTokenClaims) { c.Sub = session.WirePrincipalID(uuid.New()) })
	for _, c := range domainRouteCases() {
		for name, header := range headers {
			response := d.post(c.path, c.body(d, d.owner), header)
			if response.Code != http.StatusUnauthorized || reasonOf(t, response) != reasonInvalidCredentials {
				t.Errorf("%s %s: %d %s, want 401 %s", c.op, name, response.Code, response.Body, reasonInvalidCredentials)
			}
			usertokens.NoLeak(t, c.op+" "+name+" body", response.Body.String(), tokens)
		}
	}
	usertokens.NoLeak(t, "logs", d.logs.String(), tokens)
	if d.proofs.calls != 0 || d.users.reads != 0 || d.txt.lookups() != 0 {
		t.Fatalf("a refused credential reached the store (%d), an actor read (%d) or the resolver (%d)", d.proofs.calls, d.users.reads, d.txt.lookups())
	}
	// The positive control: the workload token, an owner of the organization.
	for _, c := range domainRouteCases()[2:3] {
		if response := d.post(c.path, c.body(d, d.owner), nil); response.Code != http.StatusOK {
			t.Fatalf("%s with the workload token: %d %s, want 200", c.op, response.Code, response.Body)
		}
	}
}

// The actor rule is read live: an owner or admin of the organization, or a platform admin. A viewer, and an owner of
// another organization, are refused 403 before any proof is read, so a refused actor learns nothing about the proofs.
func TestSSODomainRoutesRefuseAnActorWhoIsNotAnOwnerOrAdminOfTheOrganization(t *testing.T) {
	d := newMountedDomainFixture(t)
	other := uuid.New()
	d.users.roles[[2]uuid.UUID{d.x, other}] = "owner"
	d.users.states[d.x] = UserState{IsActive: true}
	for _, c := range domainRouteCases() {
		for name, actor := range map[string]uuid.UUID{"viewer": d.viewer, "owner of another organization": d.x, "unknown principal": uuid.New()} {
			response := d.post(c.path, c.body(d, actor), nil)
			if response.Code != http.StatusForbidden {
				t.Errorf("%s %s: %d %s, want 403", c.op, name, response.Code, response.Body)
			}
		}
	}
	if d.proofs.calls != 0 || d.txt.lookups() != 0 || d.orgs.calls != 0 {
		t.Fatalf("a refused actor reached the store (%d), the resolver (%d) or the organization check (%d)", d.proofs.calls, d.txt.lookups(), d.orgs.calls)
	}
	for name, actor := range map[string]uuid.UUID{"owner": d.owner, "admin": d.admin, "platform admin": d.super} {
		if response := d.post(PatternSSODomainList, listBody(d.org, actor), nil); response.Code != http.StatusOK {
			t.Errorf("%s: %d %s, want 200", name, response.Code, response.Body)
		}
	}
}

// An organization that does not exist is 404 organization_not_found for an actor the rule admits (a platform admin),
// before any proof is read.
func TestSSODomainRoutesAnswerAnUnknownOrganizationNotFound(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.orgs.err = identity.ErrOrganizationNotFound
	for _, c := range domainRouteCases() {
		expectRefusal(t, d.post(c.path, c.body(d, d.super), nil), http.StatusNotFound, reasonOrganizationNotFound)
	}
	if d.proofs.calls != 0 || d.txt.lookups() != 0 {
		t.Fatalf("an unknown organization reached the store (%d) or the resolver (%d)", d.proofs.calls, d.txt.lookups())
	}
}

// withoutVolatile drops the members of an error.v1 answer that differ per request.
func withoutVolatile(doc map[string]any) map[string]any {
	delete(doc, "request_id")
	delete(doc, "occurred_at")
	return doc
}

// A proof of another organization reads as no proof: verify and delete of a domain another organization holds a proof
// for answer the same bytes (but the per-request members) as a domain nobody holds, and that proof is untouched.
func TestSSODomainProofOfAnotherOrganizationReadsAsNoProof(t *testing.T) {
	d := newMountedDomainFixture(t)
	other := uuid.New()
	d.proofs.put(other, "held.example.test", ssodomainproof.HashToken("other-org-token"), ssodomainproof.StateVerified, d.now.Add(time.Hour))
	for _, path := range []string{PatternSSODomainVerify, PatternSSODomainDelete} {
		held := d.post(path, domainBody(d.org, d.owner, "held.example.test"), nil)
		none := d.post(path, domainBody(d.org, d.owner, "nobody.example.test"), nil)
		if held.Code != http.StatusNotFound || none.Code != http.StatusNotFound {
			t.Fatalf("%s: %d and %d, want 404 for both", path, held.Code, none.Code)
		}
		a, b := withoutVolatile(decodeJSON(t, held)), withoutVolatile(decodeJSON(t, none))
		ja, _ := json.Marshal(a)
		jb, _ := json.Marshal(b)
		if !bytes.Equal(ja, jb) || a["reason_code"] != reasonSSODomainProofNotFound {
			t.Errorf("%s: another organization's proof answers %s, no proof answers %s", path, ja, jb)
		}
		if strings.Contains(held.Body.String(), other.String()) {
			t.Errorf("%s names the other organization: %s", path, held.Body)
		}
	}
	if p, ok := d.proofs.row(other, "held.example.test"); !ok || p.State != ssodomainproof.StateVerified {
		t.Fatalf("the other organization's proof changed: %+v %v", p, ok)
	}
	if d.txt.lookups() != 0 {
		t.Fatalf("a proof of another organization was looked up %d times", d.txt.lookups())
	}
}

var base64URLToken = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)

// Issue answers the record to publish and stores only the token's digest: the token is 32 random bytes in unpadded
// base64url, the stored hash is its SHA-256, two issues give two tokens, and no token is in a log line or an audit actor.
func TestSSODomainIssueStoresOnlyTheTokenDigest(t *testing.T) {
	d := newMountedDomainFixture(t)
	var tokens []string
	for i := 0; i < 2; i++ {
		response := d.post(PatternSSODomainIssue, domainBody(d.org, d.owner, " Corp.Example.Test. "), nil)
		if response.Code != http.StatusOK {
			t.Fatalf("issue: %d %s", response.Code, response.Body)
		}
		doc := decodeJSON(t, response)
		value, _ := doc["record_value"].(string)
		token := strings.TrimPrefix(value, "devhealth-sso=")
		if doc["domain"] != "corp.example.test" || doc["record_name"] != "_devhealth-sso.corp.example.test" || !strings.HasPrefix(value, "devhealth-sso=") ||
			!base64URLToken.MatchString(token) || doc["state"] != ssodomainproof.StatePending {
			t.Fatalf("issue answer %s", response.Body)
		}
		if p, ok := d.proofs.row(d.org, "corp.example.test"); !ok || p.TokenHash != ssodomainproof.HashToken(token) {
			t.Fatalf("stored hash %q, want the SHA-256 of the answered token", p.TokenHash)
		}
		if strings.Contains(d.logs.String(), token) {
			t.Fatal("the token is in a log line")
		}
		tokens = append(tokens, token)
	}
	if tokens[0] == tokens[1] {
		t.Fatal("two issues gave one token")
	}
	if len(d.proofs.actors) != 2 || d.proofs.actors[0].PrincipalID == nil || *d.proofs.actors[0].PrincipalID != d.owner || d.proofs.actors[0].Caller.Workload == nil {
		t.Fatalf("the store did not get the actor and the workload caller: %+v", d.proofs.actors)
	}
}

// The token comes from the injected source: a source that fails is 503 and nothing is stored.
func TestSSODomainIssueWithAFailingRandomSourceStoresNothing(t *testing.T) {
	f := newProvFixtureFor(t, nil, nil)
	proofs := newFakeDomainProofs(time.Now)
	routes, err := SSODomainProofRoutes(ProvisioningDeps{Users: f.users, Reader: noRows{}, Organizations: f.orgs, ProfileRows: domainRows(t), Workload: f.w.workload,
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil))},
		SSODomainProofDeps{Proofs: proofs, Resolver: &fakeTXT{}, Random: iotestErrReader{}, Limits: testLimits(t, httpapi.NewMemoryCounters(nil))})
	if err != nil || len(routes) != SSODomainRouteCount() {
		t.Fatalf("routes %d, err %v", len(routes), err)
	}
	for _, route := range routes {
		f.mux.Handle(route.Method+" "+route.Pattern, requestid.Middleware(route.Handler))
	}
	expectRefusal(t, f.post(PatternSSODomainIssue, domainBody(f.org, f.owner, "corp.example.test"), nil), http.StatusServiceUnavailable, reasonDependency)
	if proofs.calls != 0 {
		t.Fatalf("a failed token reached the store %d times", proofs.calls)
	}
}

type iotestErrReader struct{}

func (iotestErrReader) Read([]byte) (int, error) { return 0, errors.New("no entropy") }

// The public-name rule runs on every route that names a domain, before any actor, organization or store read: a name
// the checker would refuse is never stored.
func TestSSODomainRoutesRefuseANonPublicNameBeforeAnyRead(t *testing.T) {
	d := newMountedDomainFixture(t)
	for _, name := range []string{"corp.local", "printer.corp", "x.internal", "localhost", "example", "192.0.2.10", "10.0.0.1.", "a_b.example.test",
		"-a.example.test", "bücher.example.test", "", strings.Repeat("a", 64) + ".example.test", "1.2.3.4.5.6"} {
		for _, path := range []string{PatternSSODomainIssue, PatternSSODomainVerify, PatternSSODomainDelete} {
			response := d.post(path, domainBody(d.org, d.owner, name), nil)
			want := reasonSSODomainNotPublic
			if name == "" {
				want = reasonMalformed
			}
			expectRefusal(t, response, http.StatusBadRequest, want)
		}
	}
	if d.proofs.calls != 0 || d.users.reads != 0 || d.txt.lookups() != 0 {
		t.Fatalf("a non-public name reached the store (%d), an actor read (%d) or the resolver (%d)", d.proofs.calls, d.users.reads, d.txt.lookups())
	}
}

// An issue never replaces a verified, current proof; a pending proof is re-issued with a new digest.
func TestSSODomainIssueKeepsAVerifiedProofAndRotatesAPendingOne(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.proofs.put(d.org, "kept.example.test", ssodomainproof.HashToken("kept"), ssodomainproof.StateVerified, d.now.Add(time.Hour))
	expectRefusal(t, d.post(PatternSSODomainIssue, domainBody(d.org, d.owner, "kept.example.test"), nil), http.StatusConflict, reasonSSODomainAlreadyVerified)
	if p, _ := d.proofs.row(d.org, "kept.example.test"); p.TokenHash != ssodomainproof.HashToken("kept") || p.State != ssodomainproof.StateVerified {
		t.Fatalf("the verified proof changed: %+v", p)
	}
	d.proofs.put(d.org, "pending.example.test", ssodomainproof.HashToken("old"), ssodomainproof.StatePending, d.now.Add(time.Hour))
	if response := d.post(PatternSSODomainIssue, domainBody(d.org, d.owner, "pending.example.test"), nil); response.Code != http.StatusOK {
		t.Fatalf("re-issue of a pending proof: %d %s", response.Code, response.Body)
	}
	if p, _ := d.proofs.row(d.org, "pending.example.test"); p.TokenHash == ssodomainproof.HashToken("old") {
		t.Fatal("a re-issue kept the old digest")
	}
}

// issueAndPublish issues a proof for domain and publishes its record in the fake DNS.
func (d *domainFixture) issueAndPublish(t *testing.T, domain string) string {
	t.Helper()
	response := d.post(PatternSSODomainIssue, domainBody(d.org, d.owner, domain), nil)
	if response.Code != http.StatusOK {
		t.Fatalf("issue %s: %d %s", domain, response.Code, response.Body)
	}
	value, _ := decodeJSON(t, response)["record_value"].(string)
	d.txt.answers["_devhealth-sso."+domain+"."] = []string{"v=spf1 -all", value}
	return value
}

// Verify writes what the lookup found: a matching record verifies the proof for a year, a missing record or a wrong
// token leaves it pending with checked_at and the reason, and a record that is gone lapses a verified proof.
func TestSSODomainVerifyRecordsWhatTheLookupFound(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.issueAndPublish(t, "ok.example.test")
	response := d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "ok.example.test"), nil)
	doc := decodeJSON(t, response)
	if response.Code != http.StatusOK || doc["outcome"] != outcomeVerified || doc["state"] != ssodomainproof.StateVerified || doc["reason"] != nil ||
		doc["expires_at"] != wireTime(d.now.Add(ssodomainproof.VerifiedValidity)) {
		t.Fatalf("a published record: %d %s", response.Code, response.Body)
	}
	d.issueAndPublish(t, "wrong.example.test")
	d.txt.answers["_devhealth-sso.wrong.example.test."] = []string{"devhealth-sso=not-the-token"}
	d.post(PatternSSODomainIssue, domainBody(d.org, d.owner, "absent.example.test"), nil)
	for domain, reason := range map[string]string{"wrong.example.test": "mismatch", "absent.example.test": "no_record"} {
		response := d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, domain), nil)
		doc := decodeJSON(t, response)
		if response.Code != http.StatusOK || doc["outcome"] != outcomeNotVerified || doc["reason"] != reason || doc["state"] != ssodomainproof.StatePending ||
			doc["checked_at"] == nil || doc["verified_at"] != nil {
			t.Errorf("%s: %d %s, want not_verified %s, pending, checked", domain, response.Code, response.Body, reason)
		}
	}
	delete(d.txt.answers, "_devhealth-sso.ok.example.test.")
	response = d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "ok.example.test"), nil)
	doc = decodeJSON(t, response)
	if response.Code != http.StatusOK || doc["outcome"] != outcomeNotVerified || doc["state"] != ssodomainproof.StatePending || doc["verified_at"] != nil {
		t.Fatalf("a verified proof whose record is gone: %d %s, want it lapsed to pending", response.Code, response.Body)
	}
	for _, name := range d.txt.names {
		if !strings.HasPrefix(name, "_devhealth-sso.") || !strings.HasSuffix(name, ".example.test.") {
			t.Errorf("lookup name %q is not the rooted record name", name)
		}
	}
}

// A lookup that fails (SERVFAIL, a timeout, any error) changes nothing: outcome indeterminate, no store write, and the
// error text, which can name the resolver, is in neither the answer nor the log.
func TestSSODomainVerifyIndeterminateWritesNothingAndEchoesNoError(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.issueAndPublish(t, "flaky.example.test")
	before, _ := d.proofs.row(d.org, "flaky.example.test")
	const resolverAddress = "192.0.2.53:53"
	d.txt.err = &net.DNSError{Err: "server misbehaving", Name: "_devhealth-sso.flaky.example.test.", Server: resolverAddress, IsTemporary: true}
	response := d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "flaky.example.test"), nil)
	doc := decodeJSON(t, response)
	if response.Code != http.StatusOK || doc["outcome"] != outcomeIndeterminate || doc["state"] != ssodomainproof.StatePending {
		t.Fatalf("a failed lookup: %d %s", response.Code, response.Body)
	}
	if d.proofs.checks != 0 {
		t.Fatalf("an indeterminate check was written %d times", d.proofs.checks)
	}
	if after, _ := d.proofs.row(d.org, "flaky.example.test"); after.UpdatedAt != before.UpdatedAt || after.CheckedAt != nil {
		t.Fatalf("an indeterminate check moved the proof: %+v", after)
	}
	for where, text := range map[string]string{"answer": response.Body.String(), "log": d.logs.String()} {
		if strings.Contains(text, "192.0.2.53") || strings.Contains(text, "server misbehaving") {
			t.Errorf("the %s carries the lookup error: %s", where, text)
		}
	}
}

// A pending token past its window lapses unseen: no lookup is made.
func TestSSODomainVerifyOfAnExpiredPendingTokenMakesNoLookup(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.proofs.put(d.org, "old.example.test", ssodomainproof.HashToken("old"), ssodomainproof.StatePending, d.now.Add(-time.Second))
	response := d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "old.example.test"), nil)
	doc := decodeJSON(t, response)
	if response.Code != http.StatusOK || doc["outcome"] != outcomeNotVerified || doc["reason"] != "expired" {
		t.Fatalf("an expired pending token: %d %s", response.Code, response.Body)
	}
	if d.txt.lookups() != 0 {
		t.Fatalf("an expired pending token was looked up %d times", d.txt.lookups())
	}
}

// One verified organization per domain: a verify of a domain another organization holds verified is 409
// sso_domain_claimed, the proof stays pending, and the answer names no organization.
func TestSSODomainVerifyOfADomainAnotherOrganizationHoldsIsClaimed(t *testing.T) {
	d := newMountedDomainFixture(t)
	other := uuid.New()
	d.proofs.put(other, "shared.example.test", ssodomainproof.HashToken("first"), ssodomainproof.StateVerified, d.now.Add(time.Hour))
	d.issueAndPublish(t, "shared.example.test")
	response := d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "shared.example.test"), nil)
	expectRefusal(t, response, http.StatusConflict, reasonSSODomainClaimed)
	if strings.Contains(response.Body.String(), other.String()) {
		t.Fatalf("the refusal names the other organization: %s", response.Body)
	}
	if p, _ := d.proofs.row(d.org, "shared.example.test"); p.State != ssodomainproof.StatePending {
		t.Fatalf("the second organization's proof is %s, want pending", p.State)
	}
	if p, _ := d.proofs.row(other, "shared.example.test"); p.State != ssodomainproof.StateVerified {
		t.Fatalf("the first organization's proof is %s, want verified", p.State)
	}
}

// The verify budget is per organization: the 11th verify of one organization in the window is 429 with no lookup,
// another organization still verifies, and issue, list and delete spend nothing.
func TestSSODomainVerifyBudgetIsPerOrganization(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.issueAndPublish(t, "budget.example.test")
	for i := 0; i < 5; i++ {
		d.post(PatternSSODomainList, listBody(d.org, d.owner), nil)
	}
	for i := 0; i < ssoDomainVerifyLimit.Count; i++ {
		if response := d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "budget.example.test"), nil); response.Code != http.StatusOK {
			t.Fatalf("verify %d: %d %s", i+1, response.Code, response.Body)
		}
	}
	lookups := d.txt.lookups()
	expectRefusal(t, d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "budget.example.test"), nil), http.StatusTooManyRequests, reasonRateLimited)
	if d.txt.lookups() != lookups {
		t.Fatal("a verify past the budget made a lookup")
	}
	other := uuid.New()
	if response := d.post(PatternSSODomainVerify, domainBody(other, d.super, "budget.example.test"), nil); response.Code != http.StatusNotFound {
		t.Fatalf("another organization's first verify: %d %s, want it admitted (404: it holds no proof)", response.Code, response.Body)
	}
}

// A limits store that fails is 503, never a pass: no proof is read and no lookup is made.
func TestSSODomainVerifyWithAFailingLimitsStoreIsUnavailable(t *testing.T) {
	d := newDomainFixture(t, domainRows(t), failingStore{})
	d.proofs.put(d.org, "down.example.test", ssodomainproof.HashToken("t"), ssodomainproof.StatePending, d.now.Add(time.Hour))
	expectRefusal(t, d.post(PatternSSODomainVerify, domainBody(d.org, d.owner, "down.example.test"), nil), http.StatusServiceUnavailable, reasonDependency)
	if d.proofs.calls != 0 || d.txt.lookups() != 0 {
		t.Fatalf("a failed charge reached the store (%d) or the resolver (%d)", d.proofs.calls, d.txt.lookups())
	}
}

// List returns the organization's proofs only, never a digest or a token; delete removes the organization's proof only.
func TestSSODomainListAndDeleteAreOrganizationScoped(t *testing.T) {
	d := newMountedDomainFixture(t)
	other := uuid.New()
	d.proofs.put(other, "theirs.example.test", ssodomainproof.HashToken("theirs"), ssodomainproof.StatePending, d.now.Add(time.Hour))
	d.issueAndPublish(t, "mine.example.test")
	response := d.post(PatternSSODomainList, listBody(d.org, d.owner), nil)
	doc := decodeJSON(t, response)
	items, _ := doc["items"].([]any)
	if response.Code != http.StatusOK || len(items) != 1 || items[0].(map[string]any)["domain"] != "mine.example.test" || doc["total"] != float64(1) {
		t.Fatalf("list: %d %s", response.Code, response.Body)
	}
	p, _ := d.proofs.row(d.org, "mine.example.test")
	if strings.Contains(response.Body.String(), p.TokenHash) || strings.Contains(response.Body.String(), "token") {
		t.Fatalf("the list carries a digest or a token member: %s", response.Body)
	}
	if response := d.post(PatternSSODomainDelete, domainBody(d.org, d.owner, "mine.example.test"), nil); response.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", response.Code, response.Body)
	}
	if _, ok := d.proofs.row(d.org, "mine.example.test"); ok {
		t.Fatal("the proof is still there")
	}
	if _, ok := d.proofs.row(other, "theirs.example.test"); !ok {
		t.Fatal("another organization's proof was deleted")
	}
	expectRefusal(t, d.post(PatternSSODomainDelete, domainBody(d.org, d.owner, "mine.example.test"), nil), http.StatusNotFound, reasonSSODomainProofNotFound)
}

// A store fault is 503 store_unavailable; its text is never in the answer.
func TestSSODomainStoreFaultIsUnavailable(t *testing.T) {
	d := newMountedDomainFixture(t)
	d.proofs.err = errors.New("store down at 192.0.2.99")
	for _, c := range domainRouteCases() {
		response := d.post(c.path, c.body(d, d.owner), nil)
		expectRefusal(t, response, http.StatusServiceUnavailable, reasonStoreUnavailable)
		if strings.Contains(response.Body.String(), "192.0.2.99") {
			t.Errorf("%s: the answer carries the store error: %s", c.op, response.Body)
		}
	}
}

// A request with no Authorization header is 404 while the routes are not mounted (no rows) and the one 401
// invalid_credentials once they mount, before any actor, store or resolver read.
func TestSSODomainRoutesWithNoBearerAre404WhileDarkAnd401Mounted(t *testing.T) {
	dark := newDomainFixture(t, domainDocWithoutRows(t), httpapi.NewMemoryCounters(nil))
	mounted := newMountedDomainFixture(t)
	for _, c := range domainRouteCases() {
		if response := dark.post(c.path, c.body(dark, dark.owner), map[string]string{}); response.Code != http.StatusNotFound {
			t.Errorf("%s dark, no bearer: %d %s, want 404", c.op, response.Code, response.Body)
		}
		response := mounted.post(c.path, c.body(mounted, mounted.owner), map[string]string{})
		if response.Code != http.StatusUnauthorized || reasonOf(t, response) != reasonInvalidCredentials {
			t.Errorf("%s mounted, no bearer: %d %s, want 401 %s", c.op, response.Code, response.Body, reasonInvalidCredentials)
		}
	}
	if mounted.proofs.calls != 0 || mounted.users.reads != 0 || mounted.txt.lookups() != 0 {
		t.Fatalf("a request with no bearer reached the store (%d), an actor read (%d) or the resolver (%d)",
			mounted.proofs.calls, mounted.users.reads, mounted.txt.lookups())
	}
}
