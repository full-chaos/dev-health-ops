package authapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/usertokens"
)

type fakeOrgWriter struct {
	profiles, skips int
	id              uuid.UUID
	profile         org.Profile
	ifRevision      *int64
	actor           org.Actor
	err             error
	noop            bool
	stored          org.StoredProfile
	at              time.Time
}

func (f *fakeOrgWriter) UpdateProfileAuthorized(ctx context.Context, id uuid.UUID, p org.Profile, ifRevision *int64, a org.Actor, authz org.Authorize) (org.StoredProfile, bool, error) {
	f.profiles++
	f.id, f.profile, f.ifRevision, f.actor = id, p, ifRevision, a
	if authz == nil {
		return org.StoredProfile{}, false, org.ErrDenied
	}
	if err := authz(ctx, audit.TxOps{}, id); err != nil {
		return org.StoredProfile{}, false, err
	}
	if f.err != nil {
		return org.StoredProfile{}, false, f.err
	}
	return f.stored, !f.noop, nil
}

func (f *fakeOrgWriter) SkipOnboardingIntegrationAuthorized(ctx context.Context, id uuid.UUID, a org.Actor, authz org.Authorize) (time.Time, bool, error) {
	f.skips++
	f.id, f.actor = id, a
	if authz == nil {
		return time.Time{}, false, org.ErrDenied
	}
	if err := authz(ctx, audit.TxOps{}, id); err != nil {
		return time.Time{}, false, err
	}
	if f.err != nil {
		return time.Time{}, false, f.err
	}
	return f.at, !f.noop, nil
}

func (f *fakeOrgWriter) calls() int { return f.profiles + f.skips }

type orgWriteRouteCase struct {
	op, path string
	body     func(f *provFixture, actor uuid.UUID) string
}

func orgWriteRouteCases() []orgWriteRouteCase {
	return []orgWriteRouteCase{
		{opOrgProfile, PatternOrgProfile, func(f *provFixture, actor uuid.UUID) string {
			return encode(map[string]any{"organization_id": f.org.String(), "actor_principal_id": actor.String(), "name": "Acme"})
		}},
		{opOrgOnboardingSkip, PatternOrgOnboardingSkip, func(f *provFixture, actor uuid.UUID) string {
			return encode(map[string]any{"organization_id": f.org.String(), "actor_principal_id": actor.String()})
		}},
	}
}

// orgWriteDoc is the embedded endpoint-profile document (nil), which holds the two organization write rows.
func orgWriteDoc(t testing.TB) []byte {
	t.Helper()
	return nil
}

func TestOrgWriteRoutesAreWorkloadOperationsWithTheirRows(t *testing.T) {
	if !slicesEqual(OrgWritePatterns(), []string{"/internal/v1/organizations/profile", "/internal/v1/organizations/onboarding/skip-integration"}) {
		t.Fatalf("OrgWritePatterns = %v", OrgWritePatterns())
	}
	for _, c := range orgWriteRouteCases() {
		if !orgWriteOperations[c.op] || workloadOperations[c.op] {
			t.Errorf("%s: orgWriteOperations %v, workloadOperations %v; want the org write set only", c.op, orgWriteOperations[c.op], workloadOperations[c.op])
		}
	}
	if err := OrgWriteRowsError(orgWriteDoc(t)); err != nil {
		t.Fatalf("the embedded document: %v", err)
	}
}

// The embedded document holds both organization write rows, each admitting exactly the go-api workload token: the routes
// mount on it, both together, and serve the go-api workload token.
func TestOrgWriteRoutesMountOnTheEmbeddedDocument(t *testing.T) {
	t.Parallel()
	if err := OrgWriteRowsError(nil); err != nil {
		t.Fatalf("OrgWriteRowsError(embedded) = %v, want nil", err)
	}
	f := newProvFixtureFor(t, nil, nil)
	routes, err := OrgWriteRoutes(ProvisioningDeps{Users: f.users, Reader: noRows{}, Organizations: f.orgs}, f.orgWriter)
	if err != nil || len(routes) != OrgWriteRouteCount() {
		t.Fatalf("embedded document: %d routes, err %v; want %d and no error", len(routes), err, OrgWriteRouteCount())
	}
	for _, c := range orgWriteRouteCases() {
		if response := f.post(c.path, c.body(f, f.owner), nil); response.Code != http.StatusOK {
			t.Errorf("%s with the embedded document: %d %s, want 200", c.op, response.Code, response.Body)
		}
	}
	if f.orgWriter.calls() != OrgWriteRouteCount() {
		t.Fatalf("store calls %d, want %d", f.orgWriter.calls(), OrgWriteRouteCount())
	}
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestOrgWriteRoutesAcceptTheGoAPIWorkloadToken(t *testing.T) {
	t.Parallel()
	for _, c := range orgWriteRouteCases() {
		f := newProvFixtureFor(t, orgWriteDoc(t), nil)
		expectRefusal(t, f.post(c.path, "{}", nil), http.StatusBadRequest, reasonMalformed)
		if f.orgWriter.calls() != 0 {
			t.Fatalf("%s: a {} body reached the store", c.op)
		}
		if response := f.post(c.path, c.body(f, f.owner), nil); response.Code != http.StatusOK {
			t.Fatalf("%s: %d %s, want 200", c.op, response.Code, response.Body)
		}
		if f.orgWriter.calls() != 1 || f.orgWriter.id != f.org || f.orgWriter.actor.PrincipalID == nil || *f.orgWriter.actor.PrincipalID != f.owner {
			t.Fatalf("%s: store calls %d, id %v, actor %v", c.op, f.orgWriter.calls(), f.orgWriter.id, f.orgWriter.actor.PrincipalID)
		}
		// The auth row is projected from go-api's row before the write (EnsureOrganization), as on every provisioning verb.
		if f.orgs.calls != 1 || f.orgs.last != f.org {
			t.Fatalf("%s: EnsureOrganization calls %d (last %v), want 1 for the organization", c.op, f.orgs.calls, f.orgs.last)
		}
	}
}

func TestOrgWriteRoutesRefuseUserTokens(t *testing.T) {
	t.Parallel()
	tokens := userTokensWithIssuer(t)
	f := newProvFixtureFor(t, orgWriteDoc(t), nil)
	for _, c := range orgWriteRouteCases() {
		for _, tok := range tokens {
			response := f.post(c.path, c.body(f, f.owner), map[string]string{"Authorization": "Bearer " + tok.Value})
			if response.Code != http.StatusUnauthorized || !strings.Contains(response.Body.String(), reasonInvalidCredentials) {
				t.Errorf("%s %s: %d %s, want 401 %s", c.op, tok.Kind, response.Code, response.Body, reasonInvalidCredentials)
			}
			usertokens.NoLeak(t, c.op+" "+tok.Kind+" body", response.Body.String(), tokens)
		}
	}
	usertokens.NoLeak(t, "logs", f.logs.String(), tokens)
	if f.orgWriter.calls() != 0 || f.users.reads != 0 || f.w.keys.reads != 0 {
		t.Fatalf("a user token reached the store (%d), an actor (%d) or the key set (%d)", f.orgWriter.calls(), f.users.reads, f.w.keys.reads)
	}
}

func TestOrgWriteRoutesMountOnlyWithTheirRows(t *testing.T) {
	t.Parallel()
	for _, c := range orgWriteRouteCases() {
		var others []string
		for _, other := range orgWriteRouteCases() {
			if other.path != c.path {
				others = append(others, other.path)
			}
		}
		f := newProvFixtureFor(t, embeddedDocWithoutRoutes(t, others...), nil)
		for _, other := range orgWriteRouteCases() {
			if response := f.post(other.path, other.body(f, f.owner), nil); response.Code != http.StatusNotFound && response.Code != http.StatusMethodNotAllowed {
				t.Fatalf("with the %s row alone, %s: %d, want both routes unmounted", c.op, other.op, response.Code)
			}
		}
		if f.orgWriter.calls() != 0 {
			t.Fatalf("with the %s row alone a route reached the store", c.op)
		}
	}
}

// The profile route's actor rule is go-api's: a superuser, or an owner or admin of the organization; it runs before any
// row is read and again under the lock.
func TestOrgProfileActorRule(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgWriteDoc(t), nil)
	expectRefusal(t, f.post(PatternOrgProfile, orgWriteRouteCases()[0].body(f, f.viewer), nil), http.StatusForbidden, reasonAdminRequired)
	expectRefusal(t, f.post(PatternOrgProfile, orgWriteRouteCases()[0].body(f, f.x), nil), http.StatusForbidden, reasonDeactivated)
	if f.orgWriter.calls() != 0 || f.orgs.calls != 0 {
		t.Fatalf("a refused actor reached the store (%d) or the organization (%d)", f.orgWriter.calls(), f.orgs.calls)
	}
	for _, actor := range []uuid.UUID{f.owner, f.admin, f.super} {
		if response := f.post(PatternOrgProfile, orgWriteRouteCases()[0].body(f, actor), nil); response.Code != http.StatusOK {
			t.Errorf("actor %v: %d %s", actor, response.Code, response.Body)
		}
	}
	f.users.inTx = &fakeProvUsers{states: map[uuid.UUID]UserState{f.owner: {IsActive: true}}, roles: map[[2]uuid.UUID]string{{f.owner, f.org}: "viewer"}}
	expectRefusal(t, f.post(PatternOrgProfile, orgWriteRouteCases()[0].body(f, f.owner), nil), http.StatusForbidden, reasonAdminRequired)
}

// An organization the auth store cannot project is refused before the write.
func TestOrgWriteRoutesRefuseAnOrganizationTheyCannotProject(t *testing.T) {
	t.Parallel()
	for _, c := range orgWriteRouteCases() {
		f := newProvFixtureFor(t, orgWriteDoc(t), nil)
		f.orgs.err = identity.ErrOrganizationNotFound
		expectRefusal(t, f.post(c.path, c.body(f, f.owner), nil), http.StatusNotFound, reasonOrganizationNotFound)
		if f.orgWriter.calls() != 0 {
			t.Fatalf("%s: an unprojectable organization reached the store", c.op)
		}
	}
}

// The onboarding rule is go-api's: an active account with a membership, any role; a superuser that is no member is
// refused.
func TestOrgOnboardingSkipMemberRule(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgWriteDoc(t), nil)
	body := orgWriteRouteCases()[1].body
	expectRefusal(t, f.post(PatternOrgOnboardingSkip, body(f, f.super), nil), http.StatusForbidden, reasonMembershipRequired)
	expectRefusal(t, f.post(PatternOrgOnboardingSkip, body(f, f.x), nil), http.StatusForbidden, reasonDeactivated)
	if f.orgWriter.calls() != 0 || f.orgs.calls != 0 {
		t.Fatalf("a refused actor reached the store (%d) or the organization (%d)", f.orgWriter.calls(), f.orgs.calls)
	}
	for _, actor := range []uuid.UUID{f.viewer, f.admin, f.owner} {
		if response := f.post(PatternOrgOnboardingSkip, body(f, actor), nil); response.Code != http.StatusOK {
			t.Errorf("member %v: %d %s", actor, response.Code, response.Body)
		}
	}
	f.users.inTx = &fakeProvUsers{states: map[uuid.UUID]UserState{f.viewer: {IsActive: true}}, roles: map[[2]uuid.UUID]string{}}
	expectRefusal(t, f.post(PatternOrgOnboardingSkip, body(f, f.viewer), nil), http.StatusForbidden, reasonMembershipRequired)
	f.users.states[f.target] = UserState{IsActive: false}
	f.users.roles[[2]uuid.UUID{f.target, f.org}] = "viewer"
	expectRefusal(t, f.post(PatternOrgOnboardingSkip, body(f, f.target), nil), http.StatusForbidden, reasonDeactivated)
}

// The name is go-api's rule, checked before any row is read; the body is strict.
func TestOrgProfileRefusesABadBodyBeforeAnyRead(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgWriteDoc(t), nil)
	base := map[string]any{"organization_id": f.org.String(), "actor_principal_id": f.owner.String()}
	with := func(k string, v any) string {
		body := map[string]any{}
		for key, value := range base {
			body[key] = value
		}
		body[k] = v
		return encode(body)
	}
	expectRefusal(t, f.post(PatternOrgProfile, with("name", ""), nil), http.StatusUnprocessableEntity, reasonNameInvalid)
	expectRefusal(t, f.post(PatternOrgProfile, with("name", strings.Repeat("é", 256)), nil), http.StatusUnprocessableEntity, reasonNameInvalid)
	expectRefusal(t, f.post(PatternOrgProfile, with("name", 7), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgProfile, with("tier", "enterprise"), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgProfile, with("if_revision", -1), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgProfile, encode(base), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgProfile, with("name", nil), nil), http.StatusBadRequest, reasonMalformed)
	if f.orgWriter.calls() != 0 || f.users.reads != 0 {
		t.Fatalf("a refused body reached the store (%d) or an actor (%d)", f.orgWriter.calls(), f.users.reads)
	}
	for _, name := range []string{strings.Repeat("é", 255), "  padded  "} {
		if response := f.post(PatternOrgProfile, with("name", name), nil); response.Code != http.StatusOK {
			t.Fatalf("name of %d code points: %d %s", len([]rune(name)), response.Code, response.Body)
		}
		if got := *f.orgWriter.profile.Name; got != name {
			t.Fatalf("the store got %q, want the name as given", got)
		}
	}
}

// The profile route passes the members it was given (a missing one is nil: keep) and answers the stored profile.
func TestOrgProfilePassesTheFieldsAndAnswersTheStoredProfile(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgWriteDoc(t), nil)
	description := "About"
	f.orgWriter.stored = org.StoredProfile{Name: "Kept", Description: &description}
	body := encode(map[string]any{"organization_id": f.org.String(), "actor_principal_id": f.owner.String(), "description": "About", "if_revision": 4})
	response := f.post(PatternOrgProfile, body, nil)
	if response.Code != http.StatusOK {
		t.Fatalf("%d %s", response.Code, response.Body)
	}
	if f.orgWriter.profile.Name != nil || f.orgWriter.profile.Description == nil || *f.orgWriter.profile.Description != "About" ||
		f.orgWriter.ifRevision == nil || *f.orgWriter.ifRevision != 4 {
		t.Fatalf("store got %+v, if_revision %v", f.orgWriter.profile, f.orgWriter.ifRevision)
	}
	var answer map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if answer["organization_id"] != f.org.String() || answer["name"] != "Kept" || answer["description"] != "About" || answer["changed"] != true || len(answer) != 4 {
		t.Fatalf("answer = %v", answer)
	}
	f.orgWriter.noop = true
	if response := f.post(PatternOrgProfile, body, nil); !strings.Contains(response.Body.String(), `"changed":false`) {
		t.Fatalf("no-op answer = %s", response.Body)
	}
}

func TestOrgOnboardingSkipAnswersTheStamp(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgWriteDoc(t), nil)
	f.orgWriter.at = time.Date(2026, 1, 2, 3, 4, 5, 6000, time.FixedZone("x", 3600))
	response := f.post(PatternOrgOnboardingSkip, orgWriteRouteCases()[1].body(f, f.viewer), nil)
	var answer map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil || response.Code != http.StatusOK {
		t.Fatalf("%d %s %v", response.Code, response.Body, err)
	}
	if answer["onboarding_integration_skipped_at"] != "2026-01-02T02:04:05.000006Z" || answer["changed"] != true || len(answer) != 3 {
		t.Fatalf("answer = %v", answer)
	}
}

func TestOrgWriteRoutesMapStoreErrors(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		err    error
		status int
		reason string
	}{
		{org.ErrNotFound, http.StatusNotFound, reasonOrganizationNotFound},
		{org.ErrRevisionConflict, http.StatusConflict, reasonStateChanged},
		{org.ErrProfileNameInvalid, http.StatusUnprocessableEntity, reasonNameInvalid},
		{org.ErrProfileEmpty, http.StatusBadRequest, reasonMalformed},
		{org.ErrStore, http.StatusServiceUnavailable, reasonStoreUnavailable},
		{errors.New("boom"), http.StatusServiceUnavailable, reasonStoreUnavailable},
	} {
		f := newProvFixtureFor(t, orgWriteDoc(t), nil)
		f.orgWriter.err = c.err
		expectRefusal(t, f.post(PatternOrgProfile, orgWriteRouteCases()[0].body(f, f.owner), nil), c.status, c.reason)
		expectRefusal(t, f.post(PatternOrgOnboardingSkip, orgWriteRouteCases()[1].body(f, f.owner), nil), c.status, c.reason)
	}
}
