package authapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/usertokens"
)

type fakeOrgAdminWriter struct {
	admins, tiers int
	id            uuid.UUID
	patch         org.AdminPatch
	ifRevision    *int64
	actor         org.Actor
	tier          org.TierApply
	err           error
	noop          bool
	stored        org.StoredAdmin
	storedTier    org.StoredTier
}

func (f *fakeOrgAdminWriter) UpdateAdminAuthorized(ctx context.Context, id uuid.UUID, p org.AdminPatch, ifRevision *int64, a org.Actor, authz org.Authorize) (org.StoredAdmin, bool, error) {
	f.admins++
	f.id, f.patch, f.ifRevision, f.actor = id, p, ifRevision, a
	if authz == nil {
		return org.StoredAdmin{}, false, org.ErrDenied
	}
	if err := authz(ctx, audit.TxOps{}, id); err != nil {
		return org.StoredAdmin{}, false, err
	}
	if f.err != nil {
		return org.StoredAdmin{}, false, f.err
	}
	if f.stored.Settings == "" {
		f.stored.Settings = "{}" // the column is NOT NULL, default '{}'
	}
	return f.stored, !f.noop, nil
}

func (f *fakeOrgAdminWriter) ApplyTier(_ context.Context, id uuid.UUID, in org.TierApply, a org.Actor) (org.StoredTier, bool, bool, error) {
	f.tiers++
	f.id, f.tier, f.actor = id, in, a
	if f.err != nil {
		return org.StoredTier{}, false, false, f.err
	}
	return f.storedTier, !f.noop, !f.noop, nil
}

func (f *fakeOrgAdminWriter) calls() int { return f.admins + f.tiers }

func orgAdminWriteRouteCases() []orgWriteRouteCase {
	return []orgWriteRouteCase{
		{opOrgAdminUpdate, PatternOrgAdminUpdate, func(f *provFixture, actor uuid.UUID) string {
			return encode(map[string]any{"organization_id": f.org.String(), "actor_principal_id": actor.String(), "name": "Acme"})
		}},
		{opOrgTierApply, PatternOrgTierApply, func(f *provFixture, _ uuid.UUID) string {
			return encode(map[string]any{"organization_id": f.org.String(), "tier": "team", "source": "stripe", "intent_seq": 3})
		}},
	}
}

// orgAdminWriteDoc is the embedded document with planted rows for the two organization admin write routes: the embedded
// document has none yet (they ship with the rows PR), so every cell that needs the routes mounted plants them.
func orgAdminWriteDoc(t testing.TB) []byte {
	t.Helper()
	return docWithRows(t, PatternOrgAdminUpdate, PatternOrgTierApply)
}

func TestOrgAdminWriteRoutesAreWorkloadOperationsWithTheirRows(t *testing.T) {
	if !slicesEqual(OrgAdminWritePatterns(), []string{"/internal/v1/organizations/admin-update", "/internal/v1/organizations/tier-apply"}) {
		t.Fatalf("OrgAdminWritePatterns = %v", OrgAdminWritePatterns())
	}
	for _, c := range orgAdminWriteRouteCases() {
		if !orgAdminWriteOperations[c.op] || workloadOperations[c.op] || orgWriteOperations[c.op] {
			t.Errorf("%s: orgAdminWriteOperations %v, workloadOperations %v, orgWriteOperations %v; want the admin write set only",
				c.op, orgAdminWriteOperations[c.op], workloadOperations[c.op], orgWriteOperations[c.op])
		}
	}
	if err := OrgAdminWriteRowsError(orgAdminWriteDoc(t)); err != nil {
		t.Fatalf("the planted document: %v", err)
	}
}

// The embedded document carries no row for the organization admin write routes yet, so they are not mounted: a request
// is answered as an unknown route and reaches no store, actor or key set. The profile and onboarding routes, whose rows
// the embedded document holds, stay mounted.
func TestOrgAdminWriteRoutesAreNotMountedWithTheEmbeddedDocument(t *testing.T) {
	t.Parallel()
	var missing *ProvisioningRowError
	if err := OrgAdminWriteRowsError(nil); !errors.As(err, &missing) {
		t.Fatalf("OrgAdminWriteRowsError(embedded) = %v, want a missing row", err)
	}
	f := newProvFixtureFor(t, nil, nil)
	for _, c := range orgAdminWriteRouteCases() {
		if response := f.post(c.path, c.body(f, f.super), nil); response.Code != http.StatusNotFound && response.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s with the embedded document: %d, want unmounted", c.op, response.Code)
		}
	}
	if f.orgAdminWriter.calls() != 0 || f.users.reads != 0 || f.w.keys.reads != 0 {
		t.Fatalf("an unmounted route reached the store (%d), an actor (%d) or the key set (%d)", f.orgAdminWriter.calls(), f.users.reads, f.w.keys.reads)
	}
	if response := f.post(PatternOrgProfile, orgWriteRouteCases()[0].body(f, f.owner), nil); response.Code != http.StatusOK {
		t.Fatalf("the profile route with the embedded document: %d %s, want 200", response.Code, response.Body)
	}
}

func TestOrgAdminWriteRoutesAcceptTheGoAPIWorkloadToken(t *testing.T) {
	t.Parallel()
	for _, c := range orgAdminWriteRouteCases() {
		f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
		expectRefusal(t, f.post(c.path, "{}", nil), http.StatusBadRequest, reasonMalformed)
		if f.orgAdminWriter.calls() != 0 {
			t.Fatalf("%s: a {} body reached the store", c.op)
		}
		if response := f.post(c.path, c.body(f, f.super), nil); response.Code != http.StatusOK {
			t.Fatalf("%s: %d %s, want 200", c.op, response.Code, response.Body)
		}
		if f.orgAdminWriter.calls() != 1 || f.orgAdminWriter.id != f.org {
			t.Fatalf("%s: store calls %d, id %v", c.op, f.orgAdminWriter.calls(), f.orgAdminWriter.id)
		}
		if f.orgAdminWriter.actor.Caller.Workload == nil {
			t.Fatalf("%s: the audit actor names no workload caller", c.op)
		}
		if f.orgs.calls != 1 || f.orgs.last != f.org {
			t.Fatalf("%s: EnsureOrganization calls %d (last %v), want 1 for the organization", c.op, f.orgs.calls, f.orgs.last)
		}
	}
}

func TestOrgAdminWriteRoutesRefuseUserTokens(t *testing.T) {
	t.Parallel()
	tokens := userTokensWithIssuer(t)
	f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
	for _, c := range orgAdminWriteRouteCases() {
		for _, tok := range tokens {
			response := f.post(c.path, c.body(f, f.super), map[string]string{"Authorization": "Bearer " + tok.Value})
			if response.Code != http.StatusUnauthorized || !strings.Contains(response.Body.String(), reasonInvalidCredentials) {
				t.Errorf("%s %s: %d %s, want 401 %s", c.op, tok.Kind, response.Code, response.Body, reasonInvalidCredentials)
			}
			usertokens.NoLeak(t, c.op+" "+tok.Kind+" body", response.Body.String(), tokens)
		}
	}
	usertokens.NoLeak(t, "logs", f.logs.String(), tokens)
	if f.orgAdminWriter.calls() != 0 || f.users.reads != 0 || f.w.keys.reads != 0 {
		t.Fatalf("a user token reached the store (%d), an actor (%d) or the key set (%d)", f.orgAdminWriter.calls(), f.users.reads, f.w.keys.reads)
	}
}

func TestOrgAdminWriteRoutesMountOnlyWithTheirRows(t *testing.T) {
	t.Parallel()
	for _, c := range orgAdminWriteRouteCases() {
		f := newProvFixtureFor(t, docWithRows(t, c.path), nil)
		for _, other := range orgAdminWriteRouteCases() {
			if response := f.post(other.path, other.body(f, f.super), nil); response.Code != http.StatusNotFound && response.Code != http.StatusMethodNotAllowed {
				t.Fatalf("with the %s row alone, %s: %d, want both routes unmounted", c.op, other.op, response.Code)
			}
		}
		if f.orgAdminWriter.calls() != 0 {
			t.Fatalf("with the %s row alone a route reached the store", c.op)
		}
	}
}

// The admin update is go-api's platform admin PATCH: only an active superuser, read before any row and again under the
// lock. An owner or admin of the organization (no superuser) is refused, as go-api's admin.orgs action refuses them; a
// superuser needs no membership.
func TestOrgAdminUpdateRefusesAnOrgOwnerWhoIsNoSuperuser(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
	body := orgAdminWriteRouteCases()[0].body
	for _, actor := range []uuid.UUID{f.owner, f.admin, f.viewer, f.target} {
		expectRefusal(t, f.post(PatternOrgAdminUpdate, body(f, actor), nil), http.StatusForbidden, reasonSuperuserRequired)
	}
	expectRefusal(t, f.post(PatternOrgAdminUpdate, body(f, f.x), nil), http.StatusForbidden, reasonDeactivated)
	if f.orgAdminWriter.calls() != 0 || f.orgs.calls != 0 {
		t.Fatalf("a refused actor reached the store (%d) or the organization (%d)", f.orgAdminWriter.calls(), f.orgs.calls)
	}
	if response := f.post(PatternOrgAdminUpdate, body(f, f.super), nil); response.Code != http.StatusOK {
		t.Fatalf("superuser with no membership: %d %s", response.Code, response.Body)
	}
	if f.orgAdminWriter.actor.PrincipalID == nil || *f.orgAdminWriter.actor.PrincipalID != f.super {
		t.Fatalf("the audit actor = %v, want the superuser", f.orgAdminWriter.actor.PrincipalID)
	}
	// The superuser lost the role between the read and the lock: refused under the lock.
	f.users.inTx = &fakeProvUsers{states: map[uuid.UUID]UserState{f.super: {IsActive: true}}, roles: map[[2]uuid.UUID]string{{f.super, f.org}: "owner"}}
	expectRefusal(t, f.post(PatternOrgAdminUpdate, body(f, f.super), nil), http.StatusForbidden, reasonSuperuserRequired)
}

// The tier apply has no human actor: a body that names one is refused, as is an unknown tier or source, a managed_by on a
// Stripe apply, an admin apply without one, and a missing or non-positive intent sequence. None reaches a read.
func TestOrgTierApplyRefusesAnActorFieldAndABadBody(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
	base := func() map[string]any {
		return map[string]any{"organization_id": f.org.String(), "tier": "team", "source": "stripe", "intent_seq": 3}
	}
	for name, edit := range map[string]func(map[string]any){
		"actor field":              func(b map[string]any) { b["actor_principal_id"] = f.super.String() },
		"unknown tier":             func(b map[string]any) { b["tier"] = "free" },
		"unknown source":           func(b map[string]any) { b["source"] = "webhook" },
		"stripe with managed_by":   func(b map[string]any) { b["managed_by"] = "manual" },
		"admin without managed_by": func(b map[string]any) { b["source"] = "admin" },
		"admin, unknown managed":   func(b map[string]any) { b["source"], b["managed_by"] = "admin", "self" },
		"no intent_seq":            func(b map[string]any) { delete(b, "intent_seq") },
		"intent_seq 0":             func(b map[string]any) { b["intent_seq"] = 0 },
		"intent_seq negative":      func(b map[string]any) { b["intent_seq"] = -4 },
		"intent_seq fraction":      func(b map[string]any) { b["intent_seq"] = 1.5 },
		"no organization":          func(b map[string]any) { delete(b, "organization_id") },
	} {
		body := base()
		edit(body)
		expectRefusal(t, f.post(PatternOrgTierApply, encode(body), nil), http.StatusBadRequest, reasonMalformed)
		if f.orgAdminWriter.calls() != 0 || f.orgs.calls != 0 {
			t.Fatalf("%s: a refused body reached the store (%d) or the organization (%d)", name, f.orgAdminWriter.calls(), f.orgs.calls)
		}
	}
}

// The tier apply passes the intent as given and answers the stored tier and the last applied intent.
func TestOrgTierApplyPassesTheIntentAndAnswersTheStoredTier(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
	f.orgAdminWriter.storedTier = org.StoredTier{Tier: "enterprise", ManagedBy: "manual", IntentSeq: 12}
	body := encode(map[string]any{"organization_id": f.org.String(), "tier": "enterprise", "managed_by": "manual", "source": "admin", "intent_seq": 12})
	response := f.post(PatternOrgTierApply, body, nil)
	if response.Code != http.StatusOK {
		t.Fatalf("%d %s", response.Code, response.Body)
	}
	in := f.orgAdminWriter.tier
	if in.Tier != "enterprise" || in.ManagedBy == nil || *in.ManagedBy != "manual" || in.Source != org.TierSourceAdmin || in.IntentSeq != 12 {
		t.Fatalf("store got %+v", in)
	}
	if f.orgAdminWriter.actor.PrincipalID != nil {
		t.Fatalf("a tier apply carried a human actor %v", f.orgAdminWriter.actor.PrincipalID)
	}
	var answer map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if answer["organization_id"] != f.org.String() || answer["tier"] != "enterprise" || answer["managed_by"] != "manual" ||
		answer["intent_seq"] != float64(12) || answer["applied"] != true || answer["changed"] != true || len(answer) != 6 {
		t.Fatalf("answer = %v", answer)
	}
	f.orgAdminWriter.noop = true
	if response := f.post(PatternOrgTierApply, body, nil); !strings.Contains(response.Body.String(), `"applied":false`) {
		t.Fatalf("stale answer = %s", response.Body)
	}
}

// Settings is a JSON object, stored as go-api's admin PATCH encodes it (pyjson.Marshal of the decoded object,
// apiservice/admin orgs.go); any other JSON value is refused. The name is go-api's rule; the body is strict.
func TestOrgAdminUpdateBodyRulesAndSettingsEncoding(t *testing.T) {
	t.Parallel()
	f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
	with := func(k string, raw string) string {
		return `{"organization_id":"` + f.org.String() + `","actor_principal_id":"` + f.super.String() + `","` + k + `":` + raw + `}`
	}
	expectRefusal(t, f.post(PatternOrgAdminUpdate, with("settings", `[]`), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgAdminUpdate, with("settings", `"x"`), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgAdminUpdate, with("tier", `"enterprise"`), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgAdminUpdate, with("is_active", `false`), nil), http.StatusBadRequest, reasonMalformed)
	expectRefusal(t, f.post(PatternOrgAdminUpdate, with("name", `""`), nil), http.StatusUnprocessableEntity, reasonNameInvalid)
	expectRefusal(t, f.post(PatternOrgAdminUpdate, with("settings", `null`), nil), http.StatusBadRequest, reasonMalformed)
	if f.orgAdminWriter.calls() != 0 || f.users.reads != 0 {
		t.Fatalf("a refused body reached the store (%d) or an actor (%d)", f.orgAdminWriter.calls(), f.users.reads)
	}
	f.orgAdminWriter.stored = org.StoredAdmin{Name: "Kept", Settings: `{"b":1,"a":[1,2.5,"é"]}`}
	response := f.post(PatternOrgAdminUpdate, with("settings", `{ "b" : 1, "a": [1, 2.5, "\u00e9"] }`), nil)
	if response.Code != http.StatusOK {
		t.Fatalf("%d %s", response.Code, response.Body)
	}
	if got := string(f.orgAdminWriter.patch.Settings); got != `{"b":1,"a":[1,2.5,"é"]}` {
		t.Fatalf("the store got settings %q, want go-api's encoding", got)
	}
	if f.orgAdminWriter.patch.Name != nil || f.orgAdminWriter.patch.Description != nil {
		t.Fatalf("store got %+v", f.orgAdminWriter.patch)
	}
	var answer map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if answer["name"] != "Kept" || answer["changed"] != true || len(answer) != 5 {
		t.Fatalf("answer = %v", answer)
	}
	if settings, ok := answer["settings"].(map[string]any); !ok || settings["b"] != float64(1) {
		t.Fatalf("answer settings = %v", answer["settings"])
	}
}

// An organization the auth store cannot project is refused before the write.
func TestOrgAdminWriteRoutesRefuseAnOrganizationTheyCannotProject(t *testing.T) {
	t.Parallel()
	for _, c := range orgAdminWriteRouteCases() {
		f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
		f.orgs.err = identity.ErrOrganizationNotFound
		expectRefusal(t, f.post(c.path, c.body(f, f.super), nil), http.StatusNotFound, reasonOrganizationNotFound)
		if f.orgAdminWriter.calls() != 0 {
			t.Fatalf("%s: an unprojectable organization reached the store", c.op)
		}
	}
}

func TestOrgAdminWriteRoutesMapStoreErrors(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		err    error
		status int
		reason string
	}{
		{org.ErrNotFound, http.StatusNotFound, reasonOrganizationNotFound},
		{org.ErrRevisionConflict, http.StatusConflict, reasonStateChanged},
		{org.ErrProfileNameInvalid, http.StatusUnprocessableEntity, reasonNameInvalid},
		{org.ErrStore, http.StatusServiceUnavailable, reasonStoreUnavailable},
		{errors.New("boom"), http.StatusServiceUnavailable, reasonStoreUnavailable},
	} {
		f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
		f.orgAdminWriter.err = c.err
		expectRefusal(t, f.post(PatternOrgAdminUpdate, orgAdminWriteRouteCases()[0].body(f, f.super), nil), c.status, c.reason)
		expectRefusal(t, f.post(PatternOrgTierApply, orgAdminWriteRouteCases()[1].body(f, f.super), nil), c.status, c.reason)
	}
	f := newProvFixtureFor(t, orgAdminWriteDoc(t), nil)
	f.orgAdminWriter.err = org.ErrTierInvalid
	expectRefusal(t, f.post(PatternOrgTierApply, orgAdminWriteRouteCases()[1].body(f, f.super), nil), http.StatusBadRequest, reasonMalformed)
}
