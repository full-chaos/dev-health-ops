package authapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity/local"
)

// fakeActors is the actor check: impersonating is every answer, err a failed
// read. calls names each read's principal and session.
type fakeActors struct {
	mu            sync.Mutex
	impersonating bool
	err           error
	calls         [][2]uuid.UUID
}

func (a *fakeActors) ImpersonatingActor(_ context.Context, principal, session uuid.UUID) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, [2]uuid.UUID{principal, session})
	return a.impersonating, a.err
}

func (a *fakeActors) read() [][2]uuid.UUID {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([][2]uuid.UUID(nil), a.calls...)
}

var errActorRead = errors.New("reading impersonation_sessions failed")

// actorCase is one answer of the actor check: a live impersonation row for the
// principal, a read that fails, or a plain caller.
type actorCase struct {
	name          string
	impersonating bool
	err           error
}

var actorCases = []actorCase{
	{"a live impersonation row", true, nil},
	{"a failed actor read", false, errActorRead},
	{"a plain caller", false, nil},
}

func (c actorCase) plain() bool { return !c.impersonating && c.err == nil }

// readOnce fails unless the check read exactly once, for the bearer's principal
// and session.
func readOnce(t *testing.T, actors *fakeActors, principal, session uuid.UUID) {
	t.Helper()
	if calls := actors.read(); len(calls) != 1 || calls[0] != [2]uuid.UUID{principal, session} {
		t.Fatalf("actor reads %v, want one for principal %s and session %s", calls, principal, session)
	}
}

// describe and deny run the actor check before the store binds or decides: an
// actor is 403, a failed read 503, and neither reaches the store. A plain
// caller reaches it once. approve runs the same check in the store.
func TestDecideDescribeAndDenyRefuseAnImpersonatingActorBeforeTheStore(t *testing.T) {
	for _, action := range []string{"describe", "deny"} {
		for _, tc := range actorCases {
			t.Run(action+"/"+tc.name, func(t *testing.T) {
				actors := &fakeActors{impersonating: tc.impersonating, err: tc.err}
				o := newOAuthFixture(t, newFixture(t), func(d *OAuthDeps) { d.Actors = actors })
				body := url.Values{"action": {action}, "request_id": {uuid.NewString()}}
				if action == "deny" {
					body.Set("csrf_token", "fcocs_token")
				}
				r := o.post(body.Encode(), o.bearer(o.grant()))
				status, stored := http.StatusOK, 1
				switch {
				case tc.impersonating:
					status, stored = http.StatusForbidden, 0
				case tc.err != nil:
					status, stored = http.StatusServiceUnavailable, 0
				}
				if r.Code != status {
					t.Fatalf("status %d %s, want %d", r.Code, r.Body, status)
				}
				if got := len(o.store.described) + len(o.store.decisions); got != stored {
					t.Fatalf("store writes %d, want %d", got, stored)
				}
				readOnce(t, actors, o.principal, o.record.ID)
			})
		}
	}
}

func TestOAuthRoutesNeedTheActorCheck(t *testing.T) {
	f := newFixture(t)
	signer, _, _ := fileSigner(t)
	deps := OAuthDeps{Store: &oauthStoreFake{}, Registry: oauthRegistry(t), Limits: mustLimits(t, httpapi.NewMemoryCounters(nil)),
		JWKS: documentOf(signer), IssuerURL: oauthIssuer, Session: Deps{Sessions: f.sessions, Users: f.users, Issuer: f.issuer}}
	if _, err := oauthRoutesRows(deps, oauthRows()); err == nil {
		t.Fatal("the OAuth routes mounted with no actor check")
	}
	deps.Actors = &fakeActors{}
	if routes, err := oauthRoutesRows(deps, oauthRows()); err != nil || len(routes) != 5 {
		t.Fatalf("with the actor check: %d routes, %v", len(routes), err)
	}
}

// switch-org refuses an actor with its delegated-session 403 and a failed
// read with its 503, before the projection and the supersede.
func TestSwitchOrgRefusesAnImpersonatingActorBeforeAnyWrite(t *testing.T) {
	for _, tc := range actorCases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSwitchFixture(t)
			f.actors.impersonating, f.actors.err = tc.impersonating, tc.err
			r := f.post(orgBody(f.orgB), f.bearer())
			if tc.plain() {
				if r.Code != http.StatusOK || len(f.store.minted) != 1 {
					t.Fatalf("%d %s, %d minted, want 200 and one successor", r.Code, r.Body, len(f.store.minted))
				}
				readOnce(t, f.actors, f.principal, f.record.ID)
				return
			}
			switch {
			case tc.impersonating:
				if r.Code != http.StatusForbidden || strings.TrimSpace(r.Body.String()) != switchNotAllowed {
					t.Fatalf("%d %s, want 403 %s", r.Code, r.Body, switchNotAllowed)
				}
			default:
				if r.Code != http.StatusServiceUnavailable || !strings.Contains(r.Body.String(), textAuthUnavailable) || r.Header().Get("Retry-After") != "1" {
					t.Fatalf("%d %s, want 503 %q with Retry-After", r.Code, r.Body, textAuthUnavailable)
				}
			}
			if len(f.store.calls) != 0 || len(f.projector.userCalls)+len(f.projector.orgCalls) != 0 {
				t.Fatalf("%d supersedes, %d user and %d organization projections, want none", len(f.store.calls), len(f.projector.userCalls), len(f.projector.orgCalls))
			}
			f.nothingMinted(tc.name)
			readOnce(t, f.actors, f.principal, f.record.ID)
		})
	}
}

func TestSwitchOrgNeedsTheActorCheck(t *testing.T) {
	f := newSwitchFixture(t)
	deps := f.deps()
	deps.SwitchOrg = &SwitchOrgConfig{Sessions: f.store, Reads: f.reads}
	if _, err := compatRoutes(deps, switchRows("user_access_token")); err == nil {
		t.Fatal("a switch-org config without its actor check built")
	}
}

// change-password refuses an actor with its 403 for a session that may not
// change the password and a failed read with its 503, before any write.
func TestChangePasswordRefusesAnImpersonatingActorBeforeAnyWrite(t *testing.T) {
	const body = `{"current_password":"current-password-1","new_password":"Brand-new-pass-77!"}`
	for _, tc := range actorCases {
		t.Run(tc.name, func(t *testing.T) {
			c := newCredFixture(t)
			c.actors.impersonating, c.actors.err = tc.impersonating, tc.err
			r := c.call(http.MethodPost, PatternChangePassword, body, c.bearer(c.grant()))
			if tc.plain() {
				if r.Code != http.StatusOK || c.fakes.pwdSet != 1 {
					t.Fatalf("%d %s, %d password writes, want 200 and one", r.Code, r.Body, c.fakes.pwdSet)
				}
				readOnce(t, c.actors, c.principal, c.record.ID)
				return
			}
			switch {
			case tc.impersonating:
				if r.Code != http.StatusForbidden || !strings.Contains(r.Body.String(), textChangeNotAllowed) {
					t.Fatalf("%d %s, want 403 %q", r.Code, r.Body, textChangeNotAllowed)
				}
			default:
				if r.Code != http.StatusServiceUnavailable || !strings.Contains(r.Body.String(), textAuthUnavailable) || r.Header().Get("Retry-After") != "1" {
					t.Fatalf("%d %s, want 503 %q with Retry-After", r.Code, r.Body, textAuthUnavailable)
				}
			}
			if c.fakes.pwdSet != 0 || c.fakes.revoked != 0 || c.fakes.created != 0 {
				t.Fatalf("%d password writes, %d revokes, %d sessions, want none", c.fakes.pwdSet, c.fakes.revoked, c.fakes.created)
			}
			readOnce(t, c.actors, c.principal, c.record.ID)
		})
	}
}

func TestCredentialRoutesNeedTheActorCheck(t *testing.T) {
	c := newCredFixture(t)
	if _, err := CredentialRoutes(CredentialDeps{Flows: &local.Flows{}, Sessions: c.sessions, Users: c.users, Issuer: c.issuer, Limits: mustLimits(t, httpapi.NewMemoryCounters(nil))}); err == nil {
		t.Fatal("the credential routes built with no actor check")
	}
}
