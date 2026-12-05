package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
)

type fakeOrgWritesClient struct {
	log                 *orderLog
	err                 error
	admins              int
	org, actor          uuid.UUID
	name, description   *string
	settings            json.RawMessage
	profiles, onboarded int
}

func (f *fakeOrgWritesClient) Profile(context.Context, uuid.UUID, uuid.UUID, *string, *string) error {
	f.profiles++
	return f.err
}

func (f *fakeOrgWritesClient) OnboardingSkip(context.Context, uuid.UUID, uuid.UUID) error {
	f.onboarded++
	return f.err
}

func (f *fakeOrgWritesClient) AdminUpdate(_ context.Context, org, actor uuid.UUID, name, description *string, settings json.RawMessage) error {
	f.log.add("auth-admin-update")
	f.admins++
	f.org, f.actor, f.name, f.description, f.settings = org, actor, name, description, settings
	return f.err
}

// orgWritesActor is the session superuser of patchOrgAs: a uuid that is not the organization's (validUUID), so a call
// that sends the organization id as the actor is told apart from one that sends the session principal.
const orgWritesActor = "7b1e9a54-3c2d-4f6e-9a8b-1c2d3e4f5a6b"

// patchOrgAs is patchOrg by the superuser orgWritesActor, on organization validUUID.
func patchOrgAs(h *handlers, body string) (code int, text string) {
	r := answerWith(h.updateOrganization, http.MethodPatch, func(req *http.Request) *http.Request {
		req = req.WithContext(policy.WithUser(req.Context(), &policy.User{IsSuperuser: true, UserID: orgWritesActor, ID: uuid.MustParse(orgWritesActor)}))
		req = pathValues("org_id", validUUID)(req)
		return withBody(body)(req)
	})
	return r.Code, r.Body.String()
}

func orgWritesHandlers(db *reactivationDB, writer orgreactivate.OrgWriter) *handlers {
	h := newLifecycleHandlers(db, nil, nil)
	h.orgWriter = writer
	return h
}

// With the switch on, the PATCH's name, description and settings go to auth-service's admin-update route, once, before
// any database call, with the superuser as the actor and settings as go-api encodes them; go-api then writes nothing
// of its own (no transaction: only the read of the answer).
func TestOwnedAdminPatchSendsTheProfileFieldsToAuthBeforeAnyWrite(t *testing.T) {
	log := &orderLog{}
	db := &reactivationDB{log: log, found: true, active: true}
	writer := &fakeOrgWritesClient{log: log}
	code, text := patchOrgAs(orgWritesHandlers(db, writer), `{"name": "N", "description": "D", "settings": {"b": 1, "a": [2]}}`)
	if code != http.StatusOK {
		t.Fatalf("answer %d %s", code, text)
	}
	if writer.actor == writer.org {
		t.Fatalf("admin-update sent the organization %v as the actor; want the session superuser %s", writer.org, orgWritesActor)
	}
	if writer.admins != 1 || writer.org != uuid.MustParse(validUUID) || writer.actor != uuid.MustParse(orgWritesActor) ||
		writer.name == nil || *writer.name != "N" || writer.description == nil || *writer.description != "D" || string(writer.settings) != `{"b":1,"a":[2]}` {
		t.Fatalf("admin-update calls %d: org %v actor %v name %v description %v settings %s", writer.admins, writer.org, writer.actor,
			writer.name, writer.description, writer.settings)
	}
	if log.index("auth-admin-update") != 0 {
		t.Fatalf("admin-update is not the first step: %v", log.steps)
	}
	for _, sql := range db.sqls {
		if sql == "BEGIN" {
			t.Fatalf("go-api opened a write transaction with the switch on: %q", db.sqls)
		}
	}
}

// A PATCH that names none of the three makes no admin-update call.
func TestOwnedAdminPatchWithoutProfileFieldsMakesNoAdminUpdateCall(t *testing.T) {
	log := &orderLog{}
	db := &reactivationDB{log: log, found: true, active: true}
	writer := &fakeOrgWritesClient{log: log}
	if code, text := patchOrg(orgWritesHandlers(db, writer), `{}`); code != http.StatusOK {
		t.Fatalf("answer %d %s", code, text)
	}
	if writer.admins != 0 {
		t.Fatalf("admin-update calls %d, want 0", writer.admins)
	}
}

// An auth refusal or outage writes nothing in go-api: no database call at all, and go-api's own answer.
func TestOwnedAdminPatchFailsClosedOnAnAuthRefusal(t *testing.T) {
	for name, c := range map[string]struct {
		err    error
		status int
		text   string
	}{
		"actor refused": {orgreactivate.ErrForbidden, http.StatusForbidden, "Superuser access required"},
		"not found":     {orgreactivate.ErrNotFound, http.StatusNotFound, "Organization not found"},
		"name":          {orgreactivate.ErrNameInvalid, http.StatusUnprocessableEntity, "Organization name must be 1 to 255 characters"},
		"refused":       {orgreactivate.ErrRefused, http.StatusServiceUnavailable, "Authentication service unavailable"},
		"down":          {orgreactivate.ErrUnavailable, http.StatusServiceUnavailable, "Authentication service unavailable"},
	} {
		log := &orderLog{}
		db := &reactivationDB{log: log, found: true, active: true}
		code, text := patchOrg(orgWritesHandlers(db, &fakeOrgWritesClient{log: log, err: c.err}), `{"name": "N", "is_active": false}`)
		if code != c.status || !strings.Contains(text, c.text) {
			t.Errorf("%s: answer %d %s, want %d %q", name, code, text, c.status, c.text)
		}
		if len(db.sqls) != 0 || log.index("auth-suspend") != -1 {
			t.Errorf("%s: something ran after the refusal: sql %q, steps %v", name, db.sqls, log.steps)
		}
	}
}

// With the switch on, a tier change is still go-api's write (until the tier moves to auth-service): it opens the one
// transaction, and the profile fields are not in it.
func TestOwnedAdminPatchKeepsATierChangeInGoAPI(t *testing.T) {
	log := &orderLog{}
	db := &reactivationDB{log: log, found: true, active: true}
	writer := &fakeOrgWritesClient{log: log}
	patchOrg(orgWritesHandlers(db, writer), `{"tier": "enterprise"}`)
	if writer.admins != 0 {
		t.Fatalf("a tier-only PATCH called admin-update %d times", writer.admins)
	}
	begun := false
	for _, sql := range db.sqls {
		begun = begun || sql == "BEGIN"
	}
	if !begun {
		t.Fatalf("the tier change opened no transaction: %q", db.sqls)
	}
}

// With the switch on, the delete writes no is_active: it reads it back (auth's deprovision wrote it) and stops the
// delete when the row is still active; an inactive row goes on; no row is the delete of an organization with no row.
func TestOwnedDeleteReadsIsActiveBackAndWritesNothing(t *testing.T) {
	for name, c := range map[string]struct {
		found, active bool
		wantErr       error
	}{
		"still active": {true, true, errOrgDeletionDisable},
		"inactive":     {true, false, nil},
		"no row":       {false, false, nil},
	} {
		log := &orderLog{}
		db := &reactivationDB{log: log, found: c.found, active: c.active}
		h := orgWritesHandlers(db, &fakeOrgWritesClient{log: log})
		err := h.revokeACRBeforeDelete(context.Background(), uuid.MustParse(validUUID))
		if (c.wantErr == nil) != (err == nil) || (c.wantErr != nil && !errors.Is(err, c.wantErr)) {
			t.Errorf("%s: err = %v, want %v", name, err, c.wantErr)
		}
		if log.index("db:exec") != -1 {
			t.Errorf("%s: the delete wrote with the switch on: %v", name, log.steps)
		}
		if len(db.sqls) != 1 || !strings.HasPrefix(db.sqls[0], "SELECT is_active FROM organizations WHERE id = $1") {
			t.Errorf("%s: database calls %q, want the one is_active read", name, db.sqls)
		}
	}
}

// With the switch off the delete writes is_active false itself, as today (the one UPDATE, no read).
func TestDeleteWithTheSwitchOffStillWritesIsActive(t *testing.T) {
	log := &orderLog{}
	db := &reactivationDB{log: log, found: true, active: true}
	h := newLifecycleHandlers(db, nil, nil)
	_ = h.revokeACRBeforeDelete(context.Background(), uuid.MustParse(validUUID))
	if log.index("db:exec") == -1 || len(db.sqls) != 0 {
		t.Fatalf("switch off: steps %v sql %q, want the one UPDATE through Exec and no read", log.steps, db.sqls)
	}
}
