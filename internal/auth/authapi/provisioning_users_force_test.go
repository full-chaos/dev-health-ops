package authapi

import (
	"encoding/json"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole"
)

func forceBody(f *provFixture) string {
	return encode(map[string]any{"actor_principal_id": f.super.String(), "principal_id": f.target.String(), "mode": "force"})
}

// A row that names the user blocks the erase: 409 reference_blocked, a named conflict go-api answers in its 409 form.
func TestUsersForceDeleteAnswersReferenceBlocked(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	f.usersAdmin.err = identity.ErrReferenceBlocked
	expectRefusal(t, f.post(usersDeletePath, forceBody(f), nil), http.StatusConflict, reasonReferenceBlocked)
}

// The erase runs the soft delete's actor rule and last platform_admin guard, and revokes the target's own
// platform_admin assignment on the same transaction (RevokeOn, never the store's own Revoke); any other revoke refusal
// refuses the erase.
func TestUsersForceDeleteRevokesTheTargetsPlatformAdmin(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	if response := f.post(usersDeletePath, forceBody(f), nil); response.Code != http.StatusOK {
		t.Fatalf("force delete of a platform admin: %d %s, want 200", response.Code, response.Body)
	}
	if len(f.roles.revokes) != 1 || f.roles.revokes[0] != f.target || f.roles.direct != 0 {
		t.Errorf("revokes %v (direct %d), want one RevokeOn of the target", f.roles.revokes, f.roles.direct)
	}
	if len(f.roles.lastAdminChecks) != 1 || f.roles.lastAdminChecks[0] != f.target {
		t.Errorf("last platform_admin checks %v, want the target once", f.roles.lastAdminChecks)
	}

	// A user with no platform_admin: the revoke answers not held, which is no refusal of the erase.
	plain := newUsersAdminFixture(t)
	plain.roles.revokeErr = platformrole.ErrNotHeld
	if response := plain.post(usersDeletePath, forceBody(plain), nil); response.Code != http.StatusOK {
		t.Fatalf("force delete of a plain user: %d %s, want 200", response.Code, response.Body)
	}
	failing := newUsersAdminFixture(t)
	failing.roles.revokeErr = platformrole.ErrGranterNotHeld
	expectRefusal(t, failing.post(usersDeletePath, forceBody(failing), nil), http.StatusForbidden, reasonSuperuserRequired)

	last := newUsersAdminFixture(t)
	last.roles.lastAdminErr = platformrole.ErrLastPlatformAdmin
	expectRefusal(t, last.post(usersDeletePath, forceBody(last), nil), http.StatusConflict, reasonLastPlatformAdmin)
}

// The delete route takes mode "force" (go-api's ?force=true while auth-service owns users): the same actor rule as the
// soft delete, then the erase, never the soft delete. The answer names the principal; it was active and is not a
// repeat.
func TestUsersDeleteRouteTakesForceMode(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	response := f.post(usersDeletePath, encode(map[string]any{"actor_principal_id": f.super.String(),
		"principal_id": f.target.String(), "mode": "force"}), nil)
	if response.Code != http.StatusOK {
		t.Fatalf("force delete: %d %s, want 200", response.Code, response.Body)
	}
	answer := usersAnswerOf(t, response.Body.Bytes())
	if answer["principal_id"] != f.target.String() || answer["was_active"] != true || answer["already_done"] != false {
		t.Errorf("force delete answer = %v, want principal_id %s, was_active true, already_done false", answer, f.target)
	}
	if _, ok := answer["nulled_by_erase"]; ok {
		t.Errorf("force delete answer = %v, want no nulled_by_erase when the erase nulled no row", answer)
	}
	if f.usersAdmin.soft.Principal == f.target {
		t.Error("force delete ran the soft delete")
	}
	if f.usersAdmin.calls != 1 {
		t.Errorf("user-admin store calls = %d, want 1 (the erase)", f.usersAdmin.calls)
	}
}

// A mode the route does not know is still 400 malformed, before any row is read.
func TestUsersDeleteRouteRefusesAnUnknownMode(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	expectRefusal(t, f.post(usersDeletePath, encode(map[string]any{"actor_principal_id": f.super.String(),
		"principal_id": f.target.String(), "mode": "hard"}), nil), http.StatusBadRequest, reasonMalformed)
	if f.usersAdmin.calls != 0 {
		t.Errorf("user-admin store calls = %d, want 0", f.usersAdmin.calls)
	}
}

// erasedLines are the log lines of the force delete's count.
func erasedLines(t *testing.T, f *provFixture) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(f.logs.String(), "\n") {
		var line map[string]any
		if raw == "" || json.Unmarshal([]byte(raw), &line) != nil {
			continue
		}
		if line["msg"] == "users force delete erased the user" {
			lines = append(lines, line)
		}
	}
	return lines
}

// A force delete answers the rows the erase's own UPDATEs set to NULL, one entry per column in the erase's order, and
// logs one line after the commit with their sum and the same columns; with none, the answer has no such key and the
// line says 0.
func TestUsersForceDeleteAnswersAndLogsTheRowsNulledByTheErase(t *testing.T) {
	t.Parallel()
	f := newUsersAdminFixture(t)
	f.usersAdmin.forceResult = &identity.AdminForceDeleteResult{WasActive: true, NulledByErase: []identity.NulledColumn{
		{Table: "billing_audit_log", Column: "actor_id", Rows: 1},
		{Table: "impersonation_sessions", Column: "admin_user_id", Rows: 2},
		{Table: "impersonation_sessions", Column: "target_user_id", Rows: 3},
		{Table: "refunds", Column: "initiated_by", Rows: 4},
	}}
	response := f.post(usersDeletePath, forceBody(f), nil)
	if response.Code != http.StatusOK {
		t.Fatalf("force delete: %d %s, want 200", response.Code, response.Body)
	}
	want := []any{
		map[string]any{"table": "billing_audit_log", "column": "actor_id", "rows": float64(1)},
		map[string]any{"table": "impersonation_sessions", "column": "admin_user_id", "rows": float64(2)},
		map[string]any{"table": "impersonation_sessions", "column": "target_user_id", "rows": float64(3)},
		map[string]any{"table": "refunds", "column": "initiated_by", "rows": float64(4)},
	}
	if got := usersAnswerOf(t, response.Body.Bytes())["nulled_by_erase"]; !reflect.DeepEqual(got, want) {
		t.Errorf("nulled_by_erase = %v, want %v", got, want)
	}
	lines := erasedLines(t, f)
	columns := map[string]any{"billing_audit_log.actor_id": float64(1), "impersonation.admin_user_id": float64(2),
		"impersonation.target_user_id": float64(3), "refunds.initiated_by": float64(4)}
	if len(lines) != 1 || lines[0]["rows_nulled_by_erase"] != float64(10) || !reflect.DeepEqual(lines[0]["nulled_by_erase"], columns) ||
		lines[0]["operation"] != opUsersDelete {
		t.Errorf("count log lines %v, want one with rows_nulled_by_erase 10 and nulled_by_erase %v", lines, columns)
	}
	if len(lines) == 1 {
		// The line holds the fixed column names and their counts only: no principal id, email or other user data.
		var lineKeys []string
		for key := range lines[0] {
			lineKeys = append(lineKeys, key)
		}
		sort.Strings(lineKeys)
		wantKeys := []string{"audit_request_id", "level", "msg", "nulled_by_erase", "operation", "rows_nulled_by_erase", "time"}
		if !reflect.DeepEqual(lineKeys, wantKeys) {
			t.Errorf("count log line keys %v, want %v", lineKeys, wantKeys)
		}
	}

	none := newUsersAdminFixture(t)
	response = none.post(usersDeletePath, forceBody(none), nil)
	if response.Code != http.StatusOK {
		t.Fatalf("force delete with no nulled row: %d %s, want 200", response.Code, response.Body)
	}
	if answer := usersAnswerOf(t, response.Body.Bytes()); answer["nulled_by_erase"] != nil {
		t.Errorf("answer %v, want no nulled_by_erase", answer)
	}
	lines = erasedLines(t, none)
	if len(lines) != 1 {
		t.Fatalf("count log lines %v, want one", lines)
	}
	if _, named := lines[0]["nulled_by_erase"]; lines[0]["rows_nulled_by_erase"] != float64(0) || named {
		t.Errorf("count log line %v, want rows_nulled_by_erase 0 and no nulled_by_erase", lines[0])
	}
}

// A refused force delete wrote nothing: its refusal is the answer, with no count and no count log line, whatever the
// store's result held.
func TestUsersForceDeleteRefusalAnswersAndLogsNoErasedRows(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		err    error
		code   int
		reason string
	}{
		{identity.ErrReferenceBlocked, http.StatusConflict, reasonReferenceBlocked},
		{identity.ErrUserNotFound, http.StatusNotFound, reasonPrincipalNotFound},
	} {
		f := newUsersAdminFixture(t)
		f.usersAdmin.err = c.err
		f.usersAdmin.forceResult = &identity.AdminForceDeleteResult{
			NulledByErase: []identity.NulledColumn{{Table: "refunds", Column: "initiated_by", Rows: 4}},
		}
		response := f.post(usersDeletePath, forceBody(f), nil)
		expectRefusal(t, response, c.code, c.reason)
		if strings.Contains(response.Body.String(), "nulled_by_erase") {
			t.Errorf("%s: refusal %s names a count", c.reason, response.Body)
		}
		if lines := erasedLines(t, f); len(lines) != 0 {
			t.Errorf("%s: count log lines %v, want none", c.reason, lines)
		}
	}
}
