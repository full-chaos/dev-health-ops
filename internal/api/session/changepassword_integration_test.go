//go:build integration

package session_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/edtokens"
)

const (
	changeAlice = "10000000-0000-4000-8000-000000000001"
	newPassword = "Brand-new-horse-42"
)

func changeRequest(t *testing.T, ctx context.Context, st stack, method, path, token, body string) (int, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, method, st.server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Forwarded-For", "203.0.113.9")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(raw)
}

// changeToken is a routed user access token (EdDSA) of userID in orgID ("" = none), at token_version version.
// The routed api reads the email and the role from the rows, never from the token: changeToken fails unless the
// fixture holds exactly that email and, with an organization, that role.
func changeToken(t *testing.T, st stack, userID, email, orgID, role string, version int64) string {
	t.Helper()
	id, err := uuid.Parse(userID)
	if err != nil || id.String() != userID {
		t.Fatalf("changeToken: user id %q is not a canonical uuid (a routed token's sub has one spelling)", userID)
	}
	var stored string
	if err := st.pool.QueryRow(context.Background(), `SELECT email FROM users WHERE id = $1`, id).Scan(&stored); err != nil || stored != email {
		t.Fatalf("changeToken: users row of %s has email %q (%v), want %q", userID, stored, err, email)
	}
	if orgID != "" {
		var held string
		if err := st.pool.QueryRow(context.Background(), `SELECT role FROM memberships WHERE user_id = $1 AND org_id = $2::uuid`, id, orgID).
			Scan(&held); err != nil || held != role {
			t.Fatalf("changeToken: membership of %s in %s has role %q (%v), want %q", userID, orgID, held, err, role)
		}
	}
	return st.access.MustMint(t, edtokens.Claims{UserID: id, OrgID: orgID, TokenVersion: version})
}

func changeBody(current, next string) string {
	return `{"current_password": "` + current + `", "new_password": "` + next + `"}`
}

// TestChangePasswordRateLimit pins the per-user budget of the local route (credentials forward off): 5 an hour.
func TestChangePasswordRateLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1,::1")
	st := startStack(t, ctx)
	alice := changeToken(t, st, changeAlice, "alice@example.com", st.specs["alice"]["org_id"].(string), "owner", 0)
	var last int
	for i := 0; i < 6; i++ {
		last, _ = changeRequest(t, ctx, st, http.MethodPost, "/api/v1/auth/change-password", alice, changeBody("wrong-current-pw", newPassword))
		if i < 5 && last != http.StatusConflict {
			t.Fatalf("attempt %d: %d, want the 409 moved operation", i+1, last)
		}
	}
	if last != http.StatusTooManyRequests {
		t.Errorf("sixth attempt: %d, want 429", last)
	}
}

// TestChangePasswordLimitSharesOneBucketPerUser: the budget is the user's, not the session's: a token of
// another session of the same user counts against the same per-user budget. A routed token's sub has one
// spelling, so another spelling of the subject (braces) is refused at the token contract, before the limit.
func TestChangePasswordLimitSharesOneBucketPerUser(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1,::1")
	st := startStack(t, ctx)
	org := st.specs["alice"]["org_id"].(string)
	plain := changeToken(t, st, changeAlice, "alice@example.com", org, "owner", 0)
	otherSession := changeToken(t, st, changeAlice, "alice@example.com", org, "owner", 0)
	braced := st.access.MustMint(t, edtokens.Claims{UserID: uuid.MustParse(changeAlice), OrgID: org, Subject: "{" + changeAlice + "}"})
	if status, body := changeRequest(t, ctx, st, http.MethodPost, "/api/v1/auth/change-password", braced, changeBody("wrong-current-pw", newPassword)); status != http.StatusUnauthorized ||
		!strings.Contains(body, "Invalid or expired token") {
		t.Errorf("braced subject: %d %s, want the 401 token refusal", status, body)
	}
	for i := 0; i < 5; i++ {
		if status, _ := changeRequest(t, ctx, st, http.MethodPost, "/api/v1/auth/change-password", plain, changeBody("wrong-current-pw", newPassword)); status != http.StatusConflict {
			t.Fatalf("attempt %d: %d, want the 409 moved operation (the refused braced token spent no budget)", i+1, status)
		}
	}
	if status, _ := changeRequest(t, ctx, st, http.MethodPost, "/api/v1/auth/change-password", otherSession, changeBody("wrong-current-pw", newPassword)); status != http.StatusTooManyRequests {
		t.Errorf("another session's sixth attempt: %d, want 429", status)
	}
}
