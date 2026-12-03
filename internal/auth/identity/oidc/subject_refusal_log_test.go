package oidc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// subjectMarker stands for a provider-side user id that a sign-in refused: it must reach no log line and no audit row.
const subjectMarker = "ZZ-subject-marker-ZZ"

func wantOneRefusalLine(t *testing.T, logged string, route string, providerID uuid.UUID, reason Reason) {
	t.Helper()
	if n := strings.Count(logged, "auth oidc: request refused"); n != 1 {
		t.Fatalf("refusal log lines = %d, want 1:\n%s", n, logged)
	}
	for _, want := range []string{"route=" + route, "provider_id=" + providerID.String(), "reason=" + string(reason)} {
		if !strings.Contains(logged, want) {
			t.Fatalf("refusal log lacks %q:\n%s", want, logged)
		}
	}
	if strings.Contains(logged, subjectMarker) {
		t.Fatalf("the refusal log holds the provider id:\n%s", logged)
	}
}

// An OAuth callback whose provider id is invalid or missing answers its refusal, creates no account, and writes one log
// line and one audit row that name the provider and the protocol but never the id.
func TestOAuthSubjectRefusalLogAndAuditNameNoProviderID(t *testing.T) {
	for name, tc := range map[string]struct {
		c       stageCase
		stage   string
		message string
		reason  Reason
	}{
		"invalid provider id": {stageCase{email: "u@example.test", confirmed: true, badSubject: true, subject: subjectMarker + "\x01"},
			"provisioning", msgInvalidProviderID, ReasonMissingSub},
		"missing provider id": {stageCase{email: "u@example.test", confirmed: true, noID: true},
			"provider_profile", msgMissingProviderID, ReasonInvalidCredentials},
	} {
		t.Run(name, func(t *testing.T) {
			var logged bytes.Buffer
			ids := &orderIdentities{}
			denials := &recordedDenials{}
			c := tc.c
			c.logger, c.identities, c.autoProvision = slog.New(slog.NewTextHandler(&logged, nil)), ids, true
			got, row, failure := runStage(t, c, denials)
			if failure == nil || got.status != http.StatusBadRequest || got.reason != tc.reason {
				t.Fatalf("answer %+v, want 400 %s", got, tc.reason)
			}
			if ids.calls != 0 {
				t.Fatalf("identity store calls = %d, want 0: no lookup, no insert", ids.calls)
			}
			wantOneRefusalLine(t, logged.String(), routeOAuthCallback, row.ID, tc.reason)
			want := DenialRow{OrgID: row.OrgID, ProviderID: row.ID, Protocol: "oauth", Stage: tc.stage,
				ErrorMessage: pythonparity.SanitizeErrorTextHardened(tc.message, 4000)}
			if len(denials.rows) != 1 || denials.rows[0] != want {
				t.Fatalf("audit rows %+v, want exactly %+v", denials.rows, want)
			}
			if strings.Contains(denials.rows[0].ErrorMessage, subjectMarker) {
				t.Fatalf("the audit row holds the provider id: %+v", denials.rows[0])
			}
		})
	}
}

// An OIDC callback whose ID token has an invalid or missing sub answers the 400 missing_sub refusal, creates no
// account, marks no provider failure, and writes one log line that names the provider and the route but never the sub.
func TestOIDCSubjectRefusalLogNamesNoProviderID(t *testing.T) {
	for name, mutate := range map[string]func(map[string]any){
		"invalid sub": setClaim("sub", subjectMarker+"\x01"),
		"missing sub": dropClaim("sub"),
	} {
		t.Run(name, func(t *testing.T) {
			idp := startUnitIdP(t)
			now := time.Unix(1_800_000_000, 0)
			claims := idp.claims(now)
			mutate(claims)
			idp.idToken = idp.sign(t, map[string]any{"alg": "RS256", "kid": "k1", "typ": "JWT"}, claims)

			var secret contracts.SecretString
			raw, _ := json.Marshal(uuid.NewString())
			if err := json.Unmarshal(raw, &secret); err != nil {
				t.Fatal(err)
			}
			config, _ := json.Marshal(map[string]any{"client_id": unitClient, "issuer": idp.server.URL,
				"token_endpoint": idp.server.URL + "/token", "jwks_uri": idp.server.URL + "/jwks"})
			stored := storedRow{ID: uuid.New(), OrgID: uuid.New(), Protocol: "oidc", Status: "active", Config: string(config)}
			var logged bytes.Buffer
			ids := &orderIdentities{}
			sessions := &resolveSessions{}
			failures := &oidcFailures{}
			svc, err := New(Config{
				Providers: &fakeProviders{before: stored}, Flows: &scriptedFlows{}, Identities: ids,
				Memberships: resolveMembers{found: true, role: "member"}, Entitlements: &countingEntitlements{allowed: true},
				Sessions: sessions, StateSecret: secret, AppBaseURL: "https://app.example", HTTPClient: idp.server.Client(),
				ProviderFailure: failures, SignInRecord: noSignInRecord{}, Now: func() time.Time { return now },
				Logger: slog.New(slog.NewTextHandler(&logged, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			token, state, err := sealState(secret.Reveal(), flowState{ProviderID: stored.ID.String(), OrgID: stored.OrgID.String(),
				Nonce: unitNonce, CodeVerifier: "v-1", RedirectURI: "https://app.example/cb", NonceHash: hashLoginNonce("cookie-1")}, now)
			if err != nil {
				t.Fatal(err)
			}
			cookieName := loginNonceCookieName(state.ID)
			_, _, err = svc.Callback(context.Background(), stored.ID, CallbackInput{Code: "c", State: token,
				Cookie: func(n string) (string, bool) { return "cookie-1", n == cookieName }})
			var failure *Error
			if !errors.As(err, &failure) || failure.Status != http.StatusBadRequest || failure.Reason != ReasonMissingSub {
				t.Fatalf("callback = %v, want 400 %s", err, ReasonMissingSub)
			}
			if ids.calls != 0 || len(sessions.issued) != 0 {
				t.Fatalf("identity store calls %d, sessions %d, want none", ids.calls, len(sessions.issued))
			}
			if len(failures.rows) != 0 {
				t.Fatalf("provider failure records %+v, want none: the provider status is unchanged", failures.rows)
			}
			wantOneRefusalLine(t, logged.String(), routeCallback, stored.ID, ReasonMissingSub)
		})
	}
}
