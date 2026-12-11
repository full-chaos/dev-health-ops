package apiservice

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/full-chaos/dev-health-go/authverify"

	"github.com/full-chaos/dev-health-ops/internal/auth/accessverify"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/sessionid"
)

const (
	classHS256   = "ops_access_token_hs256"
	classUserTok = "user_access_token"
	classRefresh = "refresh_credential"
)

var (
	sampleRows = []string{
		"GET /api/v1/auth/me",
		"POST /api/v1/telemetry/opt-in",
		"POST /api/v1/auth/logout",
	}
	wantSelector = map[string]any{"kind": "jwt_header_alg", "name": "EdDSA"}
)

func rowClasses(row map[string]any) []string {
	var out []string
	for _, class := range row["accepted_credential_classes"].([]any) {
		out = append(out, class.(string))
	}
	return out
}

func rowProfile(row map[string]any) string {
	return row["method"].(string) + " " + row["route"].(string)
}

func apiRows(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, row := range loadGoAPIRows(t) {
		if row["service"] == goAPIAccessService {
			out = append(out, row)
		}
	}
	return out
}

// Every go-api row that validates an access token accepts the platform EdDSA
// access token only: ops_access_token_hs256 is retired, so no row opts in to
// HS256 or lists that class. A multi-class row selects by the JWT header alg.
func TestEveryAccessTokenRowAcceptsOnlyTheUserAccessToken(t *testing.T) {
	user, plain := 0, 0
	for _, row := range apiRows(t) {
		classes := rowClasses(row)
		if slices.Contains(classes, classHS256) {
			t.Errorf("%s: accepts the retired %s", row["id"], classHS256)
		}
		validation, _ := row["access_token_validation"].(map[string]any)
		if validation == nil {
			plain++
			if slices.Contains(classes, classUserTok) {
				t.Errorf("%s: a row without access_token_validation accepts %s", row["id"], classUserTok)
			}
			continue
		}
		user++
		if validation["legacy_hs256"] != false || !slices.Contains(classes, classUserTok) {
			t.Errorf("%s: classes %v, legacy_hs256 %v; want %s and legacy_hs256 false", row["id"], classes, validation["legacy_hs256"], classUserTok)
		}
		if len(classes) > 1 {
			if selector, _ := row["class_disambiguator"].(map[string]any); selector["kind"] != wantSelector["kind"] || selector["name"] != wantSelector["name"] {
				t.Errorf("%s: class_disambiguator %v, want %v", row["id"], row["class_disambiguator"], wantSelector)
			}
		}
	}
	// CHAOS-12128 added the principal access read (42 before); CHAOS-11813 retired the 6 legacy ingest rows (48 before);
	// CHAOS-13881 retired the OAuth provider create row and made the /oauth/{first}/{second} PATCH row public (206 and 43 before).
	// CHAOS-10014 added the two admin cancel rows (204 before). CHAOS-14958 added the four SSO domain proof rows (206 before).
	// CHAOS-12255 added the OAuth authorize pair: the POST with the opt-in, the public GET without (210 and 44 before).
	if user != 211 || plain != 45 {
		t.Errorf("rows with access_token_validation %d, without %d; want 211 and 45", user, plain)
	}
}

// The widened rows pass the profile selector gate. The logout row also
// accepts refresh_credential, which the gate judges by its body_field marker.
func TestWidenedRowsPassTheClassSelectorGate(t *testing.T) {
	registry, err := contracts.LoadRegistryClasses("../..")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, row := range apiRows(t) {
		classes := rowClasses(row)
		if !slices.Contains(classes, classUserTok) || len(classes) < 2 {
			continue
		}
		if err := contracts.CheckClassSelector(row, registry); err != nil {
			t.Errorf("%s: %v", row["id"], err)
		}
		checked++
	}
	// The four X-Org-Id telemetry rows and logout keep a second class.
	if checked != 5 {
		t.Errorf("checked %d rows, want 5", checked)
	}
}

func realValidator(t *testing.T) (*accessverify.Validator, *eddsaMinter) {
	t.Helper()
	minter := newEdDSAMinter(t)
	verifier, err := authverify.NewVerifier(authverify.VerifierConfig{Issuer: probeIssuer, Audience: accessTokenAudienceAPI, Keys: minter.keys})
	if err != nil {
		t.Fatal(err)
	}
	validator, err := accessverify.New(accessverify.Config{
		Rows:   realRows(t),
		EdDSA:  verifier,
		Meter:  sdkmetric.NewMeterProvider().Meter("test"),
		Logger: quietLogger(),
		Now:    func() time.Time { return probeNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return validator, minter
}

// mintTyp signs a valid access-token.v1 payload under the given JWT typ.
func (m *eddsaMinter) mintTyp(typ string) string {
	claims := map[string]any{
		"iss": probeIssuer, "aud": accessTokenAudienceAPI, "sub": wirePrincipal(uuid.New()), "principal_type": "human",
		"sid": sessionid.Wire(probeLiveSID), "jti": strings.Repeat("j", 24),
		"iat": probeNow.Unix() - 60, "nbf": probeNow.Unix() - 60, "exp": probeNow.Unix() + 600,
		"org_id": probeOrg.String(), "scope": "api:access",
	}
	header, _ := json.Marshal(map[string]any{"alg": "EdDSA", "typ": typ, "kid": "probe-kid"})
	payload, _ := json.Marshal(claims)
	signing := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	return signing + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(m.priv, []byte(signing)))
}

// With the real row table, a valid user access token is accepted on a plain
// row, an X-Org-Id row and the logout row.
func TestRealRowTableAcceptsAValidUserAccessToken(t *testing.T) {
	validator, minter := realValidator(t)
	token := minter.mint(uuid.New(), nil)
	for _, profile := range sampleRows {
		result, err := validator.Validate(context.Background(), goAPIAccessService, profile, token)
		if err != nil {
			t.Errorf("%s: refused: %v", profile, err)
			continue
		}
		if result.Class != accessverify.ClassUser {
			t.Errorf("%s: class %s", profile, result.Class)
		}
	}
}

// Every row outside the widened 211 (the 45 api rows without the opt-in and
// the 3 billing-edge rows) accepts no access-token class and keeps refusing a
// user access token: an api row by its row, a billing-edge row because the
// access-token table holds api rows only.
func TestRowsWithoutTheAccessTokenOptInStillRefuseAUserAccessToken(t *testing.T) {
	validator, minter := realValidator(t)
	token := minter.mint(uuid.New(), nil)
	unchanged := 0
	for _, row := range loadGoAPIRows(t) {
		if validation, _ := row["access_token_validation"].(map[string]any); validation != nil {
			continue
		}
		if slices.Contains(rowClasses(row), classUserTok) {
			t.Errorf("%s: accepts %s without access_token_validation", row["id"], classUserTok)
		}
		service, _ := row["service"].(string)
		if _, err := validator.Validate(context.Background(), service, rowProfile(row), token); !errors.Is(err, accessverify.ErrRefused) {
			t.Errorf("%s: err %v, want a refusal", row["id"], err)
		}
		unchanged++
	}
	if unchanged != 48 {
		t.Errorf("checked %d rows, want 48 (45 api + 3 billing-edge; CHAOS-12128 added the principal access read, CHAOS-11813 retired 6 legacy ingest rows, CHAOS-13881 made the oauth PATCH row public, CHAOS-12255 added the public GET /oauth/authorize row)", unchanged)
	}
}

// A workload token (EdDSA, typ workload+jwt) is not a user access token on
// any widened row.
func TestAWorkloadTokenIsRefusedOnWidenedRows(t *testing.T) {
	validator, minter := realValidator(t)
	token := minter.mintTyp("workload+jwt")
	for _, profile := range sampleRows {
		if _, err := validator.Validate(context.Background(), goAPIAccessService, profile, token); !errors.Is(err, accessverify.ErrRefused) {
			t.Errorf("%s: err %v, want a refusal", profile, err)
		}
	}
}

// Every widened row carries its exact class list: the user access token, plus
// org_context_header on the four X-Org-Id telemetry rows and refresh_credential
// on logout.
func TestWidenedRowsCarryTheirExactClassList(t *testing.T) {
	extra := map[string]string{
		"GET /api/v1/telemetry/status":   "org_context_header",
		"POST /api/v1/telemetry/opt-in":  "org_context_header",
		"POST /api/v1/telemetry/opt-out": "org_context_header",
		"POST /api/v1/telemetry/report":  "org_context_header",
		"POST /api/v1/auth/logout":       classRefresh,
	}
	widened, withExtra := 0, 0
	for _, row := range apiRows(t) {
		if validation, _ := row["access_token_validation"].(map[string]any); validation == nil {
			continue
		}
		want := []string{classUserTok}
		if more, ok := extra[rowProfile(row)]; ok {
			want = append(want, more)
			withExtra++
		}
		slices.Sort(want)
		if got := rowClasses(row); !slices.Equal(got, want) {
			t.Errorf("%s: classes %v, want %v", row["id"], got, want)
		}
		widened++
	}
	if widened != 211 || withExtra != len(extra) {
		t.Errorf("checked %d widened rows (%d with an extra class), want 211 and %d", widened, withExtra, len(extra))
	}
}

// go-api forwards the refresh and logout bodies to auth-service (authproxy.go AuthSessions), so each row lists the
// body class of the auth-service row it forwards to: refresh_credential, never the retired ops_refresh_token.
func TestRefreshAndLogoutRowsListTheAuthServiceBodyClass(t *testing.T) {
	raw, err := os.ReadFile("../../contracts/auth/v1/endpoint-profiles.auth-service.json")
	if err != nil {
		t.Fatal(err)
	}
	var authService struct {
		Rows []struct {
			Service string   `json:"service"`
			Method  string   `json:"method"`
			Route   string   `json:"route"`
			Classes []string `json:"accepted_credential_classes"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(raw, &authService); err != nil {
		t.Fatal(err)
	}
	upstream := map[string][]string{}
	for _, row := range authService.Rows {
		if row.Service == "dev-health-auth-service" {
			upstream[row.Method+" "+row.Route] = row.Classes
		}
	}
	want := map[string][]string{
		"POST /api/v1/auth/refresh": {classRefresh},
		"POST /api/v1/auth/logout":  {classRefresh, classUserTok},
	}
	seen := 0
	for _, row := range apiRows(t) {
		classes, ok := want[rowProfile(row)]
		if !ok {
			continue
		}
		seen++
		if got := rowClasses(row); !slices.Equal(got, classes) {
			t.Errorf("%s: classes %v, want %v", row["id"], got, classes)
		}
		if got := upstream[rowProfile(row)]; !slices.Equal(got, []string{classRefresh}) {
			t.Errorf("%s: the auth-service row lists %v, want [%s]: the go-api row no longer mirrors it", row["id"], got, classRefresh)
		}
	}
	if seen != len(want) {
		t.Errorf("found %d of the %d rows", seen, len(want))
	}
}
