package authruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// documentWithoutSSODomainRows is the embedded endpoint-profile document without the four SSO domain proof rows.
func documentWithoutSSODomainRows(t *testing.T) []byte {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal(authv1.AuthServiceEndpointProfiles, &document); err != nil {
		t.Fatal(err)
	}
	drop := map[string]bool{}
	for _, route := range authapi.SSODomainPatterns() {
		drop[route] = true
	}
	var kept []any
	for _, item := range document["rows"].([]any) {
		if route, _ := item.(map[string]any)["route"].(string); !drop[route] {
			kept = append(kept, item)
		}
	}
	if len(kept) != len(document["rows"].([]any))-authapi.SSODomainRouteCount() {
		t.Fatalf("the embedded document does not hold exactly one row per SSO domain proof route")
	}
	document["rows"] = kept
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testDomainLimits(t *testing.T) *authapi.Limits {
	t.Helper()
	limits, err := authapi.NewLimits(httpapi.NewMemoryCounters(nil), "sso-domain-runtime-test-limits-key-0000")
	if err != nil {
		t.Fatal(err)
	}
	return limits
}

// The switch is read first and, off, alone decides: with every other gate open (the embedded rows, AUTH_MEMBERSHIP_ROUTES, limits)
// nothing mounts, and with every dependency absent (no pool, no identity store, no limits) the builder reads none of them
// and refuses nothing. The start line names the switch. So the default (off) adds no start dependency.
func TestSSODomainProofRoutesStayDarkWhileTheSwitchIsOff(t *testing.T) {
	previous := provisioningProfileRows
	t.Cleanup(func() { provisioningProfileRows = previous })
	provisioningProfileRows = nil
	if err := authapi.SSODomainRowsError(nil); err != nil {
		t.Fatalf("the embedded document lacks an SSO domain proof row: %v", err)
	}
	cfg := authconfig.Config{}
	cfg.Provisioning.Routes = true
	for name, limits := range map[string]*authapi.Limits{"every other gate open": testDomainLimits(t), "no dependency at all": nil} {
		var logs bytes.Buffer
		routes, err := ssoDomainProofRoutes(cfg, slog.New(slog.NewTextHandler(&logs, nil)), nil, authschema.ValidatedIdentifier{}, nil, nil, limits)
		if err != nil || len(routes) != 0 {
			t.Fatalf("%s, switch off: %d routes, err %v; want none and no error", name, len(routes), err)
		}
		if !strings.Contains(logs.String(), "sso domain proof routes") || !strings.Contains(logs.String(), "mounted=0/4") ||
			!strings.Contains(logs.String(), "reason="+ssoDomainReasonOff) {
			t.Fatalf("%s: start line %q, want mounted=0/4 and reason=%s", name, logs.String(), ssoDomainReasonOff)
		}
	}
}

// The routes mount only with the switch, AUTH_MEMBERSHIP_ROUTES, the shared limits and their rows (on the embedded
// document): with any one missing none mounts, with no error, and the start line names why.
func TestSSODomainProofRoutesMountOnlyWithEveryGate(t *testing.T) {
	previous := provisioningProfileRows
	t.Cleanup(func() { provisioningProfileRows = previous })
	pool, err := pgxpool.New(context.Background(), "postgres://auth@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	mount := func(rows []byte, membership bool, limits *authapi.Limits) (int, string) {
		provisioningProfileRows = rows
		cfg := authconfig.Config{SSODomainProofs: true}
		cfg.Provisioning.Routes = membership
		var logs bytes.Buffer
		routes, err := ssoDomainProofRoutes(cfg, slog.New(slog.NewTextHandler(&logs, nil)), pool, schema, nil, nil, limits)
		if err != nil {
			t.Fatalf("rows %v, membership %v, limits %v: %v", rows != nil, membership, limits != nil, err)
		}
		return len(routes), logs.String()
	}
	if err := authapi.SSODomainRowsError(nil); err != nil {
		t.Fatalf("the embedded document lacks an SSO domain proof row: %v", err)
	}
	withoutRows := documentWithoutSSODomainRows(t)
	for name, c := range map[string]struct {
		rows       []byte
		membership bool
		limits     *authapi.Limits
		want       int
		log        string
	}{
		"every gate, the embedded rows (the positive control)": {nil, true, testDomainLimits(t), authapi.SSODomainRouteCount(), "mounted=4/4"},
		"AUTH_MEMBERSHIP_ROUTES off":                           {nil, false, testDomainLimits(t), 0, "reason=" + ssoDomainReasonMembershipRoutesOff},
		"no shared limits":                                     {nil, true, nil, 0, "reason=" + ssoDomainReasonNoLimits},
		"a document without the rows":                          {withoutRows, true, testDomainLimits(t), 0, "reason=" + authapi.ProvisioningRowReason},
	} {
		n, logs := mount(c.rows, c.membership, c.limits)
		if n != c.want || !strings.Contains(logs, "sso domain proof routes") || !strings.Contains(logs, c.log) {
			t.Errorf("%s: %d routes, log %q; want %d and %q", name, n, logs, c.want, c.log)
		}
	}
}
