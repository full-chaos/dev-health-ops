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
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// documentWithoutOrgAdminWriteRows is the embedded endpoint-profile document without the two organization admin write rows.
func documentWithoutOrgAdminWriteRows(t *testing.T) []byte {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal(authv1.AuthServiceEndpointProfiles, &document); err != nil {
		t.Fatal(err)
	}
	drop := map[string]bool{}
	for _, route := range authapi.OrgAdminWritePatterns() {
		drop[route] = true
	}
	var kept []any
	for _, item := range document["rows"].([]any) {
		if route, _ := item.(map[string]any)["route"].(string); !drop[route] {
			kept = append(kept, item)
		}
	}
	if len(kept) != len(document["rows"].([]any))-authapi.OrgAdminWriteRouteCount() {
		t.Fatalf("the embedded document does not hold exactly one row per organization admin write route")
	}
	document["rows"] = kept
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// The organization admin write routes mount only with AUTH_MEMBERSHIP_ROUTES, AUTH_ORG_WRITES_OWNED and their own
// endpoint-profile rows: with any one missing they are not mounted, with no error, and the start line names why. The
// embedded document holds the rows, so the switch alone keeps them dark; the positive control proves the cell can see them.
func TestOrgAdminWriteRoutesMountOnlyWithBothSwitchesAndTheirRows(t *testing.T) {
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
	mount := func(membershipRoutes, orgWritesOwned bool) (int, string) {
		cfg := authconfig.Config{}
		cfg.Provisioning.Routes = membershipRoutes
		cfg.OrgWritesOwned = orgWritesOwned
		var logs bytes.Buffer
		routes, err := orgAdminWriteRoutes(cfg, slog.New(slog.NewTextHandler(&logs, nil)), pool, schema, nil, nil)
		if err != nil {
			t.Fatalf("membership routes %v, org writes %v: %v", membershipRoutes, orgWritesOwned, err)
		}
		return len(routes), logs.String()
	}
	provisioningProfileRows = nil
	if err := authapi.OrgAdminWriteRowsError(nil); err != nil {
		t.Fatalf("the embedded document lacks an organization admin write row: %v", err)
	}
	for name, c := range map[string]struct {
		membershipRoutes, orgWritesOwned bool
		want                             int
		reason                           string
	}{
		"embedded rows, AUTH_ORG_WRITES_OWNED off": {true, false, 0, "reason=org_writes_not_owned"},
		"AUTH_MEMBERSHIP_ROUTES off":               {false, true, 0, "reason=membership_routes_off"},
		"both on (the positive control)":           {true, true, authapi.OrgAdminWriteRouteCount(), "mounted=2/2"},
	} {
		n, logs := mount(c.membershipRoutes, c.orgWritesOwned)
		if n != c.want || !strings.Contains(logs, "organization admin write routes") || !strings.Contains(logs, c.reason) {
			t.Errorf("%s: %d routes, log %q; want %d and %q", name, n, logs, c.want, c.reason)
		}
	}
	// Both switches on and the rows removed: nothing is mounted, and the start line says why.
	provisioningProfileRows = documentWithoutOrgAdminWriteRows(t)
	if n, logs := mount(true, true); n != 0 || !strings.Contains(logs, authapi.ProvisioningRowReason) {
		t.Errorf("both switches on, no rows: %d routes, log %q; want none and the row reason", n, logs)
	}
}

// The switch alone keeps the routes dark: the embedded document holds both rows and AUTH_MEMBERSHIP_ROUTES is on, but
// with AUTH_ORG_WRITES_OWNED off no organization admin write route is mounted, and the start line names the switch.
func TestOrgAdminWriteRoutesStayDarkWithTheirRowsWhileTheSwitchIsOff(t *testing.T) {
	previous := provisioningProfileRows
	t.Cleanup(func() { provisioningProfileRows = previous })
	provisioningProfileRows = nil
	if err := authapi.OrgAdminWriteRowsError(nil); err != nil {
		t.Fatalf("the embedded document lacks an organization admin write row: %v", err)
	}
	cfg := authconfig.Config{}
	cfg.Provisioning.Routes = true
	cfg.OrgWritesOwned = false
	var logs bytes.Buffer
	routes, err := orgAdminWriteRoutes(cfg, slog.New(slog.NewTextHandler(&logs, nil)), nil, authschema.ValidatedIdentifier{}, nil, nil)
	if err != nil || len(routes) != 0 {
		t.Fatalf("rows present, AUTH_ORG_WRITES_OWNED off: %d routes, err %v; want none and no error", len(routes), err)
	}
	if !strings.Contains(logs.String(), "organization admin write routes") || !strings.Contains(logs.String(), "mounted=0/2") ||
		!strings.Contains(logs.String(), "reason="+orgWriteReasonNotOwned) {
		t.Fatalf("start line %q, want mounted=0/2 and reason=%s", logs.String(), orgWriteReasonNotOwned)
	}
}

// The provisioning routes' organization store follows AUTH_ORG_WRITES_OWNED: on, suspend, reactivate and deprovision
// also write go-api's is_active; off (the default), they write auth.organizations only.
func TestProvisioningOrgStoreFollowsTheOrgWritesSwitch(t *testing.T) {
	for _, on := range []bool{false, true} {
		cfg := authconfig.Config{}
		cfg.OrgWritesOwned = on
		if got := provisioningOrgConfig(cfg, nil, authschema.ValidatedIdentifier{}, nil, nil).OrgWritesOwned; got != on {
			t.Errorf("AUTH_ORG_WRITES_OWNED %v: store OrgWritesOwned = %v", on, got)
		}
	}
}
