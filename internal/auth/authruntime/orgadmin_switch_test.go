package authruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// documentWithOrgAdminWriteRows is the embedded endpoint-profile document with rows planted for the two organization
// admin write routes, copies of the rename row: the embedded document has none yet (they ship with the rows PR).
func documentWithOrgAdminWriteRows(t *testing.T) []byte {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal(authv1.AuthServiceEndpointProfiles, &document); err != nil {
		t.Fatal(err)
	}
	rows := document["rows"].([]any)
	var base map[string]any
	for _, item := range rows {
		if row := item.(map[string]any); row["route"] == authapi.PatternOrgRename {
			base = row
		}
	}
	if base == nil {
		t.Fatal("no rename row in the embedded document")
	}
	for _, route := range authapi.OrgAdminWritePatterns() {
		clone := map[string]any{}
		for k, v := range base {
			clone[k] = v
		}
		clone["route"] = route
		clone["id"] = "POST " + route + " [dev-health-auth-service @api]"
		rows = append(rows, clone)
	}
	document["rows"] = rows
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// The organization admin write routes mount only with AUTH_MEMBERSHIP_ROUTES, AUTH_ORG_WRITES_OWNED and their own
// endpoint-profile rows: with any one missing they are not mounted, with no error, and the start line names why. The
// positive control proves the cell can see them.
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
	provisioningProfileRows = documentWithOrgAdminWriteRows(t)
	for name, c := range map[string]struct {
		membershipRoutes, orgWritesOwned bool
		want                             int
		reason                           string
	}{
		"rows, AUTH_ORG_WRITES_OWNED off": {true, false, 0, "reason=org_writes_not_owned"},
		"AUTH_MEMBERSHIP_ROUTES off":      {false, true, 0, "reason=membership_routes_off"},
		"both on (the positive control)":  {true, true, authapi.OrgAdminWriteRouteCount(), "mounted=2/2"},
	} {
		n, logs := mount(c.membershipRoutes, c.orgWritesOwned)
		if n != c.want || !strings.Contains(logs, "organization admin write routes") || !strings.Contains(logs, c.reason) {
			t.Errorf("%s: %d routes, log %q; want %d and %q", name, n, logs, c.want, c.reason)
		}
	}
	// Both switches on and the embedded document (no row for them yet): nothing is mounted, and the start line says why.
	provisioningProfileRows = nil
	var missing *authapi.ProvisioningRowError
	if err := authapi.OrgAdminWriteRowsError(nil); !errors.As(err, &missing) {
		t.Fatalf("the embedded document holds an organization admin write row already: %v", err)
	}
	if n, logs := mount(true, true); n != 0 || !strings.Contains(logs, authapi.ProvisioningRowReason) {
		t.Errorf("both switches on, no rows: %d routes, log %q; want none and the row reason", n, logs)
	}
}

// The switch alone keeps the routes dark: their rows are planted and AUTH_MEMBERSHIP_ROUTES is on, but with
// AUTH_ORG_WRITES_OWNED off no organization admin write route is mounted, and the start line names the switch.
func TestOrgAdminWriteRoutesStayDarkWithTheirRowsWhileTheSwitchIsOff(t *testing.T) {
	previous := provisioningProfileRows
	t.Cleanup(func() { provisioningProfileRows = previous })
	provisioningProfileRows = documentWithOrgAdminWriteRows(t)
	if err := authapi.OrgAdminWriteRowsError(provisioningProfileRows); err != nil {
		t.Fatalf("the planted document lacks an organization admin write row: %v", err)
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
