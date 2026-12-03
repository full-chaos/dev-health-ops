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

// documentWithOrgWriteRows is the embedded endpoint-profile document with rows planted for the two organization write
// routes, copies of the rename row: the embedded document has none yet (they ship with the rows PR).
func documentWithOrgWriteRows(t *testing.T) []byte {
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
	for _, route := range authapi.OrgWritePatterns() {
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

// The organization write routes mount only with AUTH_MEMBERSHIP_ROUTES, AUTH_ORG_WRITES_OWNED and their endpoint-profile
// rows: with any one missing they are not mounted, with no error, and the start line names why. The last case proves the
// cell can see them.
func TestOrgWriteRoutesMountOnlyWithBothSwitchesAndTheirRows(t *testing.T) {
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
		routes, err := orgWriteRoutes(cfg, slog.New(slog.NewTextHandler(&logs, nil)), pool, schema, nil, nil)
		if err != nil {
			t.Fatalf("membership routes %v, org writes %v: %v", membershipRoutes, orgWritesOwned, err)
		}
		return len(routes), logs.String()
	}
	provisioningProfileRows = documentWithOrgWriteRows(t)
	for name, c := range map[string]struct {
		membershipRoutes, orgWritesOwned bool
		want                             int
		reason                           string
	}{
		"AUTH_ORG_WRITES_OWNED off":      {true, false, 0, "reason=org_writes_not_owned"},
		"AUTH_MEMBERSHIP_ROUTES off":     {false, true, 0, "reason=membership_routes_off"},
		"both on (the positive control)": {true, true, authapi.OrgWriteRouteCount(), "mounted=2/2"},
	} {
		n, logs := mount(c.membershipRoutes, c.orgWritesOwned)
		if n != c.want || !strings.Contains(logs, "organization write routes") || !strings.Contains(logs, c.reason) {
			t.Errorf("%s: %d routes, log %q; want %d and %q", name, n, logs, c.want, c.reason)
		}
	}
	// The embedded document has no row for them yet: both switches on still mount nothing, and the start line says why.
	provisioningProfileRows = nil
	if n, logs := mount(true, true); n != 0 || !strings.Contains(logs, authapi.ProvisioningRowReason) {
		t.Errorf("both switches on, the embedded document: %d routes, log %q; want none and the row reason", n, logs)
	}
}
