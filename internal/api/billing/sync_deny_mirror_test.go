package billing

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// stateRow is the one row licensing.LoadState reads; Scan copies its values into LoadState's destinations.
type stateRow struct {
	values []any
}

func (r stateRow) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return fmt.Errorf("scan: %d destinations for %d values", len(dest), len(r.values))
	}
	for i, value := range r.values {
		target := reflect.ValueOf(dest[i]).Elem()
		if value == nil {
			target.Set(reflect.Zero(target.Type()))
			continue
		}
		source := reflect.ValueOf(value)
		if target.Kind() == reflect.Ptr {
			pointer := reflect.New(target.Type().Elem())
			pointer.Elem().Set(source)
			target.Set(pointer)
			continue
		}
		target.Set(source)
	}
	return nil
}

type stateQueryer struct {
	row stateRow
}

func (q stateQueryer) QueryRow(context.Context, string, ...any) pgx.Row { return q.row }

// rewrittenLicenseJSON is what the Stripe sync stores in org_licenses.features_override for a plan whose bundle holds
// bundleFeatures: the real bundle read (addBundleFeatureKeys) and the real override object (setPlanFeatureFlags).
func rewrittenLicenseJSON(t *testing.T, bundleFeatures string) []byte {
	t.Helper()
	decoded, err := pyjson.DecodeString(bundleFeatures)
	if err != nil {
		t.Fatal(err)
	}
	set := map[string]bool{}
	addBundleFeatureKeys(set, decoded)
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	flags := pyjson.NewObject()
	setPlanFeatureFlags(flags, keys)
	text, err := pyjson.Dumps(flags)
	if err != nil {
		t.Fatal(err)
	}
	return []byte(text)
}

// decision is licensing.LoadState and licensing.Decide over one org_feature_overrides row (nil enabled = no row), the
// flag row and the license JSON, the same engine the three ACR decision sites call.
func decision(t *testing.T, feature string, overrideEnabled *bool, licenseJSON []byte) bool {
	t.Helper()
	var enabled any
	if overrideEnabled != nil {
		enabled = *overrideEnabled
	}
	row := stateRow{values: []any{"community", true, enabled, nil, nil, "team", licenseJSON, "team"}}
	state, err := licensing.LoadState(context.Background(), stateQueryer{row: row}, "00000000-0000-4000-8000-000000000001", feature, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return licensing.Decide(feature, state).Allowed
}

// CHAOS-14804: the sync rewrites a plan bundle's retired key as ask_dev: true in the license JSON. An organization whose admin
// denied the retired grant on an override stays denied only because migration 0171 mirrored that deny as an ask_dev deny
// override (an active override wins over the license JSON). Without the mirror the same rewrite opens it.
func TestSyncRewriteKeepsAMirroredLegacyDenyDenied(t *testing.T) {
	licenseJSON := rewrittenLicenseJSON(t, `["git_sync", "agent_context_runtime"]`)
	deny := false
	if !decision(t, "ask_dev", nil, licenseJSON) {
		t.Fatalf("control: the rewrite %s does not open ask_dev for an organization with no ask_dev row", licenseJSON)
	}
	if decision(t, "ask_dev", &deny, licenseJSON) {
		t.Fatalf("the rewrite %s opened ask_dev over a mirrored ask_dev deny override", licenseJSON)
	}
	if decision(t, "agent_context_runtime", &deny, licenseJSON) {
		t.Fatalf("the legacy deny override no longer denies after the rewrite %s", licenseJSON)
	}
}
