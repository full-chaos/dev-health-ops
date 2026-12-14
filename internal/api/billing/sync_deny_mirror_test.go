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
// flag row and the license JSON, the same engine the three ACR decision sites call. The flag's min_tier (team) is above
// the community license, so no tier opens a key: the license JSON and the override row are the only openers.
func decision(t *testing.T, feature string, overrideEnabled *bool, licenseJSON []byte) bool {
	t.Helper()
	var enabled any
	if overrideEnabled != nil {
		enabled = *overrideEnabled
	}
	row := stateRow{values: []any{"team", true, enabled, nil, nil, "community", licenseJSON, "community"}}
	state, err := licensing.LoadState(context.Background(), stateQueryer{row: row}, "00000000-0000-4000-8000-000000000001", feature, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return licensing.Decide(feature, state).Allowed
}

// CHAOS-14926: the sync rewrites a plan bundle's agent_context_runtime key as agent_context_runtime: true in the license
// JSON. Through the real licensing.LoadState and Decide that opens hosted MCP (agent_context_runtime) and not the chat
// (ask_dev), and an admin's agent_context_runtime deny override still wins over the rewrite.
func TestSyncRewriteOfAnMCPBundleOpensAgentContextRuntimeNotAskDev(t *testing.T) {
	licenseJSON := rewrittenLicenseJSON(t, `["git_sync", "agent_context_runtime"]`)
	deny := false
	if decision(t, "agent_context_runtime", nil, nil) {
		t.Fatal("agent_context_runtime is open for a community organization with no license JSON: the rewrite would not be the opener")
	}
	if !decision(t, "agent_context_runtime", nil, licenseJSON) {
		t.Fatalf("the rewrite %s does not open agent_context_runtime for an organization with no override row", licenseJSON)
	}
	if decision(t, "ask_dev", nil, licenseJSON) {
		t.Fatalf("the rewrite %s opened ask_dev from an agent_context_runtime bundle", licenseJSON)
	}
	if decision(t, "agent_context_runtime", &deny, licenseJSON) {
		t.Fatalf("an agent_context_runtime deny override no longer denies after the rewrite %s", licenseJSON)
	}
}
