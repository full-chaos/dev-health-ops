package billing

import (
	"reflect"
	"sort"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// CHAOS-14804: a sync after the grant copy keeps ask_dev and never rebuilds the retired agent_context_runtime key into
// org_licenses.features_override.
func TestAddBundleFeatureKeysStoresTheRetiredKeyAsAskDev(t *testing.T) {
	for _, c := range []struct {
		features string
		want     []string
	}{
		{`["git_sync", "agent_context_runtime"]`, []string{"ask_dev", "git_sync"}},
		{`{"agent_context_runtime": true}`, []string{"ask_dev"}},
		{`["ask_dev", "agent_context_runtime"]`, []string{"ask_dev"}},
		{`["ask_dev"]`, []string{"ask_dev"}},
		{`"agent_context_runtime"`, []string{}},
		{`["not_a_registry_key", "webhooks"]`, []string{"webhooks"}},
		{`[]`, []string{}},
	} {
		decoded, err := pyjson.DecodeString(c.features)
		if err != nil {
			t.Fatal(err)
		}
		set := map[string]bool{}
		addBundleFeatureKeys(set, decoded)
		got := make([]string, 0, len(set))
		for key := range set {
			got = append(got, key)
		}
		sort.Strings(got)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("features %s give %v, want %v", c.features, got, c.want)
		}
	}
}
