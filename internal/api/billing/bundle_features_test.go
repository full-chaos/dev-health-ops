package billing

import (
	"reflect"
	"sort"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// CHAOS-14926: the sync stores a bundle's agent_context_runtime key as agent_context_runtime (hosted MCP), never as ask_dev
// (the in-app chat): neither key grants the other.
func TestAddBundleFeatureKeysStoresAgentContextRuntimeAsGiven(t *testing.T) {
	for _, c := range []struct {
		features string
		want     []string
	}{
		{`["git_sync", "agent_context_runtime"]`, []string{"agent_context_runtime", "git_sync"}},
		{`{"agent_context_runtime": true}`, []string{"agent_context_runtime"}},
		{`["ask_dev", "agent_context_runtime"]`, []string{"agent_context_runtime", "ask_dev"}},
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
