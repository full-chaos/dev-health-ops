package licensing

import (
	"reflect"
	"testing"
)

func TestCanonicalFeatureKeyMapsOnlyTheRetiredKey(t *testing.T) {
	for _, c := range []struct{ key, want string }{
		{"agent_context_runtime", "ask_dev"},
		{"ask_dev", "ask_dev"},
		{"git_sync", "git_sync"},
		{"", ""},
		{"Agent_Context_Runtime", "Agent_Context_Runtime"},
	} {
		if got := CanonicalFeatureKey(c.key); got != c.want {
			t.Errorf("CanonicalFeatureKey(%q) = %q, want %q", c.key, got, c.want)
		}
	}
}

func TestCanonicalFeatureKeysMapsInOrderAndLeavesTheInputAlone(t *testing.T) {
	input := []string{"git_sync", "agent_context_runtime", "webhooks", "agent_context_runtime"}
	got := CanonicalFeatureKeys(input)
	if want := []string{"git_sync", "ask_dev", "webhooks", "ask_dev"}; !reflect.DeepEqual(got, want) {
		t.Errorf("CanonicalFeatureKeys = %v, want %v", got, want)
	}
	if input[1] != "agent_context_runtime" {
		t.Errorf("the input slice was changed: %v", input)
	}
	plain := []string{"git_sync", "ask_dev"}
	if got := CanonicalFeatureKeys(plain); !reflect.DeepEqual(got, plain) {
		t.Errorf("a list without the retired key changed: %v", got)
	}
}

func TestIsRetiredFeatureKeyNamesOnlyAgentContextRuntime(t *testing.T) {
	for key, want := range map[string]bool{"agent_context_runtime": true, "ask_dev": false, "": false, "Agent_Context_Runtime": false} {
		if got := IsRetiredFeatureKey(key); got != want {
			t.Errorf("IsRetiredFeatureKey(%q) = %v, want %v", key, got, want)
		}
	}
}
