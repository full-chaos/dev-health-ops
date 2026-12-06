package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// auth-migrate reads AUTH_SSO_PROVIDERS_OWNED and AUTH_ORG_WRITES_OWNED for the grants pass. A value that is not true
// or false is one WARN before any database (name, value_class invalid, value length; never the value) and the switch is
// off; a valid value logs nothing, and -check reads neither.
func TestAuthMigrateWarnsOnceForAGarbageOwnedSwitch(t *testing.T) {
	warns := func(logs, name, value string) int {
		n := 0
		for _, line := range strings.Split(logs, "\n") {
			entry := map[string]any{}
			if json.Unmarshal([]byte(line), &entry) != nil || entry["level"] != "WARN" || entry["name"] != name {
				continue
			}
			if value != "" && strings.Contains(line, value) {
				t.Errorf("%s: a WARN line carries the value: %s", name, line)
			}
			if entry["value_class"] == "invalid" {
				n++
			}
		}
		return n
	}
	for _, name := range []string{authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned} {
		for _, verb := range [][]string{nil, {"grants"}} {
			for value, want := range map[string]int{"sk-test-0000000000000000synthetic": 1, "yes": 1, "": 0, "true": 0, "false": 0} {
				lookup := func(key string) (string, bool) {
					switch key {
					case name:
						return value, true
					case authconfig.EnvUsersOwned:
						return "true", true
					}
					return "", false
				}
				var stdout, stderr bytes.Buffer
				if code := execute(context.Background(), verb, lookup, &stdout, &stderr); code != 1 {
					t.Fatalf("%v %s=%q: exit %d, want 1 (no migration URI); stderr:\n%s", verb, name, value, code, stderr.String())
				}
				if got := warns(stderr.String(), name, value); got != want {
					t.Errorf("%v %s=%q: %d WARN lines with value_class invalid, want %d; stderr:\n%s", verb, name, value, got, want, stderr.String())
				}
			}
		}
		var stdout, stderr bytes.Buffer
		execute(context.Background(), []string{"-check"}, func(key string) (string, bool) { return "yes", key == name }, &stdout, &stderr)
		if got := warns(stderr.String(), name, ""); got != 0 {
			t.Errorf("-check %s=yes: %d WARN lines, want 0", name, got)
		}
	}
}
