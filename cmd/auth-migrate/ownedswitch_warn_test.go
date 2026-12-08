package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// auth-migrate reads AUTH_SSO_PROVIDERS_OWNED and AUTH_ORG_WRITES_OWNED for the grants pass. A value that is not true
// or false is one WARN before any database (name, value_class invalid, value length; never the value) and the switch is
// off; a valid value logs no record that names the switch, at any level, and -check reads neither.
func TestAuthMigrateWarnsOnceForAGarbageOwnedSwitch(t *testing.T) {
	// records returns every JSON record, at any level, that names the switch (a message that starts with the name or any
	// other field equal to it); it fails when any line carries the raw value.
	records := func(logs, name, raw string) []map[string]any {
		if raw != "" && strings.Contains(logs, raw) {
			t.Errorf("%s: the log carries the value; log:\n%s", name, logs)
		}
		var named []map[string]any
		for _, line := range strings.Split(logs, "\n") {
			entry := map[string]any{}
			if json.Unmarshal([]byte(line), &entry) != nil {
				continue
			}
			match := strings.HasPrefix(fmt.Sprint(entry["msg"]), name)
			for key, value := range entry {
				if key != "msg" && value == name {
					match = true
				}
			}
			if match {
				named = append(named, entry)
			}
		}
		return named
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
				logs := stdout.String() + "\n" + stderr.String()
				raw := ""
				if len(value) > 8 {
					raw = value
				}
				got := records(logs, name, raw)
				if len(got) != want {
					t.Errorf("%v %s=%q: %d records name the switch, want %d; log:\n%s", verb, name, value, len(got), want, logs)
					continue
				}
				if want == 1 && (got[0]["level"] != "WARN" || got[0]["msg"] != name+" ignored: not true or false, the switch is off" ||
					got[0]["value_class"] != "invalid" || got[0]["value_len"] != float64(len(value))) {
					t.Errorf("%v %s=%q: record %v, want the WARN with value_class invalid and value_len %d", verb, name, value, got[0], len(value))
				}
			}
		}
		var stdout, stderr bytes.Buffer
		execute(context.Background(), []string{"-check"}, func(key string) (string, bool) { return "yes", key == name }, &stdout, &stderr)
		if got := records(stdout.String()+"\n"+stderr.String(), name, ""); len(got) != 0 {
			t.Errorf("-check %s=yes: records %v name the switch, want none", name, got)
		}
	}
}
