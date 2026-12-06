package authruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/apimetrics"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

func ownedSwitchEnv(name string, value *string) map[string]string {
	env := map[string]string{
		authconfig.EnvDatabaseURI:    "postgres://auth@127.0.0.1:1/devhealth",
		authconfig.EnvSigningKeyFile: "/nonexistent",
		authconfig.EnvSigningKeyID:   "owned-switch-warn-test",
		authconfig.EnvUsersOwned:     "true",
	}
	if value != nil {
		env[name] = *value
	}
	return env
}

// ownedSwitchWarns returns the WARN lines of logs that name the switch, failing when one carries the raw value.
func ownedSwitchWarns(t *testing.T, logs, name, value string) []map[string]any {
	t.Helper()
	var warns []map[string]any
	for _, line := range strings.Split(logs, "\n") {
		entry := map[string]any{}
		if json.Unmarshal([]byte(line), &entry) != nil || entry["level"] != "WARN" || entry["name"] != name {
			continue
		}
		if strings.TrimSpace(value) != "" && strings.Contains(line, value) {
			t.Errorf("%s: a WARN line carries the value: %s", name, line)
		}
		warns = append(warns, entry)
	}
	return warns
}

func ownedSwitchValue(s string) *string { return &s }

// ownedSwitchTicks reads auth_owned_switch_ignored_total{name} from the provider auth-service installed (0 without a point).
func ownedSwitchTicks(t *testing.T, name string) float64 {
	t.Helper()
	source, err := apimetrics.Install()
	if err != nil || source == nil {
		t.Fatalf("installed source %v, error %v", source, err)
	}
	var exposition bytes.Buffer
	if err := source.WritePrometheus(&exposition); err != nil {
		t.Fatalf("write exposition: %v", err)
	}
	for _, line := range strings.Split(exposition.String(), "\n") {
		if strings.HasPrefix(line, "auth_owned_switch_ignored_total{") && strings.Contains(line, `name="`+name+`"`) {
			value, err := strconv.ParseFloat(line[strings.LastIndex(line, " ")+1:], 64)
			if err != nil {
				t.Fatalf("parse %q: %v", line, err)
			}
			return value
		}
	}
	return 0
}

// A value of an owned switch that is not true or false starts auth-service (product rule 3): one WARN naming the switch
// with value_class invalid and the value length, never the value, and one tick of auth_owned_switch_ignored_total for
// that switch per start.
func TestAuthServiceWarnsOnceForAGarbageOwnedSwitchAndTicksItsCounter(t *testing.T) {
	for _, name := range []string{authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned, authconfig.EnvSSODomainProofs} {
		garbage := "sk-test-0000000000000000synthetic"
		before := ownedSwitchTicks(t, name)
		var logs bytes.Buffer
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		Execute(ctx, nil, lookupFrom(ownedSwitchEnv(name, &garbage)), IO{Stdout: &logs, Stderr: &logs})
		if strings.Contains(logs.String(), "must be true or false") {
			t.Errorf("%s: the start refused the value; log:\n%s", name, logs.String())
			continue
		}
		warns := ownedSwitchWarns(t, logs.String(), name, garbage)
		if len(warns) != 1 || warns[0]["value_class"] != "invalid" || warns[0]["value_len"] != float64(len(garbage)) {
			t.Errorf("%s: WARN lines %v, want one with value_class invalid and value_len %d; log:\n%s", name, warns, len(garbage), logs.String())
		}
		if after := ownedSwitchTicks(t, name); after != before+1 {
			t.Errorf("%s: counter %v -> %v, want one tick", name, before, after)
		}
	}
}

// Unset, empty, true and false are valid: no WARN line and no tick.
func TestAuthServiceLogsNothingForAValidOwnedSwitch(t *testing.T) {
	for _, name := range []string{authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned, authconfig.EnvSSODomainProofs} {
		for _, value := range []*string{nil, ownedSwitchValue(""), ownedSwitchValue("true"), ownedSwitchValue(" FALSE ")} {
			before := ownedSwitchTicks(t, name)
			var logs bytes.Buffer
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			Execute(ctx, nil, lookupFrom(ownedSwitchEnv(name, value)), IO{Stdout: &logs, Stderr: &logs})
			shown := "<unset>"
			if value != nil {
				shown = *value
			}
			if warns := ownedSwitchWarns(t, logs.String(), name, ""); len(warns) != 0 {
				t.Errorf("%s=%q: WARN lines %v, want none", name, shown, warns)
			}
			if after := ownedSwitchTicks(t, name); after != before {
				t.Errorf("%s=%q: counter %v -> %v, want no tick", name, shown, before, after)
			}
		}
	}
}

// The --healthcheck probe reads the configuration and logs nothing about an owned switch, whatever its value.
func TestHealthcheckLogsNothingForAGarbageOwnedSwitch(t *testing.T) {
	for _, name := range []string{authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned, authconfig.EnvSSODomainProofs} {
		garbage := "yes"
		before := ownedSwitchTicks(t, name)
		var stdout, stderr bytes.Buffer
		Execute(context.Background(), []string{"--healthcheck"}, lookupFrom(ownedSwitchEnv(name, &garbage)), IO{Stdout: &stdout, Stderr: &stderr})
		if warns := ownedSwitchWarns(t, stdout.String()+"\n"+stderr.String(), name, ""); len(warns) != 0 {
			t.Errorf("%s: --healthcheck WARN lines %v, want none", name, warns)
		}
		if after := ownedSwitchTicks(t, name); after != before {
			t.Errorf("%s: --healthcheck counter %v -> %v, want no tick", name, before, after)
		}
	}
}
