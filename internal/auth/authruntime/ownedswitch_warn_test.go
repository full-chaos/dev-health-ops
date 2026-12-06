package authruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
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

// ownedSwitchRecords returns every JSON log record, at any level, that names the switch: a message that starts with the
// name or any other field equal to it. It fails when any line of the log carries the raw value.
func ownedSwitchRecords(t *testing.T, logs, name, raw string) []map[string]any {
	t.Helper()
	if raw != "" && strings.Contains(logs, raw) {
		t.Errorf("%s: the log carries the value; log:\n%s", name, logs)
	}
	var records []map[string]any
	for _, line := range strings.Split(logs, "\n") {
		entry := map[string]any{}
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		named := strings.HasPrefix(fmt.Sprint(entry["msg"]), name)
		for key, value := range entry {
			if key != "msg" && value == name {
				named = true
			}
		}
		if named {
			records = append(records, entry)
		}
	}
	return records
}

// ownedSwitchWarnedOnce fails unless records is the one WARN of an ignored value of the switch: its message, the name,
// value_class invalid and the value length.
func ownedSwitchWarnedOnce(t *testing.T, records []map[string]any, name, value, logs string) {
	t.Helper()
	if len(records) != 1 {
		t.Errorf("%s: %d records name the switch, want 1; log:\n%s", name, len(records), logs)
		return
	}
	r := records[0]
	if r["level"] != "WARN" || r["msg"] != name+" ignored: not true or false, the switch is off" || r["name"] != name ||
		r["value_class"] != "invalid" || r["value_len"] != float64(len(value)) {
		t.Errorf("%s: record %v, want the WARN with value_class invalid and value_len %d", name, r, len(value))
	}
}

func ownedSwitchValue(s string) *string { return &s }

// ownedSwitchTicks reads auth_owned_switch_ignored_total{name} from the process provider (0 without a point). It installs
// the provider when none is, so only a cell that wants no tick reads it before Execute.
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

// ownedSwitchChildEnv names the switch for TestOwnedSwitchGarbageStartChild, which runs only in a child process.
const ownedSwitchChildEnv = "AUTHRUNTIME_OWNED_SWITCH_CHILD"

// A value of an owned switch that is not true or false starts auth-service (product rule 3): one WARN naming the switch
// with value_class invalid and the value length, never the value, and one tick of auth_owned_switch_ignored_total for
// that switch per start. Each switch runs in a new process, so the meter provider is the one Execute installs.
func TestAuthServiceWarnsOnceForAGarbageOwnedSwitchAndTicksItsCounter(t *testing.T) {
	for _, name := range []string{authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned, authconfig.EnvSSODomainProofs} {
		child := exec.Command(os.Args[0], "-test.run=^TestOwnedSwitchGarbageStartChild$", "-test.v", "-test.count=1")
		child.Env = append(os.Environ(), ownedSwitchChildEnv+"="+name)
		out, err := child.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "--- PASS: TestOwnedSwitchGarbageStartChild") {
			t.Errorf("%s: child start %v; output:\n%s", name, err, out)
		}
	}
}

// The child of TestAuthServiceWarnsOnceForAGarbageOwnedSwitchAndTicksItsCounter: nothing installs a meter provider
// before Execute.
func TestOwnedSwitchGarbageStartChild(t *testing.T) {
	name := os.Getenv(ownedSwitchChildEnv)
	if name == "" {
		t.Skip("runs only as the child of TestAuthServiceWarnsOnceForAGarbageOwnedSwitchAndTicksItsCounter")
	}
	garbage := "sk-test-0000000000000000synthetic"
	var logs bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	Execute(ctx, nil, lookupFrom(ownedSwitchEnv(name, &garbage)), IO{Stdout: &logs, Stderr: &logs})
	if strings.Contains(logs.String(), "must be true or false") {
		t.Fatalf("%s: the start refused the value; log:\n%s", name, logs.String())
	}
	ownedSwitchWarnedOnce(t, ownedSwitchRecords(t, logs.String(), name, garbage), name, garbage, logs.String())
	if ticks := ownedSwitchTicks(t, name); ticks != 1 {
		t.Errorf("%s: counter %v after one start, want 1", name, ticks)
	}
}

// Unset, empty, true and false are valid: no record names the switch, at any level, and no tick.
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
			if records := ownedSwitchRecords(t, logs.String(), name, ""); len(records) != 0 {
				t.Errorf("%s=%q: records %v name the switch, want none", name, shown, records)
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
		if records := ownedSwitchRecords(t, stdout.String()+"\n"+stderr.String(), name, ""); len(records) != 0 {
			t.Errorf("%s: --healthcheck records %v name the switch, want none", name, records)
		}
		if after := ownedSwitchTicks(t, name); after != before {
			t.Errorf("%s: --healthcheck counter %v -> %v, want no tick", name, before, after)
		}
	}
}

// platformRolesSwitch is AUTH_PLATFORM_ROLES_OWNED; platformRolesChildEnv carries its value to
// TestAuthServiceGarbagePlatformRolesSwitchStartChild, which runs only in a child process.
const (
	platformRolesSwitch   = "AUTH_PLATFORM_ROLES_OWNED"
	platformRolesChildEnv = "AUTHRUNTIME_PLATFORM_ROLES_CHILD"
)

// A value of AUTH_PLATFORM_ROLES_OWNED that is not true or false starts auth-service with the switch on (fail closed):
// one WARN naming the switch with value_class invalid, the value length and resolved on, never the value, and one tick
// of auth_owned_switch_ignored_total for it per start. Each value runs in a new process, so the meter provider is the
// one Execute installs.
func TestAuthServiceStartsOnAGarbagePlatformRolesSwitchWithOneWarnAndATick(t *testing.T) {
	for _, value := range []string{"maybe", "sk-test-0000000000000000synthetic"} {
		child := exec.Command(os.Args[0], "-test.run=^TestAuthServiceGarbagePlatformRolesSwitchStartChild$", "-test.v", "-test.count=1")
		child.Env = append(os.Environ(), platformRolesChildEnv+"="+value)
		out, err := child.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "--- PASS: TestAuthServiceGarbagePlatformRolesSwitchStartChild") {
			t.Errorf("%s=%q: child start %v; output:\n%s", platformRolesSwitch, value, err, out)
		}
	}
}

// The child of TestAuthServiceStartsOnAGarbagePlatformRolesSwitchWithOneWarnAndATick: nothing installs a meter provider
// before Execute.
func TestAuthServiceGarbagePlatformRolesSwitchStartChild(t *testing.T) {
	value := os.Getenv(platformRolesChildEnv)
	if value == "" {
		t.Skip("runs only as the child of TestAuthServiceStartsOnAGarbagePlatformRolesSwitchWithOneWarnAndATick")
	}
	var logs bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	Execute(ctx, nil, lookupFrom(ownedSwitchEnv(platformRolesSwitch, &value)), IO{Stdout: &logs, Stderr: &logs})
	if strings.Contains(logs.String(), "must be true or false") {
		t.Fatalf("%s=%q: the start refused the value; log:\n%s", platformRolesSwitch, value, logs.String())
	}
	raw := ""
	if len(value) > 8 {
		raw = value
	}
	records := ownedSwitchRecords(t, logs.String(), platformRolesSwitch, raw)
	if len(records) != 1 {
		t.Fatalf("%s=%q: %d records name the switch, want 1; log:\n%s", platformRolesSwitch, value, len(records), logs.String())
	}
	r := records[0]
	if r["level"] != "WARN" || r["msg"] != platformRolesSwitch+" ignored: not true or false, the switch is on" || r["name"] != platformRolesSwitch ||
		r["value_class"] != "invalid" || r["value_len"] != float64(len(value)) || r["resolved"] != "on" {
		t.Errorf("%s=%q: record %v, want the WARN with value_class invalid, value_len %d and resolved on", platformRolesSwitch, value, r, len(value))
	}
	if ticks := ownedSwitchTicks(t, platformRolesSwitch); ticks != 1 {
		t.Errorf("%s=%q: counter %v after one start, want 1", platformRolesSwitch, value, ticks)
	}
}

// Unset, empty, true and false are valid: no record names AUTH_PLATFORM_ROLES_OWNED, at any level, and no tick.
func TestAuthServiceLogsNothingForAValidPlatformRolesSwitch(t *testing.T) {
	for _, value := range []*string{nil, ownedSwitchValue(""), ownedSwitchValue("true"), ownedSwitchValue(" FALSE ")} {
		before := ownedSwitchTicks(t, platformRolesSwitch)
		var logs bytes.Buffer
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		Execute(ctx, nil, lookupFrom(ownedSwitchEnv(platformRolesSwitch, value)), IO{Stdout: &logs, Stderr: &logs})
		shown := "<unset>"
		if value != nil {
			shown = *value
		}
		if records := ownedSwitchRecords(t, logs.String(), platformRolesSwitch, ""); len(records) != 0 {
			t.Errorf("%s=%q: records %v name the switch, want none", platformRolesSwitch, shown, records)
		}
		if after := ownedSwitchTicks(t, platformRolesSwitch); after != before {
			t.Errorf("%s=%q: counter %v -> %v, want no tick", platformRolesSwitch, shown, before, after)
		}
	}
}
