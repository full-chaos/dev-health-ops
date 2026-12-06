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

const (
	garbageRolesSwitch = "AUTH_PLATFORM_ROLES_OWNED"
	garbageRolesWarn   = garbageRolesSwitch + " ignored: not true or false, the switch is on"
	garbageRolesRaw    = "sk-test-0000000000000000synthetic"
)

// garbageRolesRecords returns every JSON log record, at any level, that names AUTH_PLATFORM_ROLES_OWNED: a message that
// starts with the name or any other field equal to it. It fails when any line of the log carries raw.
func garbageRolesRecords(t *testing.T, logs, raw string) []map[string]any {
	t.Helper()
	if raw != "" && strings.Contains(logs, raw) {
		t.Errorf("the log carries the value of %s; log:\n%s", garbageRolesSwitch, logs)
	}
	var records []map[string]any
	for _, line := range strings.Split(logs, "\n") {
		entry := map[string]any{}
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		named := strings.HasPrefix(fmt.Sprint(entry["msg"]), garbageRolesSwitch)
		for key, value := range entry {
			if key != "msg" && value == garbageRolesSwitch {
				named = true
			}
		}
		if named {
			records = append(records, entry)
		}
	}
	return records
}

// garbageRolesWarnedOnce fails unless records is the one WARN of an ignored value of the switch: its message, the name,
// value_class invalid, the value length and resolved on.
func garbageRolesWarnedOnce(t *testing.T, records []map[string]any, value, logs string) {
	t.Helper()
	if len(records) != 1 {
		t.Errorf("%s=%q: %d records name the switch, want 1; log:\n%s", garbageRolesSwitch, value, len(records), logs)
		return
	}
	r := records[0]
	if r["level"] != "WARN" || r["msg"] != garbageRolesWarn || r["name"] != garbageRolesSwitch ||
		r["value_class"] != "invalid" || r["value_len"] != float64(len(value)) || r["resolved"] != "on" {
		t.Errorf("%s=%q: record %v, want the WARN %q with value_class invalid, value_len %d and resolved on", garbageRolesSwitch, value, r, garbageRolesWarn, len(value))
	}
}

// garbageRolesRawOf is the value the records check looks for in the log: only the long synthetic one, which no other
// text carries.
func garbageRolesRawOf(value string) string {
	if value == garbageRolesRaw {
		return value
	}
	return ""
}

// garbageRolesLookup is the auth-migrate environment with AUTH_PLATFORM_ROLES_OWNED at value (unset for "<unset>") and
// users owned, with no migration URI.
func garbageRolesLookup(value string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		switch key {
		case garbageRolesSwitch:
			return value, value != "<unset>"
		case authconfig.EnvUsersOwned:
			return "true", true
		}
		return "", false
	}
}

// auth-migrate apply and grants read AUTH_PLATFORM_ROLES_OWNED for the session reader grants. A value that is not true
// or false reads as on: one WARN before any database (name, value_class invalid, value length, resolved on; never the
// value), never the configuration error.
func TestAuthMigrateWarnsOnceForAGarbagePlatformRolesSwitch(t *testing.T) {
	for _, verb := range [][]string{nil, {"grants"}} {
		for _, value := range []string{"maybe", garbageRolesRaw} {
			var stdout, stderr bytes.Buffer
			code := execute(context.Background(), verb, garbageRolesLookup(value), &stdout, &stderr)
			logs := stdout.String() + "\n" + stderr.String()
			if strings.Contains(logs, "must be true or false") {
				t.Errorf("%v %s=%q: the run refused the value; log:\n%s", verb, garbageRolesSwitch, value, logs)
			}
			if code != 1 {
				t.Errorf("%v %s=%q: exit %d, want 1 (no migration URI); log:\n%s", verb, garbageRolesSwitch, value, code, logs)
			}
			garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
		}
	}
}

// Unset, empty, true and false are valid: apply, grants and -check log no record that names the switch, at any level.
func TestAuthMigrateLogsNothingForAValidPlatformRolesSwitch(t *testing.T) {
	for _, verb := range [][]string{nil, {"grants"}, {"-check"}} {
		for _, value := range []string{"<unset>", "", "true", " FALSE "} {
			var stdout, stderr bytes.Buffer
			execute(context.Background(), verb, garbageRolesLookup(value), &stdout, &stderr)
			if records := garbageRolesRecords(t, stdout.String()+"\n"+stderr.String(), ""); len(records) != 0 {
				t.Errorf("%v %s=%q: records %v name the switch, want none", verb, garbageRolesSwitch, value, records)
			}
		}
	}
}

// restore-fence apply reads a garbage AUTH_PLATFORM_ROLES_OWNED as on: Apply runs with PlatformRolesOwned true, and one
// WARN names the switch.
func TestRestoreFenceApplyReadsAGarbagePlatformRolesSwitchAsOnWithOneWarn(t *testing.T) {
	path := platformRoleManifestFile(t)
	for _, value := range []string{"maybe", garbageRolesRaw} {
		store := &stubStore{timeline: 2}
		rc, out, errOut := runExecEnv(t, store, nil, map[string]string{garbageRolesSwitch: value}, "apply", "-manifest", path)
		if rc != 0 || !store.applyOpts.PlatformRolesOwned {
			t.Errorf("%s=%q: rc %d owned %v (stderr %q), want 0 and Apply with the switch on", garbageRolesSwitch, value, rc, store.applyOpts.PlatformRolesOwned, errOut)
		}
		logs := out + "\n" + errOut
		garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
	}
}
