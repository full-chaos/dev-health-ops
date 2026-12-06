package adminops

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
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

// dho admin reads a garbage AUTH_PLATFORM_ROLES_OWNED as on: the Operator carries the switch on, with one WARN that
// names it, never the platform_roles_owned_invalid error. The pool is built without connecting.
func TestAdminOperatorReadsAGarbagePlatformRolesSwitchAsOnWithOneWarn(t *testing.T) {
	dsn := func(secrets.LookupEnv, io.Writer) (secrets.Value, bool) {
		return secrets.NewValue("postgres://nobody:none@127.0.0.1:1/none?connect_timeout=1"), true
	}
	for _, value := range []string{"maybe", garbageRolesRaw} {
		var stdout, stderr bytes.Buffer
		env := cli.Env{Lookup: func(key string) (string, bool) { return value, key == garbageRolesSwitch }, Stdout: &stdout, Stderr: &stderr}
		op, closePool, code := operatorFor(context.Background(), env, dsn)
		closePool()
		logs := stdout.String() + "\n" + stderr.String()
		if code != 0 || !op.PlatformRolesOwned || strings.Contains(logs, "platform_roles_owned_invalid") {
			t.Errorf("%s=%q: code %d owned %v, log:\n%s\nwant code 0 and the switch on", garbageRolesSwitch, value, code, op.PlatformRolesOwned, logs)
		}
		garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
	}
}
