package edgetoken

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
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

// mint edge-token reads a garbage AUTH_PLATFORM_ROLES_OWNED as on: the lookup reads the auth platform roles, with one
// WARN that names the switch (on the default logger or the verb's error writer), never the configuration error.
func TestRunReadsAGarbagePlatformRolesSwitchAsOnWithOneWarn(t *testing.T) {
	useEdDSAEnv(t)
	for _, value := range []string{"maybe", garbageRolesRaw} {
		t.Setenv(garbageRolesSwitch, value)
		var logs, errOut bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		db := &fakeDB{active: true}
		var opened, closed bool
		err := run(context.Background(), []string{"-org", testOrg}, &bytes.Buffer{}, &errOut, opener(db, &opened, &closed))
		slog.SetDefault(previous)
		all := logs.String() + "\n" + errOut.String()
		if err != nil {
			t.Errorf("%s=%q: run = %v, want a token with the switch on", garbageRolesSwitch, value, err)
			continue
		}
		if !strings.Contains(db.sql, "platform_role_assignments") {
			t.Errorf("%s=%q: the lookup does not read the auth platform roles, want the switch on", garbageRolesSwitch, value)
		}
		garbageRolesWarnedOnce(t, garbageRolesRecords(t, all, garbageRolesRawOf(value)), value, all)
	}
}

// A mint whose caller resolved AUTH_PLATFORM_ROLES_OWNED for its run (WithPlatformRolesOwned) uses that value: it does
// not read the switch again and writes no WARN for it, whatever the environment holds.
func TestRunUsesAResolvedPlatformRolesSwitchWithoutAWarn(t *testing.T) {
	useEdDSAEnv(t)
	for env, resolved := range map[string]bool{"maybe": false, "false": true, garbageRolesRaw: true} {
		t.Setenv(garbageRolesSwitch, env)
		var logs, errOut bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		db := &fakeDB{active: true}
		var opened, closed bool
		err := run(WithPlatformRolesOwned(context.Background(), resolved), []string{"-org", testOrg}, &bytes.Buffer{}, &errOut, opener(db, &opened, &closed))
		slog.SetDefault(previous)
		all := logs.String() + "\n" + errOut.String()
		if err != nil {
			t.Errorf("%s=%q, resolved %v: run = %v", garbageRolesSwitch, env, resolved, err)
			continue
		}
		if got := strings.Contains(db.sql, "platform_role_assignments"); got != resolved {
			t.Errorf("%s=%q, resolved %v: the lookup reads the auth platform roles = %v, want the resolved value", garbageRolesSwitch, env, resolved, got)
		}
		if records := garbageRolesRecords(t, all, garbageRolesRawOf(env)); len(records) != 0 {
			t.Errorf("%s=%q, resolved %v: %d records name the switch, want none (the caller warned once for its run); log:\n%s", garbageRolesSwitch, env, resolved, len(records), all)
		}
	}
}
