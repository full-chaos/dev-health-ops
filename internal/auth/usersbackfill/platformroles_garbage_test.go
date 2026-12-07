package usersbackfill

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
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

// garbageRolesConnect replaces connectFn with a stub that counts its calls and fails, for the test's lifetime.
func garbageRolesConnect(t *testing.T) *int {
	t.Helper()
	orig := connectFn
	t.Cleanup(func() { connectFn = orig })
	reached := 0
	connectFn = func(context.Context, cli.Env, string) (*pgxpool.Pool, authschema.ValidatedIdentifier, int) {
		reached++
		return nil, authschema.ValidatedIdentifier{}, cli.ExitFailure
	}
	return &reached
}

// users-backfill reads a garbage AUTH_PLATFORM_ROLES_OWNED as on: its options carry the switch on and the verb goes on
// to connect, with one WARN that names the switch, never the configuration error.
func TestUsersBackfillReadsAGarbagePlatformRolesSwitchAsOnWithOneWarn(t *testing.T) {
	reached := garbageRolesConnect(t)
	for _, value := range []string{"maybe", garbageRolesRaw} {
		opts, err := usersBackfillOptions(ownedLookup(value), true, 7)
		if err != nil || !opts.PlatformRolesOwned {
			t.Errorf("%s=%q: options %+v, %v; want PlatformRolesOwned true and no error", garbageRolesSwitch, value, opts, err)
		}
		before := *reached
		code, stdout, stderr := runAuthVerb(t, "users-backfill", ownedLookup(value), "-dry-run")
		logs := stdout + "\n" + stderr
		if *reached != before+1 || strings.Contains(logs, "must be true or false") {
			t.Errorf("%s=%q: exit %d, connect reached %v, log:\n%s\nwant the verb to go on to connect", garbageRolesSwitch, value, code, *reached != before, logs)
		}
		garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
	}
}

// platform-role-grant and platform-role-revoke read a garbage AUTH_PLATFORM_ROLES_OWNED as on: the switch gate passes
// and the verb goes on to connect, with one WARN that names the switch.
func TestPlatformRoleWriteVerbsPassTheGateOnAGarbagePlatformRolesSwitch(t *testing.T) {
	reached := garbageRolesConnect(t)
	for name, args := range platformRoleWriteArgs {
		for _, value := range []string{"maybe", garbageRolesRaw} {
			before := *reached
			code, stdout, stderr := runAuthVerb(t, name, ownedLookup(value), args...)
			logs := stdout + "\n" + stderr
			if code != cli.ExitFailure || *reached != before+1 || strings.Contains(logs, "must be true or false") {
				t.Errorf("%s %s=%q: exit %d, connect reached %v, log:\n%s\nwant the gate passed and the connect failure", name, garbageRolesSwitch, value, code, *reached != before, logs)
			}
			garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
		}
	}
}

// users-create -superuser reads a garbage AUTH_PLATFORM_ROLES_OWNED as on: it takes the owned path (as with true: it
// connects to read the platform roles), with one WARN that names the switch, never the configuration error.
func TestUsersCreateSuperuserTakesTheOwnedPathOnAGarbagePlatformRolesSwitch(t *testing.T) {
	reached := garbageRolesConnect(t)
	for _, value := range []string{"maybe", garbageRolesRaw} {
		before := *reached
		code, stdout, stderr := runUsersCreateVerb(t, map[string]string{"AUTH_USERS_OWNED": "true", garbageRolesSwitch: value}, goodPassword+"\n", append(createArgs, "-superuser")...)
		logs := stdout + "\n" + stderr
		if code != cli.ExitFailure || *reached != before+1 || strings.Contains(logs, "must be true or false") || strings.Contains(logs, goodPassword) {
			t.Errorf("%s=%q: exit %d, connect reached %v, log:\n%s\nwant the owned path (connect)", garbageRolesSwitch, value, code, *reached != before, logs)
		}
		garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
	}
}
