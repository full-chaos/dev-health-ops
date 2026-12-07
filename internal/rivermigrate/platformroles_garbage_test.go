package rivermigrate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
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

// The River step reads a garbage AUTH_PLATFORM_ROLES_OWNED as go-api does: on (fail closed). The api role manifest is
// the owned one and, with the sessions read on, the query-api leg carries the platform role read.
func TestRiverStepReadsAGarbagePlatformRolesSwitchAsOn(t *testing.T) {
	want, err := queryAPISessionReadFor(envLookup(map[string]string{garbageRolesSwitch: "true"}), true)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"maybe", garbageRolesRaw} {
		for _, sessions := range []string{"", "true"} {
			posture, sessionsOn, err := apiPostureFromLookup(envLookup(map[string]string{garbageRolesSwitch: value, "AUTH_PROXY_SESSIONS": sessions}))
			if err != nil {
				t.Errorf("%s=%q sessions=%q: %v, want the owned api manifest", garbageRolesSwitch, value, sessions, err)
				continue
			}
			if !reflect.DeepEqual(posture, postgresstore.APIPostureFor(sessions == "true", true)) || sessionsOn != (sessions == "true") {
				t.Errorf("%s=%q sessions=%q: the api manifest is not the owned one", garbageRolesSwitch, value, sessions)
			}
		}
		got, err := queryAPISessionReadFor(envLookup(map[string]string{garbageRolesSwitch: value}), true)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s=%q: query-api read %+v, %v; want the owned read %+v", garbageRolesSwitch, value, got, err, want)
		}
	}
}

// A garbage AUTH_PLATFORM_ROLES_OWNED is reported before the River step reads its database settings: with no migration
// database, or with no River roles, the run still refuses (exit 1), and the first line it prints is the one WARN.
func TestRiverStepWarnsOnAGarbagePlatformRolesSwitchBeforeItsDatabaseSettings(t *testing.T) {
	t.Parallel()

	cases := map[string]map[string]string{
		"no migration database": {},
		"no River roles":        {"MIGRATION_DATABASE_URI": "postgres://migration:secret@127.0.0.1:1/app"},
	}
	for name, base := range cases {
		for _, args := range [][]string{nil, {"--check"}, {"--apply-and-check"}} {
			for _, value := range []string{"maybe", garbageRolesRaw} {
				values := map[string]string{garbageRolesSwitch: value}
				for key, v := range base {
					values[key] = v
				}
				var stdout, stderr bytes.Buffer
				status := execute(context.Background(), args, env(values), &stdout, &stderr)
				logs := stderr.String()
				if status != 1 || strings.Contains(logs, "must be true or false") {
					t.Errorf("%s %v %s=%q: exit %d, stderr:\n%s\nwant exit 1 on the missing setting", name, args, garbageRolesSwitch, value, status, logs)
					continue
				}
				garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
				if first, _, _ := strings.Cut(logs, "\n"); !strings.Contains(first, garbageRolesWarn) {
					t.Errorf("%s %v %s=%q: the first line is %q, want the WARN; stderr:\n%s", name, args, garbageRolesSwitch, value, first, logs)
				}
			}
		}
	}
}

// With AUTH_PROXY_SESSIONS off a garbage AUTH_PLATFORM_ROLES_OWNED reads as on, so the query-api leg keeps its refusal
// (the platform role read needs the session read), and the one WARN for the value is printed before that refusal.
func TestRiverStepKeepsTheSessionsRefusalOnAGarbagePlatformRolesSwitchAndWarnsFirst(t *testing.T) {
	t.Parallel()

	const refusal = "AUTH_PLATFORM_ROLES_OWNED is on: AUTH_PROXY_SESSIONS must be on too"
	for _, value := range []string{"maybe", garbageRolesRaw} {
		values := map[string]string{"MIGRATION_DATABASE_URI": "postgres://migration:secret@127.0.0.1:1/app", "RIVER_DOMAIN_DATABASE_ROLE": "domain"}
		values["RIVER_QUEUE_DATABASE_ROLE"] = "queue"
		values["QUERY_API_DATABASE_ROLE"] = "qa"
		values[garbageRolesSwitch] = value
		var stdout, stderr bytes.Buffer
		status := execute(context.Background(), nil, env(values), &stdout, &stderr)
		logs := stderr.String()
		if status != 1 || !strings.Contains(logs, refusal) || strings.Contains(logs, "must be true or false") {
			t.Errorf("%s=%q: exit %d, stderr:\n%s\nwant exit 1 with the refusal %q", garbageRolesSwitch, value, status, logs, refusal)
			continue
		}
		garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs, garbageRolesRawOf(value)), value, logs)
		if warn := strings.Index(logs, garbageRolesWarn); warn < 0 || warn > strings.Index(logs, refusal) {
			t.Errorf("%s=%q: the WARN is not printed before the refusal; stderr:\n%s", garbageRolesSwitch, value, logs)
		}
	}
}

// With no query-api role (QUERY_API_DATABASE_ROLE unset or blank) the River step grants no query-api session read, so it does not
// refuse AUTH_PLATFORM_ROLES_OWNED on with AUTH_PROXY_SESSIONS off: the run goes past the queryAPIRole gate and stops later
// (here at the unreachable migration database). With the role set, the same run refuses (the control).
func TestRiverStepWithoutAQueryAPIRoleSkipsTheSessionsRefusal(t *testing.T) {
	t.Parallel()

	const refusal = "AUTH_PLATFORM_ROLES_OWNED is on: AUTH_PROXY_SESSIONS must be on too"
	for _, value := range []string{"true", garbageRolesRaw} {
		for _, role := range []string{"", " ", "qa"} {
			values := map[string]string{"MIGRATION_DATABASE_URI": "postgres://migration:secret@127.0.0.1:1/app", "RIVER_DOMAIN_DATABASE_ROLE": "domain"}
			values["RIVER_QUEUE_DATABASE_ROLE"] = "queue"
			values["AUTH_PROXY_SESSIONS"] = "false"
			values[garbageRolesSwitch] = value
			if role != "" {
				values["QUERY_API_DATABASE_ROLE"] = role
			}
			noRole := strings.TrimSpace(role) == ""
			var stdout, stderr bytes.Buffer
			status := execute(context.Background(), nil, env(values), &stdout, &stderr)
			logs := stderr.String()
			refused := strings.Contains(logs, refusal)
			if noRole && !strings.Contains(logs, "migration error: PostgreSQL migration endpoint unavailable") {
				t.Errorf("%s=%q, no query-api role: exit %d, want the run past the queryAPIRole gate to the database wait (\"migration error: PostgreSQL migration endpoint unavailable\"); stderr:\n%s", garbageRolesSwitch, value, status, logs)
			}
			if noRole && refused {
				t.Errorf("%s=%q, no query-api role: exit %d with the refusal %q, want no refusal (no query-api session read is granted); stderr:\n%s", garbageRolesSwitch, value, status, refusal, logs)
			}
			if !noRole && (status != 1 || !refused) {
				t.Errorf("%s=%q, query-api role set: exit %d, want exit 1 with the refusal %q; stderr:\n%s", garbageRolesSwitch, value, status, refusal, logs)
			}
			if status == 0 {
				t.Errorf("%s=%q, role %q: exit 0 against an unreachable migration database; stderr:\n%s", garbageRolesSwitch, value, role, logs)
			}
		}
	}
}
