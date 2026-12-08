package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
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

// garbageRolesTicks reads auth_owned_switch_ignored_total{name="AUTH_PLATFORM_ROLES_OWNED"} through testMeterReader
// (main_test.go); the total is cumulative over the test binary.
func garbageRolesTicks(t *testing.T) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := testMeterReader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || m.Name != "auth_owned_switch_ignored_total" {
				continue
			}
			for _, point := range sum.DataPoints {
				if name, ok := point.Attributes.Value("name"); ok && name.AsString() == garbageRolesSwitch {
					total += point.Value
				}
			}
		}
	}
	return total
}

// garbageRolesStoreOwned is the switch a users store query-api built carries.
func garbageRolesStoreOwned(t *testing.T, store any) bool {
	t.Helper()
	users, ok := store.(queryAPIUserStore)
	if !ok {
		t.Fatalf("store is %T, want queryAPIUserStore", store)
	}
	base, ok := users.queryAPIStoreBase.(policy.PGStore)
	if !ok {
		t.Fatalf("store base is %T, want policy.PGStore", users.queryAPIStoreBase)
	}
	return base.PlatformRolesOwned
}

// query-api reads a garbage AUTH_PLATFORM_ROLES_OWNED as on (fail closed): the parse, both users stores and the session
// read the posture check holds the role to, none of them an error.
func TestQueryAPIReadsAGarbagePlatformRolesSwitchAsOn(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://nobody:none@127.0.0.1:1/none?connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, value := range []string{"maybe", garbageRolesRaw} {
		owned, err := queryAPIPlatformRolesOwned(func(name string) string { return map[string]string{garbageRolesSwitch: value}[name] })
		if err != nil || !owned {
			t.Errorf("%s=%q: queryAPIPlatformRolesOwned = %v, %v; want on and no error", garbageRolesSwitch, value, owned, err)
		}
		settings := edgeSettings(map[string]string{accessTokenIssuerEnvVar: accessTestIssuer, garbageRolesSwitch: value})
		auth, store, err := buildQueryEdgeAuthenticatorFromEnv(settings, pool)
		if err != nil {
			t.Errorf("%s=%q: /query authenticator: %v, want one built with the switch on", garbageRolesSwitch, value, err)
		} else if !garbageRolesStoreOwned(t, store) || !policy.NewScope(auth, nil).ReadsPlatformRoles() {
			t.Errorf("%s=%q: the /query store or the /graphql scope reads the switch as off, want on", garbageRolesSwitch, value)
		}
		users, err := newEdgeUserStore(settings, pool)
		if err != nil {
			t.Errorf("%s=%q: edge users store: %v, want one built with the switch on", garbageRolesSwitch, value, err)
		} else if !garbageRolesStoreOwned(t, users) {
			t.Errorf("%s=%q: the edge users store reads the switch as off, want on", garbageRolesSwitch, value)
		}
		read, err := queryAPISessionRead(func(name string) string {
			return map[string]string{"AUTH_PROXY_SESSIONS": "true", garbageRolesSwitch: value}[name]
		})
		if err != nil || read == nil || len(read.Tables()) != 4 || read.Tables()[2].Table != "platform_role_assignments" {
			t.Errorf("%s=%q: session read %+v, %v; want the owned read with platform_role_assignments", garbageRolesSwitch, value, read, err)
		}
	}
}

// A garbage AUTH_PLATFORM_ROLES_OWNED starts query-api (product rule 3) with one WARN that names the switch
// (value_class invalid, the value length, resolved on; never the value) and one tick of auth_owned_switch_ignored_total.
func TestQueryAPIStartsOnAGarbagePlatformRolesSwitchWithOneWarnAndATick(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	before := garbageRolesTicks(t)
	plane, err := BuildWithLookup(func(name string) (string, bool) {
		if name == garbageRolesSwitch {
			return garbageRolesRaw, true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("Build = %v, want the process to start", err)
	}
	if plane.Close != nil {
		plane.Close()
	}
	garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs.String(), garbageRolesRaw), garbageRolesRaw, logs.String())
	if after := garbageRolesTicks(t); after-before != 1 {
		t.Errorf("counter %d -> %d after one start, want one tick", before, after)
	}
}

// Unset, empty, true and false are valid: query-api starts, no record names the switch, at any level, and no tick.
func TestQueryAPILogsNothingForAValidPlatformRolesSwitch(t *testing.T) {
	for _, value := range []string{"<unset>", "", "true", " FALSE "} {
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		before := garbageRolesTicks(t)
		plane, err := BuildWithLookup(func(name string) (string, bool) {
			if name == garbageRolesSwitch && value != "<unset>" {
				return value, true
			}
			return "", false
		})
		slog.SetDefault(previous)
		if err != nil {
			t.Errorf("%s=%q: Build = %v, want the process to start", garbageRolesSwitch, value, err)
			continue
		}
		if plane.Close != nil {
			plane.Close()
		}
		if records := garbageRolesRecords(t, logs.String(), ""); len(records) != 0 {
			t.Errorf("%s=%q: records %v name the switch, want none", garbageRolesSwitch, value, records)
		}
		if after := garbageRolesTicks(t); after != before {
			t.Errorf("%s=%q: counter %d -> %d, want no tick", garbageRolesSwitch, value, before, after)
		}
	}
}
