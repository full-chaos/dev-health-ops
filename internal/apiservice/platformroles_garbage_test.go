package apiservice

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/apimetrics"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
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

// garbageRolesTicks reads auth_owned_switch_ignored_total{name="AUTH_PLATFORM_ROLES_OWNED"} from the process provider (0
// without a point). It installs the provider when none is.
func garbageRolesTicks(t *testing.T) float64 {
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
		if strings.HasPrefix(line, "auth_owned_switch_ignored_total{") && strings.Contains(line, `name="`+garbageRolesSwitch+`"`) {
			value, err := strconv.ParseFloat(line[strings.LastIndex(line, " ")+1:], 64)
			if err != nil {
				t.Fatalf("parse %q: %v", line, err)
			}
			return value
		}
	}
	return 0
}

// go-api's readiness reads a garbage AUTH_PLATFORM_ROLES_OWNED as on: the manifest is the owned one, never a
// configuration error.
func TestGoAPIPostureReadsAGarbagePlatformRolesSwitchAsOn(t *testing.T) {
	sessions := AuthProxyConfig{Upstream: &url.URL{Scheme: "http", Host: "auth-service:8095"}, On: map[AuthAggregate]bool{AuthSessions: true}}
	for _, proxy := range []AuthProxyConfig{{}, sessions} {
		for _, value := range []string{"maybe", garbageRolesRaw} {
			got, err := apiPostureFor(proxy, envLookup(map[string]string{garbageRolesSwitch: value}))
			if err != nil {
				t.Errorf("%s=%q sessions=%v: %v, want the owned manifest", garbageRolesSwitch, value, proxy.Enabled(AuthSessions), err)
				continue
			}
			if want := postgres.APIPostureFor(proxy.Enabled(AuthSessions), true); !reflect.DeepEqual(got, want) {
				t.Errorf("%s=%q sessions=%v: the readiness manifest is not the owned one", garbageRolesSwitch, value, proxy.Enabled(AuthSessions))
			}
		}
	}
}

// A garbage AUTH_PLATFORM_ROLES_OWNED starts go-api with the switch on (product rule 3, fail closed): the start builds
// its dependencies with PlatformRolesOwned true, one WARN names the switch (value_class invalid, the value length,
// resolved on; never the value) and auth_owned_switch_ignored_total ticks once for it.
func TestGoAPIStartsOnAGarbagePlatformRolesSwitchWithOneWarnAndATick(t *testing.T) {
	t.Setenv("ENVIRONMENT", "development")
	ownedUsersProxies(t)
	t.Setenv(garbageRolesSwitch, garbageRolesRaw)
	before := garbageRolesTicks(t)
	var logs bytes.Buffer
	owned := false
	components, err := configureWith(context.Background(), reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second),
		slog.New(slog.NewJSONHandler(&logs, nil)), func(deps *Deps) { owned = deps.PlatformRolesOwned })
	closeComponents(components)
	if err != nil {
		t.Fatalf("start = %v, want a start with the switch on; log:\n%s", err, logs.String())
	}
	if !owned {
		t.Error("the start built PlatformRolesOwned false, want true (fail closed)")
	}
	garbageRolesWarnedOnce(t, garbageRolesRecords(t, logs.String(), garbageRolesRaw), garbageRolesRaw, logs.String())
	if after := garbageRolesTicks(t); after-before != 1 {
		t.Errorf("counter %v -> %v after one start, want one tick", before, after)
	}
}

// Unset, empty, true and false are valid: go-api starts, no record names the switch, at any level, and no tick.
func TestGoAPILogsNothingForAValidPlatformRolesSwitch(t *testing.T) {
	t.Setenv("ENVIRONMENT", "development")
	ownedUsersProxies(t)
	for _, value := range []string{"<unset>", "", "true", " FALSE "} {
		t.Setenv(garbageRolesSwitch, value)
		if value == "<unset>" {
			if err := os.Unsetenv(garbageRolesSwitch); err != nil {
				t.Fatal(err)
			}
		}
		before := garbageRolesTicks(t)
		var logs bytes.Buffer
		components, err := configure(context.Background(), reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second),
			slog.New(slog.NewJSONHandler(&logs, nil)))
		closeComponents(components)
		if err != nil {
			t.Errorf("%s=%q: start = %v, want a start", garbageRolesSwitch, value, err)
		}
		if records := garbageRolesRecords(t, logs.String(), ""); len(records) != 0 {
			t.Errorf("%s=%q: records %v name the switch, want none", garbageRolesSwitch, value, records)
		}
		if after := garbageRolesTicks(t); after != before {
			t.Errorf("%s=%q: counter %v -> %v, want no tick", garbageRolesSwitch, value, before, after)
		}
	}
}
