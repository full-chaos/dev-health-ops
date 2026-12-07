package apiservice

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

func usersOwnedLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

var allUsersProxies = map[string]string{
	"AUTH_PROXY_URL": "http://auth-service:8095", "AUTH_PROXY_SESSIONS": "true",
	"AUTH_PROXY_LOCAL_LOGIN": "true", "AUTH_PROXY_CREDENTIALS": "true",
}

func parseUsersOwnedFor(t *testing.T, values map[string]string) error {
	t.Helper()
	lookup := usersOwnedLookup(values)
	proxy, err := ParseAuthProxyConfig(lookup)
	if err != nil {
		t.Fatalf("proxy config: %v", err)
	}
	return ParseUsersOwned(lookup, proxy, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
}

func withUsersOwned(value *string) map[string]string {
	values := map[string]string{}
	for key, v := range allUsersProxies {
		values[key] = v
	}
	if value != nil {
		values["AUTH_USERS_OWNED"] = *value
	}
	return values
}

func TestUsersOwnedAnyBoolOrUnsetStartsOwned(t *testing.T) {
	values := []string{"true", "false", ""}
	for index := range values {
		if err := parseUsersOwnedFor(t, withUsersOwned(&values[index])); err != nil {
			t.Fatalf("AUTH_USERS_OWNED=%q: %v, want no error", values[index], err)
		}
	}
	if err := parseUsersOwnedFor(t, withUsersOwned(nil)); err != nil {
		t.Fatalf("unset: %v, want no error", err)
	}
}

// startWithUsersOwned starts go-api through configure, the real start path, with the three owned-users proxies on,
// AUTH_USERS_OWNED set to value (unset when nil), a capturing JSON logger and a test meter provider as the global one.
// It returns the WARN lines about the switch, the whole log output, the auth_users_owned_ignored_total sums by value_class
// and the start error.
func startWithUsersOwned(t *testing.T, value *string) (warns []string, output string, ticks map[string]int64, err error) {
	t.Helper()
	t.Setenv("ENVIRONMENT", "development")
	ownedUsersProxies(t)
	if value == nil {
		if err := os.Unsetenv("AUTH_USERS_OWNED"); err != nil {
			t.Fatal(err)
		}
	} else {
		t.Setenv("AUTH_USERS_OWNED", *value)
	}
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	components, err := configure(ctx, reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second), slog.New(slog.NewJSONHandler(&logs, nil)))
	closeComponents(components)
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "AUTH_USERS_OWNED ignored") {
			warns = append(warns, line)
		}
	}
	var collected metricdata.ResourceMetrics
	if collectErr := reader.Collect(context.Background(), &collected); collectErr != nil {
		t.Fatalf("collect: %v", collectErr)
	}
	ticks = map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "auth_users_owned_ignored_total" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				class, _ := point.Attributes.Value("value_class")
				ticks[class.AsString()] += point.Value
			}
		}
	}
	return warns, logs.String(), ticks, err
}

func usersOwnedValue(value string) *string { return &value }

// A garbage AUTH_USERS_OWNED never refuses the start: go-api writes one WARN, ticks the counter and starts owned.
func TestUsersOwnedGarbageWarnsAndStartsOwned(t *testing.T) {
	warns, _, ticks, err := startWithUsersOwned(t, usersOwnedValue("maybe"))
	if err != nil {
		t.Fatalf("start = %v, want a start", err)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], `"value_class":"invalid"`) || !strings.Contains(warns[0], `"value_len":5`) {
		t.Fatalf("WARN lines %q, want one with value_class invalid and value_len 5", warns)
	}
	if len(ticks) != 1 || ticks["invalid"] != 1 {
		t.Fatalf("counter %v, want one tick with value_class invalid", ticks)
	}
}

// The raw value of AUTH_USERS_OWNED never reaches the go-api log or a counter label, whatever it holds.
func TestUsersOwnedNeverLogsTheRawValue(t *testing.T) {
	const secretShaped = "sk-test-00000000000000000000synthetic"
	for _, tc := range []struct {
		name  string
		value *string
		warns int
		class string
		size  int
	}{
		{"unset", nil, 1, "unset", 0},
		{"empty", usersOwnedValue(""), 1, "empty", 0},
		{"false", usersOwnedValue("false"), 1, "false", 5},
		{"padded false", usersOwnedValue("  False  "), 1, "false", 9},
		{"true", usersOwnedValue("true"), 0, "", 0},
		{"padded and upper case true", usersOwnedValue(" TRUE "), 0, "", 0},
		{"true with a trailing space", usersOwnedValue("true "), 0, "", 0},
		{"garbage", usersOwnedValue("1"), 1, "invalid", 1},
		{"secret shaped", usersOwnedValue(secretShaped), 1, "invalid", len(secretShaped)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			warns, output, ticks, err := startWithUsersOwned(t, tc.value)
			if err != nil {
				t.Fatalf("start = %v, want a start", err)
			}
			if len(warns) != tc.warns {
				t.Fatalf("%d WARN lines %q, want %d", len(warns), warns, tc.warns)
			}
			if tc.warns == 1 && (!strings.Contains(warns[0], `"value_class":"`+tc.class+`"`) || !strings.Contains(warns[0], `"value_len":`+strconv.Itoa(tc.size)+"}")) {
				t.Errorf("WARN %q, want value_class %q and value_len %d", warns[0], tc.class, tc.size)
			}
			for _, line := range warns {
				if strings.Contains(line, `"value":`) {
					t.Errorf("a WARN line carries a value key: %q", line)
				}
			}
			if tc.value != nil && strings.TrimSpace(*tc.value) == "False" && strings.Contains(output, "False") {
				t.Errorf("the padded value reached the log")
			}
			if tc.value != nil && *tc.value == secretShaped {
				for start := 0; start+8 <= len(secretShaped); start++ {
					if strings.Contains(output, secretShaped[start:start+8]) {
						t.Fatalf("a piece of the secret-shaped value reached the log")
					}
				}
			}
			want := map[string]int64{}
			if tc.warns == 1 {
				want[tc.class] = 1
			}
			if len(ticks) != len(want) || ticks[tc.class] != want[tc.class] {
				t.Errorf("counter %v, want %v", ticks, want)
			}
		})
	}
}

// The value of AUTH_USERS_OWNED changes no wiring: go-api starts with the same components for every value, because
// users are always owned.
func TestGoAPIStartsTheSameComponentsForEveryUsersOwnedValue(t *testing.T) {
	var first []string
	for _, value := range []*string{nil, usersOwnedValue(""), usersOwnedValue("false"), usersOwnedValue("true"), usersOwnedValue("garbage-synthetic")} {
		t.Setenv("ENVIRONMENT", "development")
		ownedUsersProxies(t)
		if value == nil {
			if err := os.Unsetenv("AUTH_USERS_OWNED"); err != nil {
				t.Fatal(err)
			}
		} else {
			t.Setenv("AUTH_USERS_OWNED", *value)
		}
		components, err := configure(context.Background(), reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second), quietLogger())
		if err != nil {
			t.Fatalf("%v: start = %v, want a start", value, err)
		}
		var names []string
		for _, component := range components {
			names = append(names, component.Name())
		}
		closeComponents(components)
		if first == nil {
			first = names
		}
		if strings.Join(names, ",") != strings.Join(first, ",") {
			t.Errorf("%v: components %v, want the same as the first value: %v", value, names, first)
		}
	}
}

func TestUsersOwnedNeedsTheSessionsLocalLoginAndCredentialsProxies(t *testing.T) {
	for _, value := range []string{"true", "false"} {
		for _, missing := range []string{"AUTH_PROXY_LOCAL_LOGIN", "AUTH_PROXY_CREDENTIALS"} {
			values := withUsersOwned(&value)
			delete(values, missing)
			err := parseUsersOwnedFor(t, values)
			if err == nil || !strings.Contains(err.Error(), missing) {
				t.Fatalf("AUTH_USERS_OWNED=%q without %s: err=%v, want a refusal naming it", value, missing, err)
			}
		}
	}
	// With sessions off the proxy config itself refuses any other aggregate,
	// so go-api refuses to start with no proxy at all.
	if err := parseUsersOwnedFor(t, nil); err == nil {
		t.Fatal("no proxy at all: no error, want a refusal")
	}
}

// ownedUsersProxies turns on the three proxies go-api needs to start (users are owned), with the workload inputs their
// session credential reads; the upstream is not dialed at start.
func ownedUsersProxies(t *testing.T) {
	t.Helper()
	for key, value := range workloadEnv(t, map[string]string{EnvAuthProxyURL: "http://auth-service:8095"}) {
		t.Setenv(key, value)
	}
	ownedUsersFlagsOn(t)
	// true keeps the once-per-process users WARN out of tests that count WARN lines.
	t.Setenv("AUTH_USERS_OWNED", "true")
}

// ownedUsersFlagsOn turns on the three proxy flags go-api needs to start; the caller sets the upstream and the
// workload inputs.
func ownedUsersFlagsOn(t *testing.T) {
	t.Helper()
	for key, value := range ownedUsersFlags(map[string]string{}) {
		t.Setenv(key, value)
	}
}

// ownedUsersFlags is env with the three owned-users proxy flags on.
func ownedUsersFlags(env map[string]string) map[string]string {
	for _, aggregate := range []AuthAggregate{AuthSessions, AuthLocalLogin, AuthCredentials} {
		env[AuthProxyFlagEnv(aggregate)] = "true"
	}
	return env
}

// ownedUsersOn is on with the three owned-users aggregates.
func ownedUsersOn(on map[string]bool) map[string]bool {
	out := map[string]bool{string(AuthSessions): true, string(AuthLocalLogin): true, string(AuthCredentials): true}
	for key, value := range on {
		out[key] = value
	}
	return out
}

// go-api always behaves as if users are owned: a start with any of the three proxies off is refused with one error that
// names all three and the ones that are off.
func TestStartWithAnOwnedUsersProxyOffIsRefused(t *testing.T) {
	const want = "users are owned by auth-service: AUTH_PROXY_SESSIONS, AUTH_PROXY_LOCAL_LOGIN and AUTH_PROXY_CREDENTIALS must be on, so the routes that write users are served by auth-service; off: "
	t.Setenv("ENVIRONMENT", "development")
	for name, tc := range map[string]struct {
		off  []AuthAggregate
		tail string
	}{
		"local login off": {[]AuthAggregate{AuthLocalLogin}, "AUTH_PROXY_LOCAL_LOGIN"},
		"credentials off": {[]AuthAggregate{AuthCredentials}, "AUTH_PROXY_CREDENTIALS"},
		"all three off":   {[]AuthAggregate{AuthSessions, AuthLocalLogin, AuthCredentials}, "AUTH_PROXY_SESSIONS, AUTH_PROXY_LOCAL_LOGIN, AUTH_PROXY_CREDENTIALS"},
	} {
		t.Run(name, func(t *testing.T) {
			ownedUsersProxies(t)
			for _, aggregate := range tc.off {
				t.Setenv(AuthProxyFlagEnv(aggregate), "")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			components, err := configure(ctx, reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second), quietLogger())
			closeComponents(components)
			var coded interface{ DependencyReason() string }
			full := want + tc.tail + ". Fix: set the three to true, with AUTH_PROXY_URL naming a running auth-service and the workload inputs (the chart does this at authService.phase 4)"
			if !errors.As(err, &coded) || coded.DependencyReason() != "api_users_owned_config_invalid" || !strings.HasSuffix(err.Error(), full) {
				t.Fatalf("start = %v, want reason api_users_owned_config_invalid and the text %q", err, full)
			}
		})
	}
	ownedUsersProxies(t)
	components, err := configure(context.Background(), reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second), quietLogger())
	closeComponents(components)
	if err != nil {
		t.Fatalf("all three on: start = %v, want a start", err)
	}
}
