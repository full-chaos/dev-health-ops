package apiservice

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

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

func TestUsersOwnedGarbageIsABootError(t *testing.T) {
	garbage := "maybe"
	err := parseUsersOwnedFor(t, withUsersOwned(&garbage))
	if err == nil || !strings.Contains(err.Error(), "AUTH_USERS_OWNED") {
		t.Fatalf("err = %v, want a boot error naming AUTH_USERS_OWNED", err)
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
