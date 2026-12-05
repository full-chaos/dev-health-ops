package authruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

// usersOwnedWarns returns the value_class of each WARN line of the users switch in logs; a WARN with a raw value field fails.
func usersOwnedWarns(t *testing.T, logs string) []string {
	t.Helper()
	var values []string
	scanner := bufio.NewScanner(strings.NewReader(logs))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var record struct {
			Level string  `json:"level"`
			Msg   string  `json:"msg"`
			Name  string  `json:"name"`
			Class string  `json:"value_class"`
			Raw   *string `json:"value"`
		}
		if json.Unmarshal(scanner.Bytes(), &record) == nil && record.Level == "WARN" &&
			record.Msg == "AUTH_USERS_OWNED ignored: users are owned" && record.Name == authconfig.EnvUsersOwned {
			if record.Raw != nil {
				t.Errorf("WARN carries a value field: %s", scanner.Text())
			}
			values = append(values, record.Class)
		}
	}
	return values
}

// auth-service reads AUTH_USERS_OWNED once at start through authconfig.CheckUsersOwned: unset, empty or false (in the
// environment or as --users-owned) logs exactly one WARN naming the switch and the value class (never the value), true logs none, and every
// value serves the users routes (owned); a value that is not true or false is one WARN too and runs owned.
func TestAuthServiceWarnsOnceAndRunsOwnedForEveryUsersOwnedValueButTrue(t *testing.T) {
	for _, c := range []struct {
		name  string
		value *string
		args  []string
		warns int
	}{
		{name: "unset", warns: 1},
		{name: "empty", value: ptr(""), warns: 1},
		{name: "false", value: ptr("false"), warns: 1},
		{name: "padded False", value: ptr(" False "), warns: 1},
		{name: "flag false over env true", value: ptr("true"), args: []string{"--users-owned=false"}, warns: 1},
		{name: "flag true over unset env", args: []string{"--users-owned=true"}, warns: 0},
		{name: "true", value: ptr("true"), warns: 0},
		{name: "padded TRUE", value: ptr(" TRUE "), warns: 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := map[string]string{
				authconfig.EnvDatabaseURI:    "postgres://auth@127.0.0.1:1/devhealth",
				authconfig.EnvSigningKeyFile: "/nonexistent",
				authconfig.EnvSigningKeyID:   "users-owned-warn-test",
			}
			if c.value != nil {
				env[authconfig.EnvUsersOwned] = *c.value
			}
			var logs bytes.Buffer
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			Execute(ctx, c.args, lookupFrom(env), IO{Stdout: &logs, Stderr: &logs})
			if got := usersOwnedWarns(t, logs.String()); len(got) != c.warns {
				t.Fatalf("%d users-owned WARN lines %q, want %d; log:\n%s", len(got), got, c.warns, logs.String())
			}

			owned := usersAdminEnv(false)
			if c.value != nil {
				owned[authconfig.EnvUsersOwned] = *c.value
			}
			if line := usersRoutesLine(t, startLog(t, owned)); line["mounted"] != "4/4" || line["reason"] != nil {
				t.Fatalf("users routes %v, want mounted 4/4 and no reason (owned)", line)
			}
		})
	}
	for _, value := range []string{"yes", "1", "on", " TRUE x", "sk-test-0000000000000000synthetic"} {
		t.Run("garbage "+value, func(t *testing.T) {
			var logs, stderr bytes.Buffer
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			Execute(ctx, nil, lookupFrom(map[string]string{
				authconfig.EnvDatabaseURI:    "postgres://auth@127.0.0.1:1/devhealth",
				authconfig.EnvSigningKeyFile: "/nonexistent",
				authconfig.EnvSigningKeyID:   "users-owned-warn-test",
				authconfig.EnvUsersOwned:     value,
			}), IO{Stdout: &logs, Stderr: &stderr})
			if strings.Contains(stderr.String(), "must be true or false") {
				t.Fatalf("%q: stderr %q, want no refusal", value, stderr.String())
			}
			if got := usersOwnedWarns(t, logs.String()); len(got) != 1 || got[0] != "invalid" || strings.Contains(logs.String(), "sk-test") {
				t.Fatalf("%q: users-owned WARN values %q, want exactly one; log:\n%s", value, got, logs.String())
			}
			owned := usersAdminEnv(false)
			owned[authconfig.EnvUsersOwned] = value
			if line := usersRoutesLine(t, startLog(t, owned)); line["mounted"] != "4/4" || line["reason"] != nil {
				t.Fatalf("users routes %v, want mounted 4/4 and no reason (owned)", line)
			}
		})
	}
}

// readinessChecks is the sorted set of required readiness check names auth-service registers for env.
func readinessChecks(t *testing.T, env map[string]string) []string {
	t.Helper()
	cfg, err := authconfig.Load(authconfig.Spec{LookupEnv: lookupFrom(env)})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	components, err := configure(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("configure: %v", err)
	}
	defer func() {
		for _, component := range components {
			_ = component.Shutdown(context.Background())
		}
	}()
	for _, component := range components {
		if gate, ok := component.(health.Gate); ok {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var names []string
			for _, check := range gate.Registry.CheckRequired(ctx).Checks {
				names = append(names, check.Name)
			}
			sort.Strings(names)
			return names
		}
	}
	t.Fatal("configure returned no readiness gate")
	return nil
}

// The readiness check set of auth-service is the same for AUTH_USERS_OWNED unset, false and true, and holds no
// users_owned check: users are always owned, so nothing holds a pod not ready on the users copy.
func TestAuthServiceReadinessChecksAreTheSameForEveryUsersOwnedValue(t *testing.T) {
	var want []string
	for _, value := range []*string{nil, ptr("false"), ptr("true")} {
		env := usersAdminEnv(false)
		label := "unset"
		if value != nil {
			env[authconfig.EnvUsersOwned], label = *value, *value
		}
		got := readinessChecks(t, env)
		if len(got) == 0 {
			t.Fatalf("%s: no readiness check: the cell would pass vacuously", label)
		}
		for _, name := range got {
			if name == "users_owned" {
				t.Errorf("%s: readiness checks %v hold users_owned", label, got)
			}
		}
		if want == nil {
			want = got
		} else if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("%s: readiness checks %v, want %v (the unset set)", label, got, want)
		}
	}
}

func ptr(s string) *string { return &s }
