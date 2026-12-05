package authruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// usersOwnedWarns counts the WARN lines of the users switch in logs, by value.
func usersOwnedWarns(t *testing.T, logs string) []string {
	t.Helper()
	var values []string
	scanner := bufio.NewScanner(strings.NewReader(logs))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var record struct {
			Level string `json:"level"`
			Msg   string `json:"msg"`
			Name  string `json:"name"`
			Value string `json:"value"`
		}
		if json.Unmarshal(scanner.Bytes(), &record) == nil && record.Level == "WARN" &&
			record.Msg == "AUTH_USERS_OWNED ignored: users are owned" && record.Name == authconfig.EnvUsersOwned {
			values = append(values, record.Value)
		}
	}
	return values
}

// auth-service reads AUTH_USERS_OWNED once at start through authconfig.CheckUsersOwned: unset, empty or false (in the
// environment or as --users-owned) logs exactly one WARN naming the switch and the value, true logs none, and every
// value serves the users routes (owned); a value that is not true or false refuses to start.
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
	for _, value := range []string{"yes", "1", "on"} {
		var stderr bytes.Buffer
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if code := Execute(ctx, nil, lookupFrom(map[string]string{
			authconfig.EnvDatabaseURI:    "postgres://auth@127.0.0.1:1/devhealth",
			authconfig.EnvSigningKeyFile: "/nonexistent",
			authconfig.EnvSigningKeyID:   "users-owned-warn-test",
			authconfig.EnvUsersOwned:     value,
		}), IO{Stderr: &stderr}); code != 1 || !strings.Contains(stderr.String(), "AUTH_USERS_OWNED must be true or false") {
			t.Fatalf("%q: exit %d stderr %q, want 1 and the must-be-true-or-false error", value, code, stderr.String())
		}
	}
}

func ptr(s string) *string { return &s }
