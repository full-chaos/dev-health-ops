package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// auth-migrate and the grants pass read AUTH_USERS_OWNED once, before any database, through authconfig.CheckUsersOwned:
// unset, empty or false logs exactly one WARN naming the switch and the value, true logs none, and a value that is not
// true or false is a configuration error. -check reads nothing.
func TestAuthMigrateWarnsOnceForEveryUsersOwnedValueButTrue(t *testing.T) {
	for _, verb := range [][]string{nil, {"grants"}} {
		for _, c := range []struct {
			name  string
			value *string
			warns int
		}{
			{name: "unset", warns: 1},
			{name: "empty", value: ptrTo(""), warns: 1},
			{name: "false", value: ptrTo("false"), warns: 1},
			{name: "true", value: ptrTo("true"), warns: 0},
		} {
			lookup := func(name string) (string, bool) {
				if name == authconfig.EnvUsersOwned && c.value != nil {
					return *c.value, true
				}
				return "", false
			}
			var stdout, stderr bytes.Buffer
			if code := execute(context.Background(), verb, lookup, &stdout, &stderr); code != 1 {
				t.Fatalf("%v %s: exit %d, want 1 (no migration URI); stderr:\n%s", verb, c.name, code, stderr.String())
			}
			if got := countUsersOwnedWarns(stderr.String()); got != c.warns {
				t.Fatalf("%v %s: %d users-owned WARN lines, want %d; stderr:\n%s", verb, c.name, got, c.warns, stderr.String())
			}
		}
		for _, garbage := range []string{"yes", "1", " TRUE x", "sk-test-0000000000000000synthetic"} {
			var stdout, stderr bytes.Buffer
			lookup := func(name string) (string, bool) { return garbage, name == authconfig.EnvUsersOwned }
			if code := execute(context.Background(), verb, lookup, &stdout, &stderr); code != 1 ||
				strings.Contains(stderr.String(), "must be true or false") {
				t.Fatalf("%v %q: exit %d stderr %q, want the run to go on to the missing-URI exit and no refusal", verb, garbage, code, stderr.String())
			}
			if got := countUsersOwnedWarns(stderr.String()); got != 1 {
				t.Fatalf("%v %q: %d users-owned WARN lines, want 1; stderr:\n%s", verb, garbage, got, stderr.String())
			}
			if strings.Contains(stderr.String(), `"value":`) || strings.Contains(stderr.String(), "sk-test") || !strings.Contains(stderr.String(), `"value_class":"invalid"`) {
				t.Fatalf("%v %q: stderr %q, want the value class and never the raw value", verb, garbage, stderr.String())
			}
		}
	}
	var stdout, stderr bytes.Buffer
	execute(context.Background(), []string{"-check"}, func(string) (string, bool) { return "", false }, &stdout, &stderr)
	if got := countUsersOwnedWarns(stderr.String()); got != 0 {
		t.Fatalf("-check: %d users-owned WARN lines, want 0", got)
	}
}

func countUsersOwnedWarns(logs string) int {
	n := 0
	scanner := bufio.NewScanner(strings.NewReader(logs))
	for scanner.Scan() {
		var record struct {
			Level string `json:"level"`
			Msg   string `json:"msg"`
			Name  string `json:"name"`
		}
		if json.Unmarshal(scanner.Bytes(), &record) == nil && record.Level == "WARN" &&
			record.Msg == "AUTH_USERS_OWNED ignored: users are owned" && record.Name == authconfig.EnvUsersOwned {
			n++
		}
	}
	return n
}

func ptrTo(s string) *string { return &s }
