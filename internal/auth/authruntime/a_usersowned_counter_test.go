package authruntime

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/apimetrics"
	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// The file name sorts first on purpose: apimetrics.Install runs once per process, and the lost tick this cell guards
// happens only in the first Execute of a process, so no earlier cell may have installed the provider.
//
// auth-service ticks auth_users_owned_ignored_total{value_class} into the provider it installs at start: the tick is
// read back from that provider's own source, so a usersownedswitch.Observe that runs before apimetrics.Install fails here.
func TestAuthServiceExportsTheUsersOwnedIgnoredTickForAGarbageValue(t *testing.T) {
	var logs, stderr bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	Execute(ctx, nil, lookupFrom(map[string]string{
		authconfig.EnvDatabaseURI:    "postgres://auth@127.0.0.1:1/devhealth",
		authconfig.EnvSigningKeyFile: "/nonexistent",
		authconfig.EnvSigningKeyID:   "users-owned-counter-test",
		authconfig.EnvUsersOwned:     "garbage-synthetic",
	}), IO{Stdout: &logs, Stderr: &stderr})
	source, err := apimetrics.Install()
	if err != nil || source == nil {
		t.Fatalf("installed source %v, error %v, want the provider Execute installed", source, err)
	}
	var exposition bytes.Buffer
	if err := source.WritePrometheus(&exposition); err != nil {
		t.Fatalf("write exposition: %v", err)
	}
	var lines []string
	for _, line := range strings.Split(exposition.String(), "\n") {
		if strings.HasPrefix(line, "auth_users_owned_ignored_total{") {
			lines = append(lines, line)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], `value_class="invalid"`) || !strings.HasSuffix(lines[0], " 1") {
		t.Fatalf("counter lines %q, want exactly one with value_class invalid and value 1; log:\n%s", lines, logs.String())
	}
}
