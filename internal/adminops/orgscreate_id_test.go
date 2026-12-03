package adminops

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cli"
)

const orgsCreateDeadDSN = "postgres://acct:Q9zWx@127.0.0.1:1/app"

func TestOrgsCreateIDFlagIsParsed(t *testing.T) {
	var stdout, stderr bytes.Buffer
	env := accountEnv(t, map[string]string{"API_DATABASE_URI": orgsCreateDeadDSN}, &stdout, &stderr)
	env.Args = []string{"--id", "0a000000-0000-4000-8000-00000000000a", "--name", "Acme"}
	code := runOrgsCreate(context.Background(), env)
	if code == cli.ExitUsage || strings.Contains(stderr.String(), "not defined") {
		t.Fatalf("exit %d stderr %q: --id is not a flag of orgs create", code, stderr.String())
	}
}

func TestOrgsCreateRefusesMalformedID(t *testing.T) {
	var stdout, stderr bytes.Buffer
	env := accountEnv(t, map[string]string{"API_DATABASE_URI": orgsCreateDeadDSN}, &stdout, &stderr)
	env.Args = []string{"--id", "not-a-uuid", "--name", "Acme"}
	code := runOrgsCreate(context.Background(), env)
	if code != cli.ExitFailure || !strings.Contains(stdout.String(), "Error: Invalid organization id") || strings.Contains(stdout.String()+stderr.String(), "not-a-uuid") {
		t.Fatalf("exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
}
