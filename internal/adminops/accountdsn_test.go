package adminops

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakepg"
)

// accountVerbs are the users and orgs verbs, each with the arguments that reach
// its first database statement.
var accountVerbs = []struct {
	name  string
	run   func(context.Context, cli.Env) int
	args  []string
	stdin string
}{
	{"users create", runUsersCreate, []string{"--email", "someone@service.dev-health.invalid", "--password-stdin"}, "long-enough-line\n"},
	{"users list", runUsersList, []string{"--limit", "5"}, ""},
	{"users update", runUsersUpdate, []string{"--email", "someone@service.dev-health.invalid", "--full-name", "Some One"}, ""},
	{"orgs create", runOrgsCreate, []string{"--name", "Some Org"}, ""},
	{"orgs list", runOrgsList, []string{"--limit", "5"}, ""},
	{"orgs delete", runOrgsDelete, []string{"--org-id", "00000000-0000-4000-8000-000000000001", "--dry-run"}, ""},
}

// Every users and orgs verb dials API_DATABASE_URI over POSTGRES_URI (the
// go-api pod has both; POSTGRES_URI there or in a worker pod cannot write
// users), and its failure keeps the server's text with the API login and
// password redacted.
func TestAccountVerbsDialAPIDatabaseOverPostgresURI(t *testing.T) {
	for _, verb := range accountVerbs {
		t.Run(verb.name, func(t *testing.T) {
			api := fakepg.StartEchoing(t)
			domain := fakepg.StartRefusing(t)
			const login, password = "apilogin_qx81", "apipassword_vw42"
			values := map[string]string{
				"API_DATABASE_URI": fmt.Sprintf("postgres://%s:%s@%s:%d/appdb?sslmode=disable", login, password, api.Host, api.Port),
				"POSTGRES_URI":     domain.URI,
			}
			lookup := func(key string) (string, bool) { value, ok := values[key]; return value, ok }
			var stdout, stderr bytes.Buffer
			code := verb.run(context.Background(), cli.Env{Args: verb.args, Lookup: lookup, Stdin: strings.NewReader(verb.stdin), Stdout: &stdout, Stderr: &stderr})
			output := stdout.String() + stderr.String()
			if verb.name == "orgs delete" {
				// With no ClickHouse the deletion refuses before it opens any
				// database; its DSN choice is accountOperator's, which every other
				// verb here measures.
				if api.Connections() != 0 || domain.Connections() != 0 || code != cli.ExitFailure || !strings.Contains(stdout.String(), "organization deletion refused") {
					t.Fatalf("exit %d, %d API and %d POSTGRES_URI connection(s), want exit 1, none and the refusal; output %q", code, api.Connections(), domain.Connections(), output)
				}
				return
			}
			api.RequireConnected(t)
			if domain.Connections() != 0 {
				t.Fatalf("dialed POSTGRES_URI although API_DATABASE_URI is set; output %q", output)
			}
			if code != cli.ExitFailure {
				t.Fatalf("exit %d, want %d; output %q", code, cli.ExitFailure, output)
			}
			if strings.Contains(output, login) || strings.Contains(output, password) {
				t.Fatalf("output carries the API_DATABASE_URI login or password: %q", output)
			}
			if !strings.Contains(output, "server echo") {
				t.Fatalf("the failure lost the server's error text: %q", output)
			}
		})
	}
}

// Without API_DATABASE_URI, MIGRATION_DATABASE_URI still wins over POSTGRES_URI.
func TestAccountVerbsDialMigrationDatabaseWithoutAPIDatabase(t *testing.T) {
	migration := fakepg.StartEchoing(t)
	domain := fakepg.StartRefusing(t)
	values := map[string]string{"MIGRATION_DATABASE_URI": migration.URI, "POSTGRES_URI": domain.URI}
	lookup := func(key string) (string, bool) { value, ok := values[key]; return value, ok }
	var stdout, stderr bytes.Buffer
	runUsersList(context.Background(), cli.Env{Args: []string{"--limit", "5"}, Lookup: lookup, Stdout: &stdout, Stderr: &stderr})
	migration.RequireConnected(t)
	if domain.Connections() != 0 {
		t.Fatalf("dialed POSTGRES_URI although MIGRATION_DATABASE_URI is set; output %q", stdout.String()+stderr.String())
	}
}

// With API_DATABASE_URI configured (the go-api pod), every users and orgs verb refuses a MIGRATION_* setting beside
// it by name and dials no database.
func TestAccountVerbsRefuseMigrationNamesBesideAPIDatabase(t *testing.T) {
	for _, verb := range accountVerbs {
		t.Run(verb.name, func(t *testing.T) {
			requireMigrationBesideAPIRefused(t, verb.name, func(env cli.Env) int {
				env.Args, env.Stdin = verb.args, strings.NewReader(verb.stdin)
				return verb.run(context.Background(), env)
			})
		})
	}
}

// requireMigrationBesideAPIRefused runs a verb with MIGRATION_DATABASE_URI, API_DATABASE_URI and POSTGRES_URI each
// on its own server and requires a failure exit that names the setting, with no connection to any of them.
func requireMigrationBesideAPIRefused(t *testing.T, name string, run func(cli.Env) int) {
	t.Helper()
	migration := fakepg.StartEchoing(t)
	api := fakepg.StartEchoing(t)
	domain := fakepg.StartRefusing(t)
	values := map[string]string{"MIGRATION_DATABASE_URI": migration.URI, "API_DATABASE_URI": api.URI, "POSTGRES_URI": domain.URI}
	lookup := func(key string) (string, bool) { value, ok := values[key]; return value, ok }
	var stdout, stderr bytes.Buffer
	code := run(cli.Env{Lookup: lookup, Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr})
	output := stdout.String() + stderr.String()
	if code == cli.ExitOK {
		t.Fatalf("%s: exit OK with MIGRATION_DATABASE_URI beside API_DATABASE_URI; output %q", name, output)
	}
	if connections := migration.Connections() + api.Connections() + domain.Connections(); connections != 0 {
		t.Fatalf("%s: %d connection(s), want none; output %q", name, connections, output)
	}
	if !strings.Contains(output, "set beside API_DATABASE_URI") || !strings.Contains(output, "MIGRATION_DATABASE_URI") {
		t.Fatalf("%s: the refusal does not name MIGRATION_DATABASE_URI beside API_DATABASE_URI: %q", name, output)
	}
}

// The API_DATABASE_URI source redacts every connection form as MIGRATION_DATABASE_URI does.
func TestRedactsResolvedCredentialsOverEveryConnectionFormOfAPIDatabaseURI(t *testing.T) {
	refusing := fakepg.StartRefusing(t)
	refusing.RunGrid(t, true, func(t *testing.T, dsn string) string {
		values := map[string]string{"API_DATABASE_URI": dsn}
		lookup := func(key string) (string, bool) { value, ok := values[key]; return value, ok }
		var stdout, stderr bytes.Buffer
		runUsersList(context.Background(), cli.Env{Args: []string{"--limit", "5"}, Lookup: lookup, Stdout: &stdout, Stderr: &stderr})
		return stdout.String() + stderr.String()
	})
}

// The users and orgs verbs name the go-api pod in their help.
func TestAccountVerbsHelpNamesTheGoAPIPod(t *testing.T) {
	for _, verb := range accountVerbs {
		var stdout, stderr bytes.Buffer
		verb.run(context.Background(), cli.Env{Args: []string{"-h"}, Lookup: func(string) (string, bool) { return "", false }, Stdout: &stdout, Stderr: &stderr})
		if !strings.Contains(stderr.String(), "API_DATABASE_URI") || !strings.Contains(stderr.String(), "go-api pod") {
			t.Errorf("%s help does not name API_DATABASE_URI and the go-api pod: %q", verb.name, stderr.String())
		}
	}
}
