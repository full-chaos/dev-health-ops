//go:build integration

package adminops

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/pgmigrate"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// database is the migrated scratch Postgres the admin verb integration tests run against.
type database struct {
	uri  string
	conn *pgx.Conn
	seq  int
}

func startDatabase(t *testing.T) *database {
	t.Helper()
	ctx := context.Background()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	admin, err := pgx.Connect(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	name := "dho_admin_" + hex.EncodeToString(suffix)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	parsed.Path = "/" + name
	uri := parsed.String()
	conn, err := pgx.Connect(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	baseline, err := pgmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := pgmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgmigrate.Upgrade(ctx, conn, baseline, chain); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	return &database{uri: uri, conn: conn}
}

func (db *database) reset(t *testing.T) {
	t.Helper()
	if _, err := db.conn.Exec(context.Background(), "TRUNCATE users, organizations, memberships, refresh_tokens CASCADE"); err != nil {
		t.Fatal(err)
	}
}

func goVerb(t *testing.T, db *database, args []string) (int, string) {
	return goVerbEnv(t, db, nil, args)
}

func goVerbEnv(t *testing.T, db *database, extra map[string]string, args []string) (int, string) {
	t.Helper()
	return goVerbRun(t, db, extra, args, "")
}

func goVerbRun(t *testing.T, db *database, extra map[string]string, args []string, stdin string) (int, string) {
	t.Helper()
	runs := map[string]func(context.Context, cli.Env) int{
		"users create": runUsersCreate, "users list": runUsersList, "users update": runUsersUpdate,
		"orgs create": runOrgsCreate, "orgs list": runOrgsList, "orgs delete": runOrgsDelete,
		"llm-settings get": runLLMGet, "llm-settings set": runLLMSet, "llm-settings delete": runLLMDelete,
		"licenses keygen": runLicensesKeygen, "licenses create": runLicensesCreate,
		"bundles create": runBundlesCreate, "bundles list": runBundlesList, "bundles assign-plan": runBundlesAssignPlan, "bundles assign-org": runBundlesAssignOrg,
		"billing seed": runBillingSeed, "billing list": runBillingList,
		"billing pull-stripe": runBillingPullStripe, "billing sync-stripe": runBillingSyncStripe,
	}
	run, ok := runs[args[0]+" "+args[1]]
	if !ok {
		t.Fatalf("no verb %v", args)
	}
	env := map[string]string{"MIGRATION_DATABASE_URI": db.uri}
	var served *fakeCalls
	if needsProvisioning(args) {
		env["AUTH_PROXY_URL"], served = startFakeAuthService(t, db.uri)
		for key, value := range fakeWorkloadEnv(t) {
			env[key] = value
		}
		args = append(append([]string(nil), args...), "--actor", fakeActor)
	}
	for key, value := range extra {
		env[key] = value
	}
	lookup := func(key string) (string, bool) { value, ok := env[key]; return value, ok }
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), cli.Env{Args: args[2:], Stdin: strings.NewReader(stdin), Lookup: lookup, Stdout: &stdout, Stderr: &stderr})
	if strings.Contains(stdout.String()+stderr.String(), "postgres://") {
		t.Fatal("the output carries the DSN")
	}
	if served != nil && code == 0 && args[0] == "orgs" {
		if paths := served.served(); len(paths) != 1 || paths[0] != "/internal/v1/organizations/deprovision" {
			t.Fatalf("%v: auth-service calls %v, want the one deprovision", args, paths)
		}
	}
	if served != nil && args[0] == "users" {
		for _, path := range served.served() {
			if !strings.HasPrefix(path, "/internal/v1/memberships/") {
				t.Fatalf("%v: membership verb called %s", args, path)
			}
		}
	}
	return code, stdout.String()
}

// adminPythonBuild is the build whose Python `dev-hops admin` verbs answered the frozen sessions: a build
// that still carried the Python CLI.
const adminPythonBuild = "a4847c5e93607451a0c987b314d37e02fc43ce85"

// adminGolden opens the golden of one admin session.
func adminGolden(t *testing.T, name, pin string) *venueoracle.Golden {
	t.Helper()
	return venueoracle.OpenGolden(t, venueoracle.GoldenSpec{
		Path:        "testdata/golden/" + name + ".json",
		PythonBuild: adminPythonBuild,
		SHA256:      pin,
	})
}

// adminProduce returns the frozen answers of one admin session as JSON.
func adminProduce(t *testing.T, golden *venueoracle.Golden, label string, input []byte) []byte {
	t.Helper()
	request := venueoracle.ProgramRequest(label, input)
	answers := golden.Produce(t, []venueoracle.Request{request})
	golden.Consumed(t, answers...)
	return []byte(answers[0].Body)
}

func executeAdmin(t *testing.T, db *database, args ...string) (int, string, string) {
	t.Helper()
	env := map[string]string{"MIGRATION_DATABASE_URI": db.uri}
	lookup := func(key string) (string, bool) { value, ok := env[key]; return value, ok }
	var stdout, stderr bytes.Buffer
	code := cli.Execute(context.Background(), "dho", []cli.Command{Command()}, cli.Env{
		Args: append([]string{"admin"}, args...), Lookup: lookup, Stdout: &stdout, Stderr: &stderr,
	})
	if strings.Contains(stdout.String()+stderr.String(), "postgres://") {
		t.Fatal("the output carries the DSN")
	}
	return code, stdout.String(), stderr.String()
}

func (db *database) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.conn.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// users create refuses while auth-service owns users, and the refusal never prints the password (argv and stdin forms).
func TestUsersCreateRefusalNeverPrintsThePassword(t *testing.T) {
	const eleven = "Aa1-xyzabcd"
	for name, args := range map[string][]string{
		"create":       {"--email", "eleven@example.com", "--password", eleven},
		"create stdin": {"--email", "eleven@example.com", "--password-stdin"},
	} {
		var stdout, stderr bytes.Buffer
		lookup := func(string) (string, bool) { return "", false }
		code := runUsersCreate(context.Background(), cli.Env{Args: args, Stdin: strings.NewReader(eleven + "\n"), Lookup: lookup, Stdout: &stdout, Stderr: &stderr})
		if code != cli.ExitRefused || !strings.Contains(stderr.String(), "refused:") {
			t.Fatalf("%s: exit %d stderr %q: the refusal did not happen", name, code, stderr.String())
		}
		if strings.Contains(stdout.String()+stderr.String(), eleven) {
			t.Errorf("%s: output carries the password", name)
		}
	}
}
