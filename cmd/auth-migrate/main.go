// Command auth-migrate applies the Auth Control Plane's schema migrations.
//
// It is a separate, one-shot binary and the ONLY thing that issues DDL against
// the auth schema. ACP-ADR-04 (Accepted 2026-09-02): "auth-migrate is a
// separate binary and the runtime never auto-migrates. The runtime role owns
// no DDL." auth-service therefore has no migration code path at all — it
// observes the schema's presence as a readiness question and repairs nothing.
//
// This file is a THIN ENTRYPOINT, the same constraint CHAOS-4881 put on
// cmd/auth-service: it parses arguments and environment, opens a pool, and
// hands off. The lineage, the SQL, the grant manifest and the version
// bookkeeping all live in internal/storage/postgres/authschema, so this binary
// can be re-hosted as a subcommand later without moving any of them.
//
// `auth-migrate keys` runs the signing-key rotation verbs (keys.go,
// internal/auth/keyrotation) as the same migration role: the runtime role
// reads key states and never writes them.
//
// # Roles
//
// Two distinct PostgreSQL roles are involved and the distinction is the whole
// security posture. The MIGRATION role connects here, owns every object it
// creates, and holds DDL. The RUNTIME role is only ever the subject of a GRANT
// and never executes anything in this process. Running this binary with a
// connection that authenticates AS the runtime role is refused, because it
// would make the runtime role the owner of the schema and therefore the holder
// of permanent DDL over it — the exact posture the ADR forbids, established by
// a run that otherwise looks successful.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	envsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/platform/removedenv"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

const serviceName = "auth-migrate"

// Environment variable names, declared once.
const (
	envMigrationURI = "AUTH_MIGRATION_DATABASE_URI"
	envSchema       = "AUTH_DATABASE_SCHEMA"
	envRuntimeRole  = "AUTH_RUNTIME_DATABASE_ROLE"
	// envSessionReaders names the roles (comma-separated) of the services that
	// end an access token when its session is revoked: go-api and query-api.
	envSessionReaders = "AUTH_SESSION_READER_ROLES"
	// envWorkloadReaders names the session reader roles (comma-separated) that also read the workload registry row of
	// the acr-api workload: go-api's role. Unset, no role holds the read and go-api's internal acr routes answer 503.
	envWorkloadReaders = "AUTH_WORKLOAD_READER_ROLES"
	// envProjectionReaders names the roles (comma-separated) that read the acr rows of the credential projection:
	// the worker login that runs the acr reconcile.
	envProjectionReaders = "AUTH_PROJECTION_READER_ROLES"
	// envPushWriter is the NOLOGIN role that owns the External Push lifecycle
	// append function, and envPushCallers the logins that may execute it
	// (go-api's and the worker domain login's). Both empty leaves the function unexecutable.
	envPushWriter  = "AUTH_PUSH_LIFECYCLE_WRITER_ROLE"
	envPushCallers = "AUTH_PUSH_LIFECYCLE_CALLER_ROLES"
	// envRepoIdentityWriter is the NOLOGIN role that owns the repository identity append function, and
	// envRepoIdentityCallers the one login that may execute it (the worker domain login). Both empty leaves the
	// function unexecutable.
	envRepoIdentityWriter  = "AUTH_REPO_IDENTITY_WRITER_ROLE"
	envRepoIdentityCallers = "AUTH_REPO_IDENTITY_CALLER_ROLES"
)

const (
	defaultSchema = "auth"
	// runBudget bounds the whole run: a one-shot job that hangs forever in a
	// deployment pipeline is worse than one that fails. A lock wait does not
	// reach it: each migration's transaction gives up a lock wait after
	// authschema.DefaultMigrationLockTimeout and the run fails after
	// authschema.DefaultMigrationLockAttempts attempts (CHAOS-12200), so auth
	// readers do not queue behind a waiting migration for the whole budget.
	runBudget = 5 * time.Minute
)

func main() {
	// Linked packages (internal/audit) log through slog.Default(); this makes
	// that the redacting handler, on stderr.
	logging.InstallDefault(logging.NewJSON(os.Stderr, slog.LevelInfo))
	os.Exit(execute(context.Background(), os.Args[1:], envsecrets.ProcessLookup, os.Stdout, os.Stderr))
}

func execute(
	parent context.Context,
	args []string,
	lookup secrets.LookupEnv,
	stdout io.Writer,
	stderr io.Writer,
) int {
	logger := logging.NewJSON(stderr, slog.LevelInfo)
	removedenv.ObserveOrgsOwned(parent, lookup, logger)

	if len(args) > 0 && args[0] == "keys" {
		return executeKeys(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "restore-fence" {
		return executeRestoreFence(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "sessions" {
		return executeSessions(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "workloads" {
		return executeWorkloads(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "workload-assertion-key-set" {
		return executeAssertionKeySet(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "workload-assertion-key-list" {
		return executeAssertionKeyList(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "platform-role-bootstrap" {
		return executePlatformRoleBootstrap(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == ownerMoveVerb {
		return executeOwnerMove(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == platformOwnerGrantVerb {
		return executePlatformOwnerGrant(parent, args[1:], lookup, stdout, stderr)
	}
	if len(args) > 0 && args[0] == platformOwnerRevokeVerb {
		return executePlatformOwnerRevoke(parent, args[1:], lookup, stdout, stderr)
	}
	grantsOnly := len(args) > 0 && args[0] == "grants"
	if grantsOnly {
		args = args[1:]
	}
	flags := flag.NewFlagSet(serviceName, flag.ContinueOnError)
	flags.SetOutput(stderr)
	check := flags.Bool("check", false,
		"report whether the auth schema is at the embedded lineage head, without issuing DDL")
	ackNarrowing := flags.String("ack-grant-narrowing", "",
		"digest printed by a refused run, acknowledging that exact deliberate narrowing of the runtime role's grants")
	deferNarrowing := flags.Bool("defer-narrowing", false,
		"with -ack-grant-narrowing, keep every acknowledged lost grant the users-owned switch gives (the 4->3 flip-back release); a later run without it narrows them")
	showVersion := flags.Bool("version", false, "print build metadata as JSON and exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "argument error: positional arguments are not accepted")
		return 2
	}
	if *check && grantsOnly {
		fmt.Fprintln(stderr, "argument error: -check does not apply to grants")
		return 2
	}
	if *showVersion {
		if err := version.Current(serviceName).WriteJSON(stdout); err != nil {
			fmt.Fprintln(stderr, "could not write version metadata")
			return 1
		}
		return 0
	}

	migrationURI, configured, err := secrets.ResolveDSNSetting(envMigrationURI, lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: could not resolve %s\n", envMigrationURI)
		return 1
	}
	if !configured {
		fmt.Fprintf(stderr, "configuration error: %s or %s_FILE is required\n",
			envMigrationURI, envMigrationURI)
		return 1
	}
	schema := valueOr(lookup, envSchema, defaultSchema)
	if err := authschema.ValidateIdentifier(schema); err != nil {
		fmt.Fprintf(stderr, "configuration error: %s is not a usable schema name\n", envSchema)
		return 1
	}

	ctx, cancel := context.WithTimeout(parent, runBudget)
	defer cancel()

	poolConfig := postgresstore.DefaultConfig(migrationURI.Reveal())
	// Two connections: one holds the advisory lock for the run, the second is
	// spare so a pool exhaustion cannot deadlock the run against itself.
	poolConfig.MaxConns = 2
	pool, err := newDatabaseWait(poolConfig, stderr).run(ctx)
	if err != nil {
		// The wait writes only attempt numbers and error categories, never a
		// driver error, so a DSN cannot reach a log line here.
		fmt.Fprintln(stderr, "migration error: PostgreSQL migration endpoint unavailable")
		return 1
	}
	defer pool.Close()

	if *check {
		current, head, checkErr := authschema.Check(ctx, pool, schema)
		if checkErr != nil {
			fmt.Fprintf(stderr,
				"migration check failed: auth schema is at version %d, embedded head is %d\n",
				current, head)
			return 1
		}
		fmt.Fprintf(stdout, "auth schema current at version %d\n", current)
		return 0
	}

	runtimeRole, present := lookup(envRuntimeRole)
	if !present || strings.TrimSpace(runtimeRole) == "" {
		fmt.Fprintf(stderr, "configuration error: %s is required\n", envRuntimeRole)
		return 1
	}
	if err := authschema.ValidateIdentifier(runtimeRole); err != nil {
		fmt.Fprintf(stderr, "configuration error: %s is not a usable role name\n", envRuntimeRole)
		return 1
	}

	readers, err := sessionReaderRoles(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	usersOwned, err := authconfig.UsersOwnedFromLookup(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	ssoProvidersOwned, err := authconfig.SSOProvidersOwnedFromLookup(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}
	orgWritesOwned, err := authconfig.OrgWritesOwnedFromLookup(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}
	platformRolesOwned, err := rule.OwnedFromLookup(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	projectionReaders, err := projectionReaderRoles(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}
	workloadReaders, err := roleList(lookup, envWorkloadReaders)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	pushWriter := valueOr(lookup, envPushWriter, "")
	pushCallers, err := roleList(lookup, envPushCallers)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}
	if pushWriter != "" {
		if err := authschema.ValidateIdentifier(pushWriter); err != nil {
			fmt.Fprintf(stderr, "configuration error: %s is not a usable role name\n", envPushWriter)
			return 1
		}
	}
	repoIdentityWriter := valueOr(lookup, envRepoIdentityWriter, "")
	repoIdentityCallers, err := roleList(lookup, envRepoIdentityCallers)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}
	if repoIdentityWriter != "" {
		if err := authschema.ValidateIdentifier(repoIdentityWriter); err != nil {
			fmt.Fprintf(stderr, "configuration error: %s is not a usable role name\n", envRepoIdentityWriter)
			return 1
		}
	}

	ownerRole, err := schemaOwnerRole(lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}

	if grantsOnly {
		result, err := authschema.Grants(ctx, pool, authschema.Options{
			Schema:                   schema,
			RuntimeRole:              runtimeRole,
			SessionReaderRoles:       readers,
			WorkloadReaderRoles:      workloadReaders,
			ProjectionReaderRoles:    projectionReaders,
			Logger:                   logger,
			PushLifecycleWriterRole:  pushWriter,
			PushLifecycleCallerRoles: pushCallers,
			RepoIdentityWriterRole:   repoIdentityWriter,
			RepoIdentityCallerRoles:  repoIdentityCallers,
			UsersOwned:               usersOwned,
			PlatformRolesOwned:       platformRolesOwned,
			SSOProvidersOwned:        ssoProvidersOwned,
			OrgWritesOwned:           orgWritesOwned,
			SchemaOwnerRole:          ownerRole,
			AcknowledgeNarrowing:     strings.TrimSpace(*ackNarrowing),
			DeferNarrowing:           *deferNarrowing,
		})
		if err != nil {
			fmt.Fprintf(stderr, "grants failed: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "auth grants applied at version %d, runtime grants applied to %q, session read grants applied to %d roles\n",
			result.CurrentVersion, runtimeRole, len(readers))
		return 0
	}
	result, err := authschema.Apply(ctx, pool, authschema.Options{
		Schema:                   schema,
		RuntimeRole:              runtimeRole,
		SessionReaderRoles:       readers,
		WorkloadReaderRoles:      workloadReaders,
		ProjectionReaderRoles:    projectionReaders,
		Logger:                   logger,
		PushLifecycleWriterRole:  pushWriter,
		PushLifecycleCallerRoles: pushCallers,
		RepoIdentityWriterRole:   repoIdentityWriter,
		RepoIdentityCallerRoles:  repoIdentityCallers,
		UsersOwned:               usersOwned,
		PlatformRolesOwned:       platformRolesOwned,
		SSOProvidersOwned:        ssoProvidersOwned,
		OrgWritesOwned:           orgWritesOwned,
		SchemaOwnerRole:          ownerRole,

		AcknowledgeNarrowing: strings.TrimSpace(*ackNarrowing),
		DeferNarrowing:       *deferNarrowing,
	})
	if err != nil {
		// authschema's errors are built from its own SQL and validated
		// identifiers, and its driver errors are reduced to SQLSTATE plus
		// message, so this is safe to print in full — and it is the only
		// thing an operator has to work from when a migration fails.
		fmt.Fprintf(stderr, "migration failed: %v\n", err)
		return 1
	}

	fmt.Fprintf(stdout,
		"auth schema current at version %d (%d applied), runtime grants applied to %q, session read grants applied to %d roles\n",
		result.CurrentVersion, len(result.AppliedVersions), runtimeRole, len(readers))
	return 0
}

// sessionReaderRoles reads AUTH_SESSION_READER_ROLES: role names separated by
// commas, blanks ignored. Unset or empty means none.
func sessionReaderRoles(lookup secrets.LookupEnv) ([]string, error) {
	return roleList(lookup, envSessionReaders)
}

// projectionReaderRoles reads AUTH_PROJECTION_READER_ROLES, parsed as the session readers are.
func projectionReaderRoles(lookup secrets.LookupEnv) ([]string, error) {
	return roleList(lookup, envProjectionReaders)
}

// roleList reads a comma-separated list of role names from the environment.
func roleList(lookup secrets.LookupEnv, name string) ([]string, error) {
	raw, _ := lookup(name)
	var roles []string
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if err := authschema.ValidateIdentifier(entry); err != nil {
			return nil, fmt.Errorf("%s holds an unusable role name", name)
		}
		roles = append(roles, entry)
	}
	return roles, nil
}

func valueOr(lookup secrets.LookupEnv, key, fallback string) string {
	if value, present := lookup(key); present && strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return fallback
}
