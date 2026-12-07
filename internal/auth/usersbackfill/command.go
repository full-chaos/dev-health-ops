package usersbackfill

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	pgstorage "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// The auth-service runtime role: it writes auth.* and reads the PublicReadColumns of public.users.
const (
	schemaEnv = authconfig.EnvDatabaseSchema
	dsnEnv    = authconfig.EnvDatabaseURI
)

// firstConnect bounds the wait for the first database connect.
var firstConnect = pgstorage.DefaultFirstConnect()

// connectFn is the database connect step; tests replace it to prove a gate refuses first.
var connectFn = connect

// Command is the `auth` group of dho.
func Command() cli.Command {
	return cli.Command{
		Name:    "auth",
		Kind:    cli.Group,
		Summary: "auth control plane operator verbs: users-backfill, users-create, users-reconcile, oauth-sso-count, orgs-backfill (removed, refuses), orgs-reconcile, repo-identities-sync, platform-role-grant, platform-role-revoke, platform-role-list",
		Children: append([]cli.Command{{
			Name:    "users-backfill",
			Kind:    cli.Verb,
			Summary: "the seed tool: create the auth users that public.users holds and the auth schema does not, never change an existing one (idempotent; counts only)",
			Run:     run,
		}, usersCreateCommand(), {
			Name:    "users-reconcile",
			Kind:    cli.Verb,
			Summary: "compare public.users with the auth schema in one read-only snapshot (counts only; exit 1 on any gated diff; -platform-roles-gate also gates no_active_platform_admin, run it before the platform roles flip)",
			Run:     runReconcile,
		}, {
			Name:    "oauth-sso-count",
			Kind:    cli.Verb,
			Summary: "count OAuth-SSO users by row-key state for the users-owned runbook (read-only; counts only; one line)",
			Run:     runOAuthSSOCount,
		}, {
			Name:    "orgs-backfill",
			Kind:    cli.Verb,
			Summary: "removed: refuses and names orgs-reconcile (users are owned, auth-service writes organizations and memberships to both schemas, nothing is copied)",
			Run:     runOrgs,
		}, {
			Name:    "orgs-reconcile",
			Kind:    cli.Verb,
			Summary: "compare public.organizations and public.memberships with the auth schema in one read-only snapshot (counts and org ids only; exit 1 on a gated diff; -exact gates every class)",
			Run:     runOrgsReconcile,
		}, {
			Name:    "repo-identities-sync",
			Kind:    cli.Verb,
			Summary: "copy the provider repository ids from ClickHouse repos into auth.repository_identities and give live repository grants their id (idempotent; counts and grant ids only; run after auth-migrate)",
			Run:     runRepoIdentities,
		}}, platformRoleVerbs()...),
	}
}

func run(ctx context.Context, env cli.Env) int {
	flags := flag.NewFlagSet("dho auth users-backfill", flag.ContinueOnError)
	flags.SetOutput(env.Stderr)
	dryRun := flags.Bool("dry-run", false, "read and report; write nothing")
	batch := flags.Int("batch", 500, "users read per page")
	flags.Bool("insert-only", true, "accepted: the seed tool is always insert-only")
	if code, ok := cli.ParseFlags(flags, env.Stderr, env.Args); !ok {
		return code
	}
	if flags.NArg() != 0 || *batch < 1 || *batch > 10000 {
		fmt.Fprintln(env.Stderr, "argument error: positional arguments are not accepted and -batch must be 1..10000")
		return cli.ExitUsage
	}
	checkUsersOwned(env)
	warnInvalidPlatformRolesSwitch(env)
	opts, err := usersBackfillOptions(env.Lookup, *dryRun, *batch)
	if err != nil {
		fmt.Fprintf(env.Stderr, "users-backfill: %v\n", err)
		return cli.ExitFailure
	}
	pool, schema, code := connectFn(ctx, env, "users-backfill")
	if code != cli.ExitOK {
		return code
	}
	defer pool.Close()
	store, err := identity.New(identity.Config{Pool: pool, Schema: schema, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		fmt.Fprintln(env.Stderr, "users-backfill: could not build the identity store")
		return cli.ExitFailure
	}
	rep, err := Run(ctx, PGSource{Pool: pool}, store, opts)
	for _, line := range rep.Lines() {
		fmt.Fprintln(env.Stdout, line)
	}
	if err != nil {
		fmt.Fprintln(env.Stderr, "users-backfill: stopped before the last page")
		return cli.ExitFailure
	}
	// The row keys of OAuth-SSO users follow the users: their principals and social keys exist now.
	sso, err := RunOAuthSSO(ctx, PGOAuthSSOSource{Pool: pool}, store, opts)
	for _, line := range sso.Lines() {
		fmt.Fprintln(env.Stdout, line)
	}
	if err != nil {
		fmt.Fprintln(env.Stderr, "users-backfill: stopped before the last oauth sso page")
		return cli.ExitFailure
	}
	if rep.SkippedTotal() > 0 || len(sso.Skipped) > 0 {
		return cli.ExitFailure
	}
	return cli.ExitOK
}

func runOAuthSSOCount(ctx context.Context, env cli.Env) int {
	flags := flag.NewFlagSet("dho auth oauth-sso-count", flag.ContinueOnError)
	flags.SetOutput(env.Stderr)
	if code, ok := cli.ParseFlags(flags, env.Stderr, env.Args); !ok {
		return code
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(env.Stderr, "argument error: positional arguments are not accepted")
		return cli.ExitUsage
	}
	pool, schema, code := connectFn(ctx, env, "oauth-sso-count")
	if code != cli.ExitOK {
		return code
	}
	defer pool.Close()
	count, err := identity.ReadOAuthSSOCount(ctx, pool, authschema.Quote(schema))
	if err != nil {
		fmt.Fprintln(env.Stderr, "oauth-sso-count: reading the counts failed")
		return cli.ExitFailure
	}
	fmt.Fprintln(env.Stdout, count.Line())
	return cli.ExitOK
}

// usersBackfillOptions builds the users-backfill options from its flags and
// the environment. The seed tool is insert-only: users are owned (CHAOS-13382).
// An AUTH_PLATFORM_ROLES_OWNED that is not a bool reads as on.
func usersBackfillOptions(lookup secrets.LookupEnv, dryRun bool, batch int) (Options, error) {
	owned, _ := platformrole.OwnedFromLookup(lookup)
	return Options{DryRun: dryRun, BatchSize: batch, PlatformRolesOwned: owned, InsertOnly: true}, nil
}

// checkUsersOwned reads AUTH_USERS_OWNED through authconfig.CheckUsersOwned: one WARN for any value but true, never a refusal.
func checkUsersOwned(env cli.Env) {
	_ = authconfig.CheckUsersOwned(env.Lookup, logging.NewJSON(env.Stderr, slog.LevelInfo))
}

// warnInvalidPlatformRolesSwitch writes the verb's one WARN on stderr when AUTH_PLATFORM_ROLES_OWNED is not a bool: it
// reads as on, never a refusal.
func warnInvalidPlatformRolesSwitch(env cli.Env) {
	authconfig.WarnInvalidPlatformRolesSwitch(env.Lookup, logging.NewJSON(env.Stderr, slog.LevelInfo), false)
}

// connect resolves the schema and opens the auth runtime pool. A non-zero
// code means the reason is already printed.
func connect(ctx context.Context, env cli.Env, verb string) (*pgxpool.Pool, authschema.ValidatedIdentifier, int) {
	schemaName := "auth"
	if v, ok := env.Lookup(schemaEnv); ok && v != "" {
		schemaName = v
	}
	schema, err := authschema.NewValidatedIdentifier(schemaName)
	if err != nil {
		fmt.Fprintf(env.Stderr, "%s: AUTH_DATABASE_SCHEMA is not a valid schema name\n", verb)
		return nil, schema, cli.ExitFailure
	}
	dsn, configured, err := secrets.ResolveDSNSetting(dsnEnv, env.Lookup)
	if err != nil || !configured {
		fmt.Fprintf(env.Stderr, "%s: AUTH_DATABASE_URI (or AUTH_DATABASE_URI_FILE) is required\n", verb)
		return nil, schema, cli.ExitFailure
	}
	boundary := pgstorage.Boundary(dsn.Reveal())
	pool, err := pgxpool.New(ctx, dsn.Reveal())
	if err != nil {
		fmt.Fprintf(env.Stderr, "%s: could not open the database pool: %v\n", verb, boundary.Redact(err))
		return nil, schema, cli.ExitFailure
	}
	// The first connect waits (bounded): a new Job pod can be refused while its
	// NetworkPolicy rules are programmed.
	if err := firstConnect.WithReport(pgstorage.TextReport(env.Stderr, verb, "PostgreSQL")).Do(ctx, pool.Ping); err != nil {
		pool.Close()
		fmt.Fprintf(env.Stderr, "%s: could not connect to the database: %v\n", verb, boundary.Redact(err))
		return nil, schema, cli.ExitFailure
	}
	return pool, schema, cli.ExitOK
}

func runReconcile(ctx context.Context, env cli.Env) int {
	flags := flag.NewFlagSet("dho auth users-reconcile", flag.ContinueOnError)
	flags.SetOutput(env.Stderr)
	batch := flags.Int("batch", 500, "rows read per page")
	platformGate := flags.Bool("platform-roles-gate", false, "gate no_active_platform_admin (exit 1 when no principal holds platform_admin)")
	if code, ok := cli.ParseFlags(flags, env.Stderr, env.Args); !ok {
		return code
	}
	if flags.NArg() != 0 || *batch < 1 || *batch > 10000 {
		fmt.Fprintln(env.Stderr, "argument error: positional arguments are not accepted and -batch must be 1..10000")
		return cli.ExitUsage
	}
	pool, schema, code := connectFn(ctx, env, "users-reconcile")
	if code != cli.ExitOK {
		return code
	}
	defer pool.Close()
	tx, err := OpenSnapshot(ctx, pool)
	if err != nil {
		fmt.Fprintln(env.Stderr, "users-reconcile: could not open one read-only snapshot of public.users and the auth schema; stopping")
		return cli.ExitFailure
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	target := TxTarget{Tx: tx, Schema: schema}
	rep, err := Reconcile(ctx, TxSource{Tx: tx}, target, *batch)
	if err == nil {
		err = ReconcileMemberships(ctx, target, &rep)
	}
	if err == nil {
		err = ReconcilePlatformAdmin(ctx, target, *platformGate, &rep)
	}
	for _, line := range rep.Lines() {
		fmt.Fprintln(env.Stdout, line)
	}
	switch {
	case err != nil:
		fmt.Fprintln(env.Stderr, "users-reconcile: stopped before the last page")
		return cli.ExitFailure
	case rep.GatedTotal() > 0:
		return cli.ExitFailure
	}
	return cli.ExitOK
}

// orgsBackfillRefusal is the whole answer of the removed orgs-backfill verb; the chart's Job verb list still names it.
const orgsBackfillRefusal = "orgs-backfill: refused: this verb is removed. Users are owned: the auth schema is the authority and auth-service writes organizations and memberships to both schemas, so there is nothing to copy. Check the two copies with `dho auth orgs-reconcile`."

func runOrgs(_ context.Context, env cli.Env) int {
	fmt.Fprintln(env.Stderr, orgsBackfillRefusal)
	return cli.ExitRefused
}

func runOrgsReconcile(ctx context.Context, env cli.Env) int {
	flags := flag.NewFlagSet("dho auth orgs-reconcile", flag.ContinueOnError)
	flags.SetOutput(env.Stderr)
	flags.Usage = func() {
		fmt.Fprintln(env.Stderr, "usage: dho auth orgs-reconcile [-exact]")
		fmt.Fprintln(env.Stderr, "  default mode: exit 1 on an organization diff (missing, extra, slug, name, active), an auth membership public does not have, or a membership auth holds inactive while public has the member.")
		fmt.Fprintln(env.Stderr, "                Role changes and removals go-api made in public are printed, not gated (go-api writes public until the flip).")
		fmt.Fprintln(env.Stderr, "  -exact:       the cutover gate: exit 1 on EVERY class, role differences, public-only memberships and duplicate sources included.")
	}
	exact := flags.Bool("exact", false, "gate every diff class (the cutover gate); the default gates organization diffs, auth-only memberships and inactive-in-public")
	if code, ok := cli.ParseFlags(flags, env.Stderr, env.Args); !ok {
		return code
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(env.Stderr, "argument error: positional arguments are not accepted")
		return cli.ExitUsage
	}
	target, closeFn, code := orgsReconcileTargetFn(ctx, env, "orgs-reconcile")
	if code != cli.ExitOK {
		return code
	}
	defer closeFn()
	rep, err := ReconcileOrgs(ctx, target, *exact)
	if err != nil {
		fmt.Fprintln(env.Stderr, "orgs-reconcile: stopped: reading the organization aggregates failed")
		return cli.ExitFailure
	}
	for _, line := range rep.Lines() {
		fmt.Fprintln(env.Stdout, line)
	}
	if rep.GatedTotal() > 0 {
		return cli.ExitFailure
	}
	return cli.ExitOK
}
