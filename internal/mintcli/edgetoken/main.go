// Command mint-edge-token is the tools image's `-edge-bearer-exec` helper
// for go-api-prove: it mints a fresh edge ACCESS TOKEN for the dedicated
// proof service principal, locally, with the Ed25519 key file named by
// EDGE_TOKEN_SIGNING_KEY_FILE (an access-token.v1 token for a live session).
// internal/edgetokenmint has the design.
//
// It reads the principal row and its org membership from POSTGRES_URI
// before signing, so the token carries the row's current token_version and
// a principal the edge would refuse is refused here, by name.
//
// Its stdout is exactly what go-api-prove's -edge-bearer-exec contract
// expects: the token and nothing else. No error or diagnostic this program
// writes ever carries the key, the database URI, or the token.
package edgetoken

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	envsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/edgetokenmint"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// postgresURIEnvVar is read by name only: a DSN carries a password, so it
// is never a flag value.
const postgresURIEnvVar = "POSTGRES_URI"

// The -principal values: the read-level proof principal (the default, so
// every existing caller is unchanged) and the org-admin proof principal.
const (
	principalProof      = "proof"
	principalAdminProof = "admin-proof"
)

// lookupTimeout bounds the database read. It stays below go-api-prove's
// own per-invocation helper timeout, so a slow database fails here with
// this program's message rather than as a killed helper.
const lookupTimeout = 15 * time.Second

// Command is the `mint edge-token` verb of the dho binary. It prints the
// raw credential and nothing else on stdout on success -- the exemption
// documented at spec S1 §3.4.
func Command() cli.Command {
	return cli.Command{
		Name:    "edge-token",
		Kind:    cli.Verb,
		Summary: "mint a fresh edge access token for the proof service principal and print it on stdout",
		Run: func(ctx context.Context, env cli.Env) int {
			err := run(ctx, env.Args, env.Stdout, env.Stderr, openPostgres)
			if err != nil && !errors.Is(err, flag.ErrHelp) {
				fmt.Fprintln(env.Stderr, "mint-edge-token:", err)
			}
			return cli.ExitForVerbError(err)
		},
	}
}

// openFunc opens the database the principal is read from. A test swaps in
// a fake; production uses openPostgres.
type openFunc func(ctx context.Context) (edgetokenmint.RowQuerier, func(), error)

func openPostgres(ctx context.Context) (edgetokenmint.RowQuerier, func(), error) {
	uri := envsecrets.GetenvNamed(postgresURIEnvVar)
	if strings.TrimSpace(uri) == "" {
		return nil, nil, fmt.Errorf("%s is not set", postgresURIEnvVar)
	}
	// storage/postgres replaces every driver error with a fixed category,
	// so a malformed or unreachable URI never reaches this message.
	pool, err := postgres.Open(ctx, postgres.DefaultConfig(uri))
	if err != nil {
		return nil, nil, fmt.Errorf("connect to the database named by %s: %w", postgresURIEnvVar, err)
	}
	return pool, pool.Close, nil
}

// Mint runs the same flag parsing and minting `run` does, but returns the
// credential directly instead of writing it to an io.Writer. It is the
// in-process minting entry point internal/goapiproof.MintViaAllowlistedHelper
// calls (spec S1): a prover now mints its own edge token in process instead
// of exec'ing this package's fixed-path standalone binary. It opens its own
// Postgres connection exactly as the standalone binary did -- the prover's
// own connection is not shared, since the two lookups' lifetimes differ.
//
// A malformed -*-bearer-exec argument still has to fail loudly to its
// CALLER (the returned error), but its flag-parse diagnostic text must
// never reach the process's own stderr -- see the package doc comment's
// "No error or diagnostic this program writes ever carries the key, the
// database URI, or the token" for why
// this discards the flag set's own usage/error output rather than
// defaulting to os.Stderr, now that minting runs in process.
func Mint(ctx context.Context, args []string) (string, error) {
	var out bytes.Buffer
	if err := run(ctx, args, &out, io.Discard, openPostgres); err != nil {
		return "", err
	}
	return strings.TrimSpace(out.String()), nil
}

type platformRolesOwnedKey struct{}

// ResolvePlatformRolesOwned reads AUTH_PLATFORM_ROLES_OWNED through the one parse. A value that is not a bool reads as
// on, with one WARN on logger. A caller that mints more than once in one run (dho goapi prove) calls it once and passes
// the value to each mint with WithPlatformRolesOwned.
func ResolvePlatformRolesOwned(lookup envsecrets.LookupEnv, logger *slog.Logger) bool {
	on, valid := rule.OwnedFromLookup(lookup)
	if !valid {
		ownedswitch.Warn(lookup, logger, false, rule.OwnedEnv, on)
	}
	return on
}

// WithPlatformRolesOwned carries a value of AUTH_PLATFORM_ROLES_OWNED that the caller resolved for its run: a mint then
// uses it, and neither reads the switch nor writes its WARN again.
func WithPlatformRolesOwned(ctx context.Context, on bool) context.Context {
	return context.WithValue(ctx, platformRolesOwnedKey{}, on)
}

// PlatformRolesOwnedFrom is the value WithPlatformRolesOwned put in ctx; set is false when there is none.
func PlatformRolesOwnedFrom(ctx context.Context) (on, set bool) {
	on, set = ctx.Value(platformRolesOwnedKey{}).(bool)
	return on, set
}

func run(ctx context.Context, args []string, stdout, flagErrOutput io.Writer, open openFunc) error {
	fs := flag.NewFlagSet("mint-edge-token", flag.ContinueOnError)
	fs.SetOutput(flagErrOutput)
	org := fs.String("org", "", "org id (UUID) to mint the token for; the principal must hold its membership in it (read-level for proof, admin for admin-proof)")
	principal := fs.String("principal", principalProof, "which dedicated service principal to mint for: proof (read-level, the default) or admin-proof (the org-admin principal, admin role only)")
	ttl := fs.Duration("ttl", edgetokenmint.DefaultTTL, fmt.Sprintf("token lifetime, at most %s; dho goapi prove re-runs this helper as the token ages", edgetokenmint.MaxTTL))
	if err := cli.ParseFlagsError(fs, flagErrOutput, args); err != nil {
		return err
	}
	if *principal != principalProof && *principal != principalAdminProof {
		return fmt.Errorf("-principal must be %s or %s", principalProof, principalAdminProof)
	}
	if strings.TrimSpace(*org) == "" {
		return errors.New("-org is required")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return errors.New("-org must be a UUID")
	}
	if *ttl <= 0 || *ttl > edgetokenmint.MaxTTL {
		return fmt.Errorf("-ttl must be greater than 0 and at most %s", edgetokenmint.MaxTTL)
	}

	// The key file is checked before the database is opened, so a pod
	// missing its key fails without a connection attempt. There is no
	// HS256 mode: without a key file the verb refuses.
	signer, err := edgetokenmint.EdDSASignerFromEnv(envsecrets.ProcessLookup)
	if err != nil {
		return fmt.Errorf("%s: %w", edgetokenmint.SigningKeyFileEnvVar, err)
	}

	// The platform roles switch is read before the database is opened: from ctx when the caller resolved it once for
	// its whole run (WithPlatformRolesOwned), else here, where a value that is not a bool reads as on with one WARN on
	// the default logger.
	platformRolesOwned, resolved := PlatformRolesOwnedFrom(ctx)
	if !resolved {
		platformRolesOwned = ResolvePlatformRolesOwned(envsecrets.ProcessLookup, slog.Default())
	}
	authSchema, _ := envsecrets.ProcessLookup("AUTH_DATABASE_SCHEMA")

	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	db, closeDB, err := open(ctx)
	if err != nil {
		return err
	}
	defer closeDB()

	opts := edgetokenmint.Options{TTL: *ttl, PlatformRolesOwned: platformRolesOwned, AuthSchema: strings.TrimSpace(authSchema)}
	var token string
	if *principal == principalAdminProof {
		token, err = edgetokenmint.MintForAdminProveEdDSA(ctx, db, signer, *org, opts)
	} else {
		token, err = edgetokenmint.MintForProveEdDSA(ctx, db, signer, *org, opts)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, token)
	return err
}
