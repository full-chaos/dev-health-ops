//go:build integration

package authschema

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// r1FormerReaderMove sets up the cell-1 move: api reads the session and the workload registry (both lists), then the
// run takes api out of both lists. extra gives api, before the move, what the cell is about. The move runs with no
// acknowledgement; it returns the run's error, its log and api's direct auth-schema grants before the move.
func r1FormerReaderMove(t *testing.T, ctx context.Context, env *authFixture, extra func(api string)) (api string, before []string, logs string, err error) {
	t.Helper()
	api, _ = newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	extra(api)
	before = directAuthGrants(t, ctx, env, api)
	var buffer bytes.Buffer
	move := formerReaderOptions(env, []string{query})
	move.Logger = slog.New(slog.NewTextHandler(&buffer, nil))
	_, err = Apply(ctx, env.migration, move)
	return api, before, buffer.String(), err
}

func requireNotRevokedNotRefused(t *testing.T, ctx context.Context, env *authFixture, api string, before []string, logs string, err error, line string) {
	t.Helper()
	var narrowed *NarrowingError
	if errors.As(err, &narrowed) {
		t.Fatalf("the run refused: %v", err)
	} else if err != nil {
		t.Fatalf("the run: %v", err)
	}
	if got := directAuthGrants(t, ctx, env, api); !slices.Equal(got, before) {
		t.Errorf("%s changed:\n got %v\nwant %v", api, got, before)
	}
	if !strings.Contains(logs, line) {
		t.Errorf("the run did not log %q:\n%s", line, logs)
	}
}

// F1a: EXECUTE on an auth routine is a privilege no reader grant gives, so a role holding it next to the reader grants
// is not a former workload reader: the run logs the non-reader warning, revokes nothing and does not refuse.
func TestFormerWorkloadReaderWithAnAuthRoutinePrivilegeIsNotRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	function := "auth." + PushLifecycleFunction + PushLifecycleFunctionSignature
	api, before, logs, err := r1FormerReaderMove(t, ctx, env, func(api string) {
		if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT EXECUTE ON FUNCTION %s TO %s", function, Quote(mustValidatedIdentifier(api)))); err != nil {
			t.Fatal(err)
		}
	})
	requireNotRevokedNotRefused(t, ctx, env, api, before, logs, err, nonReaderWarning(api))
	var execute bool
	if err := env.admin.QueryRow(ctx, `SELECT has_function_privilege($1, $2, 'EXECUTE')`, api, function).Scan(&execute); err != nil {
		t.Fatal(err)
	}
	if !execute {
		t.Errorf("%s lost EXECUTE on %s", api, function)
	}
}

// F1b: the same with USAGE on an auth domain.
func TestFormerWorkloadReaderWithAnAuthTypePrivilegeIsNotRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, before, logs, err := r1FormerReaderMove(t, ctx, env, func(api string) {
		if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT USAGE ON DOMAIN auth.credential_token_name TO %s", Quote(mustValidatedIdentifier(api)))); err != nil {
			t.Fatal(err)
		}
	})
	requireNotRevokedNotRefused(t, ctx, env, api, before, logs, err, nonReaderWarning(api))
}

// F2: with the owner pin unset, a role that inherits from the owner of an auth routine (and owns no relation) holds
// the owner's authority: the run logs the owner warning, revokes nothing and does not refuse.
func TestFormerWorkloadReaderInheritingARoutineOwnerIsNotRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	owner := newPlainRole(t, ctx, env, "auth_fwr_fnowner")
	api, before, logs, err := r1FormerReaderMove(t, ctx, env, func(api string) {
		for _, statement := range []string{
			"CREATE FUNCTION auth.zz_fwr_routine() RETURNS int LANGUAGE sql AS 'SELECT 1'",
			fmt.Sprintf("ALTER FUNCTION auth.zz_fwr_routine() OWNER TO %s", Quote(mustValidatedIdentifier(owner))),
			fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(owner)), Quote(mustValidatedIdentifier(api))),
		} {
			if _, err := env.admin.Exec(ctx, statement); err != nil {
				t.Fatalf("setup %q: %v", statement, err)
			}
		}
	})
	requireNotRevokedNotRefused(t, ctx, env, api, before, logs, err, "former reader "+api+" holds owner authority; not revoked")
}

// F3: a reader-shaped role whose catalog name is not a usable identifier (here with hyphens) is skipped: one Warn line
// names it (Go-quoted), the pass summary counts it in skipped_bad_name, nothing is revoked and the run neither refuses
// nor fails. The statements here are formatted by the server (%I), never from the raw name. A private server: the
// role it creates cannot be dropped through containers.DropRole (its name is outside the identifier rule).
func TestFormerWorkloadReaderWithAnUnusableRoleNameIsSkipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixtureIsolated(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	base, err := containers.RoleName("auth_fwr_bad", env.instance)
	if err != nil {
		t.Fatal(err)
	}
	bad := strings.Replace(base, "auth_fwr_bad", "auth-fwr-bad", 1)
	serverFormatted := func(format string) {
		t.Helper()
		var statement string
		if err := env.admin.QueryRow(ctx, `SELECT format($1::text, $2::text, $2::text)`, format, bad).Scan(&statement); err != nil {
			t.Fatal(err)
		}
		if _, err := env.admin.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	serverFormatted("CREATE ROLE %I NOLOGIN")
	serverFormatted("GRANT USAGE ON SCHEMA auth TO %I")
	serverFormatted("GRANT SELECT (principal_id) ON auth.workloads TO %I")
	before := directAuthGrants(t, ctx, env, bad)

	var logs bytes.Buffer
	options := formerReaderOptions(env, []string{api, query}, api)
	options.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	_, err = Apply(ctx, env.migration, options)
	var narrowed *NarrowingError
	if errors.As(err, &narrowed) {
		t.Fatalf("the run refused: %v", err)
	} else if err != nil {
		t.Fatalf("the run: %v", err)
	}
	if got := directAuthGrants(t, ctx, env, bad); !slices.Equal(got, before) {
		t.Errorf("%q changed:\n got %v\nwant %v", bad, got, before)
	}
	warning := `msg="former reader candidate skipped: the role name is not a usable identifier"`
	role := "role=" + strconv.Quote(strconv.Quote(bad))
	found := false
	for _, line := range strings.Split(logs.String(), "\n") {
		found = found || (strings.Contains(line, warning) && strings.Contains(line, role))
	}
	if !found {
		t.Errorf("no line with %s and %s:\n%s", warning, role, logs.String())
	}
	summary := ""
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `msg="former reader scan"`) {
			summary = line
		}
	}
	if !strings.Contains(summary, " skipped_bad_name=1") {
		t.Errorf("the former reader scan summary does not count the skipped role (skipped_bad_name=1): %q", summary)
	}
}

// r1WriterMove is the cell-1 move with the push lifecycle writer configured on both runs: before the move api reads the
// session and the registry and callers names the writer's callers; grant gives api, before the move, what the cell is
// about; the move takes api out of both reader lists and keeps the same callers. No acknowledgement.
func r1WriterMove(t *testing.T, ctx context.Context, env *authFixture, callers func(api, query, peer string) []string, grant func(api string)) (api string, before []string, logs string, err error) {
	t.Helper()
	api, _ = newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	writer := newPlainRole(t, ctx, env, "auth_fwr_writer")
	peer := newPlainRole(t, ctx, env, "auth_fwr_peer")
	if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(writer)), Quote(mustValidatedIdentifier(env.migrationRole)))); err != nil {
		t.Fatal(err)
	}
	withWriter := func(o Options) Options {
		o.PushLifecycleWriterRole = writer
		o.PushLifecycleCallerRoles = callers(api, query, peer)
		return o
	}
	if _, err := Apply(ctx, env.migration, withWriter(formerReaderOptions(env, []string{api, query}, api))); err != nil {
		t.Fatalf("Apply with both readers, the workload reader and the push writer: %v", err)
	}
	grant(api)
	before = directAuthGrants(t, ctx, env, api)
	var buffer bytes.Buffer
	move := withWriter(formerReaderOptions(env, []string{query}))
	move.Logger = slog.New(slog.NewTextHandler(&buffer, nil))
	_, err = Apply(ctx, env.migration, move)
	return api, before, buffer.String(), err
}

// A1: a role that is NOT a caller of the configured push writer holds EXECUTE on its append function next to the
// reader grants. The configuration does not explain that EXECUTE, so it is outside the reader shape: the grants pass
// logs the non-reader warning, revokes nothing and does not refuse. (The same run's writer pass takes the undeclared
// EXECUTE away, base behaviour; the cell asserts the grants pass outcome only.)
func TestFormerWorkloadReaderNonCallerWithTheAppendFunctionExecuteIsNotRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, before, logs, err := r1WriterMove(t, ctx, env,
		func(api, query, peer string) []string { return []string{query, peer} },
		func(api string) {
			function := "auth." + PushLifecycleFunction + PushLifecycleFunctionSignature
			if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT EXECUTE ON FUNCTION %s TO %s", function, Quote(mustValidatedIdentifier(api)))); err != nil {
				t.Fatal(err)
			}
		})
	requireNotRevokedNotRefused(t, ctx, env, api, before, logs, err, nonReaderWarning(api))
}

// A1: a CURRENT caller of the configured push writer holding EXECUTE on its append function WITH GRANT OPTION: the
// grant option is no reader grant and no caller grant, so the role is outside the reader shape: the non-reader warning,
// nothing revoked, no refusal.
func TestFormerWorkloadReaderCallerWithAGrantableAppendFunctionExecuteIsNotRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, before, logs, err := r1WriterMove(t, ctx, env,
		func(api, query, peer string) []string { return []string{api, peer} },
		func(api string) {
			function := "auth." + PushLifecycleFunction + PushLifecycleFunctionSignature
			if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT EXECUTE ON FUNCTION %s TO %s WITH GRANT OPTION", function, Quote(mustValidatedIdentifier(api)))); err != nil {
				t.Fatal(err)
			}
		})
	requireNotRevokedNotRefused(t, ctx, env, api, before, logs, err, nonReaderWarning(api))
}

