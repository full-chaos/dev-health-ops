//go:build integration

package authschema

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

// A login that leaves AUTH_SESSION_READER_ROLES and AUTH_WORKLOAD_READER_ROLES in one pass holds no reader list, so
// no reader rewrite touches it. The grants pass reads it from the workloads ACL (a direct grant only), revokes every
// grant it holds in the auth schema and names each lost grant in the one narrowing digest (CHAOS-14982).

const formerReaderRegistry = `SELECT w.principal_id, w.name, w.organization_id, w.audiences, w.disabled_at, p.id, p.disabled_at
		FROM auth.workloads w JOIN auth.principals p ON p.id = w.principal_id`

const formerReaderSessions = `SELECT id, principal_id, revoked_at, legacy_token_version, created_at, web_session_id FROM auth.sessions`

func formerReaderOptions(env *authFixture, session []string, workload ...string) Options {
	return Options{Schema: env.schema, RuntimeRole: env.runtimeRole, SessionReaderRoles: session, WorkloadReaderRoles: workload,
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
}

// directAuthGrants is every grant role holds directly in the auth schema, one line per grant, sorted.
func directAuthGrants(t *testing.T, ctx context.Context, env *authFixture, role string) []string {
	t.Helper()
	grants, err := snapshotDirectGrants(ctx, env.admin, env.schema, role)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(grants))
	for _, g := range grants {
		out = append(out, grantLine(g))
	}
	slices.Sort(out)
	return out
}

func grantLine(g GrantRecord) string {
	return fmt.Sprintf("%s %s.%s %s grantable=%v", g.Kind, g.Object, g.Column, g.Privilege, g.Grantable)
}

// readerGrantLines is what a reader holds after the reader rewrite: USAGE on the schema and a column SELECT per read.
func readerGrantLines(schema string, reads []ColumnGrant) []string {
	out := []string{grantLine(GrantRecord{Kind: "schema", Object: schema, Privilege: "USAGE"})}
	for _, read := range reads {
		for _, column := range read.Columns {
			out = append(out, grantLine(GrantRecord{Kind: "column", Object: read.Table, Column: column, Privilege: "SELECT"}))
		}
	}
	slices.Sort(out)
	return out
}

// lostOf is the refusal's lost grants held by role, one line per grant, sorted.
func lostOf(narrowed *NarrowingError, role string) []string {
	var out []string
	for _, g := range narrowed.Lost {
		if g.Role == role {
			out = append(out, grantLine(GrantRecord{Kind: g.Kind, Object: g.Object, Column: g.Column, Privilege: g.Privilege, Grantable: g.Grantable}))
		}
	}
	slices.Sort(out)
	return out
}

// applyAcknowledged runs options; a narrowing refusal is acknowledged with the digest it prints and run once more.
func applyAcknowledged(t *testing.T, ctx context.Context, env *authFixture, options Options) {
	t.Helper()
	_, err := Apply(ctx, env.migration, options)
	var narrowed *NarrowingError
	if errors.As(err, &narrowed) {
		options.AcknowledgeNarrowing = narrowed.Digest
		_, err = Apply(ctx, env.migration, options)
	}
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
}

func wantPermissionDenied(t *testing.T, ctx context.Context, err error, what string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("%s: err = %v, want permission denied", what, err)
	}
}

// Cell 1 (red repro): go-api's login leaves both lists in one pass; with the acknowledgement it holds no direct grant
// in the auth schema and reads neither the registry nor the session.
func TestFormerWorkloadReaderLosesEveryAuthGrantInTheAcknowledgedPass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, apiPool := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	if err := readerStatement(ctx, apiPool, formerReaderRegistry); err != nil {
		t.Fatalf("setup: the go-api role cannot read the registry: %v", err)
	}
	queryBefore := directAuthGrants(t, ctx, env, query)

	applyAcknowledged(t, ctx, env, formerReaderOptions(env, []string{query}))

	if got := directAuthGrants(t, ctx, env, api); len(got) != 0 {
		t.Errorf("the former workload reader %s still holds direct auth-schema grants after the pass:\n%s", api, strings.Join(got, "\n"))
	}
	wantPermissionDenied(t, ctx, readerStatement(ctx, apiPool, formerReaderRegistry), "the former workload reader reads the registry")
	wantPermissionDenied(t, ctx, readerStatement(ctx, apiPool, formerReaderSessions), "the former workload reader reads the session")
	if got := directAuthGrants(t, ctx, env, query); !slices.Equal(got, queryBefore) {
		t.Errorf("the listed reader %s changed:\n got %v\nwant %v", query, got, queryBefore)
	}
}

// Cell 2: without the acknowledgement the pass refuses, names the former reader with its registry, session-read and
// USAGE losses (exactly what it held), and changes nothing.
func TestFormerWorkloadReaderRefusalNamesEveryLostGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, apiPool := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	apiBefore := directAuthGrants(t, ctx, env, api)
	want := readerGrantLines(env.schema, SessionReaderReadsWith(false, true))
	if !slices.Equal(apiBefore, want) {
		t.Fatalf("setup: the go-api role holds\n%v\nwant %v", apiBefore, want)
	}

	_, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{query}))
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("one pass out of both lists without the acknowledgement: err = %v, want a narrowing refusal naming %s", err, api)
	}
	if got := lostOf(narrowed, api); !slices.Equal(got, want) {
		t.Errorf("the refusal's lost grants of %s:\n got %v\nwant %v", api, got, want)
	}
	for _, line := range []string{"column workloads.principal_id SELECT", "column sessions.id SELECT", "column users.password_updated_at SELECT", "schema auth. USAGE"} {
		if !slices.ContainsFunc(lostOf(narrowed, api), func(s string) bool { return strings.HasPrefix(s, line) }) {
			t.Errorf("the refusal does not name %s for %s", line, api)
		}
	}
	if got := lostOf(narrowed, query); len(got) != 0 {
		t.Errorf("the refusal names the listed reader %s: %v", query, got)
	}
	if !strings.Contains(err.Error(), api) {
		t.Errorf("the refusal text does not name %s: %v", api, err)
	}
	if got := directAuthGrants(t, ctx, env, api); !slices.Equal(got, apiBefore) {
		t.Errorf("the refused run changed %s:\n got %v\nwant %v", api, got, apiBefore)
	}
	if err := readerStatement(ctx, apiPool, formerReaderRegistry); err != nil {
		t.Errorf("the refused run changed the registry read: %v", err)
	}
}

// Cell 3 (control): a login that leaves only AUTH_WORKLOAD_READER_ROLES behaves as today: the refusal names its
// registry columns alone, and with the acknowledgement it keeps exactly the session read; the other reader is unchanged.
func TestFormerWorkloadReaderControlWorkloadListOnlyRemovalIsUnchanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, apiPool := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	queryBefore := directAuthGrants(t, ctx, env, query)

	_, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}))
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("workload list only: err = %v, want a narrowing refusal", err)
	}
	var registryOnly []string
	for _, read := range WorkloadReaderReads() {
		for _, column := range read.Columns {
			registryOnly = append(registryOnly, grantLine(GrantRecord{Kind: "column", Object: read.Table, Column: column, Privilege: "SELECT"}))
		}
	}
	slices.Sort(registryOnly)
	if got := lostOf(narrowed, api); !slices.Equal(got, registryOnly) {
		t.Errorf("the refusal's lost grants of %s:\n got %v\nwant %v", api, got, registryOnly)
	}
	if len(narrowed.Lost) != len(registryOnly) {
		t.Errorf("the refusal names %d lost grants, want %d: %+v", len(narrowed.Lost), len(registryOnly), narrowed.Lost)
	}
	acknowledged := formerReaderOptions(env, []string{api, query})
	acknowledged.AcknowledgeNarrowing = narrowed.Digest
	if _, err := Apply(ctx, env.migration, acknowledged); err != nil {
		t.Fatalf("acknowledged: %v", err)
	}
	if got, want := directAuthGrants(t, ctx, env, api), readerGrantLines(env.schema, SessionReaderReadsWith(false, false)); !slices.Equal(got, want) {
		t.Errorf("%s after the acknowledged pass:\n got %v\nwant %v", api, got, want)
	}
	if err := readerStatement(ctx, apiPool, formerReaderSessions); err != nil {
		t.Errorf("the session reader lost its session read: %v", err)
	}
	if got := directAuthGrants(t, ctx, env, query); !slices.Equal(got, queryBefore) {
		t.Errorf("the listed reader %s changed:\n got %v\nwant %v", query, got, queryBefore)
	}
}

// Cell 4 (control): a role with direct auth-schema grants but none on workloads is neither named nor revoked.
func TestFormerWorkloadReaderControlUnrelatedRoleIsUntouched(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	other, otherPool := newSessionReader(t, ctx, env, "auth_fwr_other")
	if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	for _, statement := range []string{
		fmt.Sprintf("GRANT USAGE ON SCHEMA auth TO %s", Quote(mustValidatedIdentifier(other))),
		fmt.Sprintf("GRANT SELECT ON auth.roles TO %s", Quote(mustValidatedIdentifier(other))),
		fmt.Sprintf("GRANT SELECT (id) ON auth.principals TO %s", Quote(mustValidatedIdentifier(other))),
	} {
		if _, err := env.admin.Exec(ctx, statement); err != nil {
			t.Fatalf("setup %q: %v", statement, err)
		}
	}
	otherBefore := directAuthGrants(t, ctx, env, other)

	_, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{query}))
	var narrowed *NarrowingError
	if errors.As(err, &narrowed) {
		if got := lostOf(narrowed, other); len(got) != 0 {
			t.Errorf("the refusal names the unrelated role %s: %v", other, got)
		}
	} else if err != nil {
		t.Fatalf("one pass out of both lists: %v", err)
	}
	applyAcknowledged(t, ctx, env, formerReaderOptions(env, []string{query}))
	if got := directAuthGrants(t, ctx, env, other); !slices.Equal(got, otherBefore) {
		t.Errorf("the unrelated role %s changed:\n got %v\nwant %v", other, got, otherBefore)
	}
	if err := readerStatement(ctx, otherPool, `SELECT role_key FROM auth.roles`); err != nil {
		t.Errorf("the unrelated role lost its read: %v", err)
	}
}

// Cell 5 (C1): a role that only INHERITS the registry read (a member of a listed workload reader) holds no direct
// grant, so it is never named: a pass with the lists unchanged needs no acknowledgement, and the read survives.
func TestFormerWorkloadReaderInheritedReadIsNotNamed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	member, _ := newSessionReader(t, ctx, env, "auth_fwr_member")
	if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(api)), Quote(mustValidatedIdentifier(member)))); err != nil {
		t.Fatal(err)
	}
	listed := formerReaderOptions(env, []string{api, query}, api)
	if _, err := Apply(ctx, env.migration, listed); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	if _, err := Apply(ctx, env.migration, listed); err != nil {
		t.Fatalf("a re-apply with the lists unchanged and a member inheriting the read: %v", err)
	}
	var inherited bool
	if err := env.admin.QueryRow(ctx, `SELECT has_column_privilege($1, 'auth.workloads', 'principal_id', 'SELECT')`, member).Scan(&inherited); err != nil {
		t.Fatal(err)
	}
	if !inherited {
		t.Errorf("the member %s lost the read it inherits from %s", member, api)
	}
	if got := directAuthGrants(t, ctx, env, member); len(got) != 0 {
		t.Errorf("setup: the member holds direct grants: %v", got)
	}

	_, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{query}))
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("one pass out of both lists: err = %v, want a narrowing refusal naming %s", err, api)
	}
	if got := lostOf(narrowed, member); len(got) != 0 {
		t.Errorf("the refusal names the inheriting member %s: %v", member, got)
	}
}

// Cell 6: with the platform roles switch on (so the former reader's principals columns are platform reader columns),
// the acknowledged pass keeps none of a former reader's grants and leaves the listed reader unchanged.
func TestFormerWorkloadReaderWithPlatformRolesOnKeepsNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, apiPool := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	start := formerReaderOptions(env, []string{api, query}, api)
	start.PlatformRolesOwned = true
	if _, err := Apply(ctx, env.migration, start); err != nil {
		t.Fatalf("Apply with both readers and the workload reader: %v", err)
	}
	queryBefore := directAuthGrants(t, ctx, env, query)

	move := formerReaderOptions(env, []string{query})
	move.PlatformRolesOwned = true
	applyAcknowledged(t, ctx, env, move)

	if got := directAuthGrants(t, ctx, env, api); len(got) != 0 {
		t.Errorf("the acknowledged pass with the platform roles switch on kept direct auth-schema grants of the former workload reader %s:\n%s", api, strings.Join(got, "\n"))
	}
	wantPermissionDenied(t, ctx, readerStatement(ctx, apiPool, `SELECT id, kind, disabled_at FROM auth.principals`), "the former workload reader reads principals")
	if got := directAuthGrants(t, ctx, env, query); !slices.Equal(got, queryBefore) {
		t.Errorf("the listed reader %s changed:\n got %v\nwant %v", query, got, queryBefore)
	}
}
