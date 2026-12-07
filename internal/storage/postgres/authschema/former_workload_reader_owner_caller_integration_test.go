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

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// newPlainRole creates a NOLOGIN role for a cell and drops it at cleanup.
func newPlainRole(t *testing.T, ctx context.Context, env *authFixture, base string) string {
	t.Helper()
	role, err := containers.RoleName(base, env.instance)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.admin.Exec(ctx, fmt.Sprintf("CREATE ROLE %s NOLOGIN", Quote(mustValidatedIdentifier(role)))); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { containers.DropRole(env.admin, role, t.Logf) })
	return role
}

// Cell 7: a role with a direct registry grant that inherits the schema owner holds the owner's authority anyway: the
// pass does not revoke it and does not refuse, and logs one line naming it.
func TestFormerWorkloadReaderWithOwnerAuthorityIsLoggedAndNotRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	member := newPlainRole(t, ctx, env, "auth_fwr_ownmember")
	for _, statement := range []string{
		fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(env.migrationRole)), Quote(mustValidatedIdentifier(member))),
		fmt.Sprintf("GRANT SELECT (principal_id) ON auth.workloads TO %s", Quote(mustValidatedIdentifier(member))),
	} {
		if _, err := env.admin.Exec(ctx, statement); err != nil {
			t.Fatalf("setup %q: %v", statement, err)
		}
	}
	memberBefore := directAuthGrants(t, ctx, env, member)
	if len(memberBefore) == 0 {
		t.Fatalf("setup: %s holds no direct grant", member)
	}
	var logs bytes.Buffer
	options := formerReaderOptions(env, []string{api, query}, api)
	options.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	if _, err := Apply(ctx, env.migration, options); err != nil {
		t.Fatalf("Apply with an owner-inheriting role holding a registry grant: %v", err)
	}
	if line := "former reader " + member + " holds owner authority; not revoked"; !strings.Contains(logs.String(), line) {
		t.Errorf("the run did not log %q:\n%s", line, logs.String())
	}
	if got := directAuthGrants(t, ctx, env, member); !slices.Equal(got, memberBefore) {
		t.Errorf("the owner-inheriting role %s changed:\n got %v\nwant %v", member, got, memberBefore)
	}
}

// Cell 8: a former workload reader that is a push lifecycle caller keeps plain USAGE on the schema, which the function
// writer pass grants it: USAGE is absent from the digest and is never revoked; every other grant is revoked.
func TestFormerWorkloadReaderThatIsAFunctionCallerKeepsUsageOutOfTheDigest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	writer := newPlainRole(t, ctx, env, "auth_fwr_writer")
	peer := newPlainRole(t, ctx, env, "auth_fwr_peer")
	if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(writer)), Quote(mustValidatedIdentifier(env.migrationRole)))); err != nil {
		t.Fatal(err)
	}
	withWriter := func(o Options) Options {
		o.PushLifecycleWriterRole = writer
		o.PushLifecycleCallerRoles = []string{api, peer}
		return o
	}
	if _, err := Apply(ctx, env.migration, withWriter(formerReaderOptions(env, []string{api, query}, api))); err != nil {
		t.Fatalf("Apply with both readers, the workload reader and the push writer: %v", err)
	}
	usage := grantLine(GrantRecord{Kind: "schema", Object: env.schema, Privilege: "USAGE"})
	var wantLost []string
	for _, line := range readerGrantLines(env.schema, SessionReaderReadsWith(false, true)) {
		if line != usage {
			wantLost = append(wantLost, line)
		}
	}

	move := withWriter(formerReaderOptions(env, []string{query}))
	_, err := Apply(ctx, env.migration, move)
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("one pass out of both lists without the acknowledgement: err = %v, want a narrowing refusal naming %s", err, api)
	}
	if got := lostOf(narrowed, api); !slices.Equal(got, wantLost) {
		t.Errorf("the refusal's lost grants of the caller %s:\n got %v\nwant %v (no USAGE)", api, got, wantLost)
	}
	move.AcknowledgeNarrowing = narrowed.Digest
	if _, err := Apply(ctx, env.migration, move); err != nil {
		t.Fatalf("acknowledged: %v", err)
	}
	if got := directAuthGrants(t, ctx, env, api); !slices.Equal(got, []string{usage}) {
		t.Errorf("the former reader and caller %s after the pass:\n got %v\nwant %v", api, got, []string{usage})
	}
	var execute bool
	if err := env.admin.QueryRow(ctx, `SELECT has_function_privilege($1, 'auth.append_external_push_lifecycle_event(text,text,jsonb,jsonb)', 'EXECUTE')`, api).Scan(&execute); err != nil {
		t.Fatal(err)
	}
	if !execute {
		t.Errorf("the caller %s lost EXECUTE on the push lifecycle function", api)
	}
}
