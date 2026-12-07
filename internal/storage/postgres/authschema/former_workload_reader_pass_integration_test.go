//go:build integration

package authschema

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// staleAcknowledgement is a 16-hex acknowledgement that matches no narrowing of these cells: the shape of the value a
// deployment keeps for an earlier narrowing (synthetic).
const staleAcknowledgement = "0123456789abcdef"

// newOwnerMoveReader creates a login role in the owner-move fixture and drops it at cleanup.
func newOwnerMoveReader(t *testing.T, ctx context.Context, env *ownerMoveEnv, base string) string {
	t.Helper()
	role, err := containers.RoleName(base, env.instance)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.admin.Exec(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", Quote(mustValidatedIdentifier(role)), fixturePassword)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { containers.DropRole(env.admin, role, t.Logf) })
	return role
}

func directGrantLines(t *testing.T, ctx context.Context, q rowQuerier, schema, role string) []string {
	t.Helper()
	grants, err := snapshotDirectGrants(ctx, q, schema, role)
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

// Cell (1): the auth-grants Job runs Grants with the session and workload reader lists empty (the deployment passes
// them to auth-migrate only), while go-api's login holds its direct workload registry read from auth-migrate. The
// grants pass must not take that login for a former workload reader: no refusal, with or without a stale
// acknowledgement, and no revoke.
func TestFormerWorkloadReaderGrantsPassWithTheProdSplitListsChangesNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	env := newOwnerMoveEnv(t, ctx, false)
	env.move(t, ctx, env.moveOptions(true))
	api := newOwnerMoveReader(t, ctx, env, "om_fwr_api")
	query := newOwnerMoveReader(t, ctx, env, "om_fwr_query")
	union := env.options(true)
	union.SessionReaderRoles = []string{api, query}
	union.WorkloadReaderRoles = []string{api}
	union.PlatformRolesOwned = true
	if _, err := Apply(ctx, env.migrator, union); err != nil {
		t.Fatalf("Apply with the union lists: %v", err)
	}
	apiBefore := directGrantLines(t, ctx, env.admin, env.schema, api)
	if registry := grantLine(GrantRecord{Kind: "column", Object: "workloads", Column: "principal_id", Privilege: "SELECT"}); !slices.Contains(apiBefore, registry) {
		t.Fatalf("setup: %s holds no direct workload registry read: %v", api, apiBefore)
	}
	queryBefore := directGrantLines(t, ctx, env.admin, env.schema, query)

	split := env.options(true)
	split.PlatformRolesOwned = true
	for _, ack := range []string{"", staleAcknowledgement} {
		split.AcknowledgeNarrowing = ack
		_, err := Grants(ctx, env.migrator, split)
		var narrowed *NarrowingError
		if errors.As(err, &narrowed) {
			t.Errorf("Grants with the split lists (ack %q) refused: %v", ack, err)
		} else if err != nil {
			t.Fatalf("Grants with the split lists (ack %q): %v", ack, err)
		}
		if got := directGrantLines(t, ctx, env.admin, env.schema, api); !slices.Equal(got, apiBefore) {
			t.Errorf("Grants with the split lists (ack %q) changed %s:\n got %v\nwant %v", ack, api, got, apiBefore)
		}
		if got := directGrantLines(t, ctx, env.admin, env.schema, query); !slices.Equal(got, queryBefore) {
			t.Errorf("Grants with the split lists (ack %q) changed %s:\n got %v\nwant %v", ack, query, got, queryBefore)
		}
	}
}

// Cell (3), a pin: auth-migrate with the union lists and no former reader adds no narrowing, so a re-run needs no
// acknowledgement and a stale one is not compared. The plant (an unlisted role with a direct registry grant) shows the
// cell can fail: that run refuses and names only the planted role.
func TestFormerWorkloadReaderApplyWithTheProdUnionListsAddsNoNarrowing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	writer := newPlainRole(t, ctx, env, "auth_fwr_writer")
	peer := newPlainRole(t, ctx, env, "auth_fwr_peer")
	planted := newPlainRole(t, ctx, env, "auth_fwr_planted")
	if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(writer)), Quote(mustValidatedIdentifier(env.migrationRole)))); err != nil {
		t.Fatal(err)
	}
	union := formerReaderOptions(env, []string{api, query}, api)
	union.PlatformRolesOwned = true
	union.PushLifecycleWriterRole = writer
	union.PushLifecycleCallerRoles = []string{api, peer}
	if _, err := Apply(ctx, env.migration, union); err != nil {
		t.Fatalf("Apply with the union lists: %v", err)
	}
	for _, ack := range []string{"", staleAcknowledgement} {
		run := union
		run.AcknowledgeNarrowing = ack
		if _, err := Apply(ctx, env.migration, run); err != nil {
			t.Errorf("a re-run with the union lists (ack %q): %v, want no narrowing", ack, err)
		}
	}

	if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT SELECT (principal_id) ON auth.workloads TO %s", Quote(mustValidatedIdentifier(planted)))); err != nil {
		t.Fatal(err)
	}
	_, err := Apply(ctx, env.migration, union)
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("plant: an unlisted role with a direct registry grant: err = %v, want a narrowing refusal naming %s", err, planted)
	}
	for _, g := range narrowed.Lost {
		if g.Role != planted {
			t.Errorf("plant: the refusal names %+v; want only the planted role %s", g, planted)
		}
	}
	if len(narrowed.Lost) == 0 {
		t.Errorf("plant: the refusal names nothing")
	}
}
