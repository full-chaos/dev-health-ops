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

// nonReaderWarning is the line the Apply pass logs for a role that holds a direct workloads grant next to privileges no
// reader grant gives: it is not a former workload reader, so it is never revoked and never refused.
func nonReaderWarning(role string) string {
	return "role " + role + " has a direct workloads grant but holds non-reader privileges; not treated as a former reader"
}

// The AUTH_RUNTIME_DATABASE_ROLE change: auth-migrate ran with runtime role A, then runs with runtime role B. A still
// holds the whole runtime posture, workloads SELECT included, and is in no list of the new run; it is not a former
// workload reader (table-level privileges no reader grant gives), so the run logs the warning and leaves A alone, with or
// without a stale acknowledgement.
func TestFormerWorkloadReaderLeavesAnOldRuntimeRoleAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
	query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
	newRuntime, _ := newSessionReader(t, ctx, env, "auth_fwr_runtime_b")
	if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
		t.Fatalf("Apply with runtime role A: %v", err)
	}
	oldBefore := directAuthGrants(t, ctx, env, env.runtimeRole)
	if registry := grantLine(GrantRecord{Kind: "relation", Object: "workloads", Privilege: "SELECT"}); !slices.Contains(oldBefore, registry) {
		t.Fatalf("setup: runtime role A holds no workloads SELECT: %v", oldBefore)
	}
	for _, ack := range []string{"", staleAcknowledgement} {
		var logs bytes.Buffer
		changed := formerReaderOptions(env, []string{api, query}, api)
		changed.RuntimeRole = newRuntime
		changed.AcknowledgeNarrowing = ack
		changed.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		_, err := Apply(ctx, env.migration, changed)
		var narrowed *NarrowingError
		if errors.As(err, &narrowed) {
			t.Fatalf("the runtime role change (ack %q) refused: %v", ack, err)
		} else if err != nil {
			t.Fatalf("the runtime role change (ack %q): %v", ack, err)
		}
		if got := directAuthGrants(t, ctx, env, env.runtimeRole); !slices.Equal(got, oldBefore) {
			t.Errorf("the runtime role change (ack %q) changed the old runtime role:\n got %v\nwant %v", ack, got, oldBefore)
		}
		if line := nonReaderWarning(env.runtimeRole); !strings.Contains(logs.String(), line) {
			t.Errorf("the runtime role change (ack %q) did not log %q:\n%s", ack, line, logs.String())
		}
	}
}

// A role with a direct workloads grant and any privilege outside the reader grants is not a former workload reader:
// the run logs the warning, revokes nothing and does not refuse. One sub-test per kind of non-reader privilege.
func TestFormerWorkloadReaderMixedRoleGetsTheWarnLineOnly(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(t *testing.T, ctx context.Context, env *authFixture, api, query string) (role string, move Options)
	}{
		{"a former reader with a table-level SELECT on another table", func(t *testing.T, ctx context.Context, env *authFixture, api, query string) (string, Options) {
			if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT SELECT ON auth.roles TO %s", Quote(mustValidatedIdentifier(api)))); err != nil {
				t.Fatal(err)
			}
			return api, formerReaderOptions(env, []string{query})
		}},
		{"a role holding the registry read WITH GRANT OPTION only", func(t *testing.T, ctx context.Context, env *authFixture, api, query string) (string, Options) {
			role := newPlainRole(t, ctx, env, "auth_fwr_gopt")
			if _, err := env.admin.Exec(ctx, fmt.Sprintf("GRANT SELECT (principal_id) ON auth.workloads TO %s WITH GRANT OPTION", Quote(mustValidatedIdentifier(role)))); err != nil {
				t.Fatal(err)
			}
			return role, formerReaderOptions(env, []string{api, query}, api)
		}},
		{"a projection-shaped role with a registry column", func(t *testing.T, ctx context.Context, env *authFixture, api, query string) (string, Options) {
			role := newPlainRole(t, ctx, env, "auth_fwr_proj")
			for _, statement := range []string{
				fmt.Sprintf("GRANT USAGE ON SCHEMA auth TO %s", Quote(mustValidatedIdentifier(role))),
				fmt.Sprintf("GRANT SELECT (domain_owner) ON auth.credential_projection TO %s", Quote(mustValidatedIdentifier(role))),
				fmt.Sprintf("GRANT SELECT (principal_id) ON auth.workloads TO %s", Quote(mustValidatedIdentifier(role))),
			} {
				if _, err := env.admin.Exec(ctx, statement); err != nil {
					t.Fatalf("setup %q: %v", statement, err)
				}
			}
			return role, formerReaderOptions(env, []string{api, query}, api)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			env := newAuthFixture(t, ctx)
			api, _ := newSessionReader(t, ctx, env, "auth_fwr_api")
			query, _ := newSessionReader(t, ctx, env, "auth_fwr_query")
			if _, err := Apply(ctx, env.migration, formerReaderOptions(env, []string{api, query}, api)); err != nil {
				t.Fatalf("Apply with both readers and the workload reader: %v", err)
			}
			role, move := c.setup(t, ctx, env, api, query)
			before := directAuthGrants(t, ctx, env, role)
			var logs bytes.Buffer
			move.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			_, err := Apply(ctx, env.migration, move)
			var narrowed *NarrowingError
			if errors.As(err, &narrowed) {
				t.Fatalf("the run refused: %v", err)
			} else if err != nil {
				t.Fatalf("the run: %v", err)
			}
			if got := directAuthGrants(t, ctx, env, role); !slices.Equal(got, before) {
				t.Errorf("%s changed:\n got %v\nwant %v", role, got, before)
			}
			if line := nonReaderWarning(role); !strings.Contains(logs.String(), line) {
				t.Errorf("the run did not log %q:\n%s", line, logs.String())
			}
		})
	}
}
