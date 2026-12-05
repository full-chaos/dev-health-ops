package apiservice

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
)

// AUTH_ORG_WRITES_OWNED is the key auth-service and auth-migrate read: unset, empty and false are off, true is on, any
// other value refuses the start, as AUTH_PROXY_ORG_PROVISIONING does. It moves no routing flag.
func TestOrgWritesOwnedFlagNameDefaultAndParse(t *testing.T) {
	if EnvOrgWritesOwned != "AUTH_ORG_WRITES_OWNED" {
		t.Fatalf("EnvOrgWritesOwned = %q", EnvOrgWritesOwned)
	}
	for name, env := range map[string]map[string]string{
		"unset":          {},
		"empty":          {EnvOrgWritesOwned: " "},
		"explicit false": {EnvAuthProxyURL: "http://auth-service:8095", EnvOrgWritesOwned: "false"},
		"aggregates on":  allOn("http://auth-service:8095"),
	} {
		if cfg := mustProxyConfig(t, env); cfg.OrgWritesOwned {
			t.Errorf("%s: the switch is on", name)
		}
	}
	cfg := mustProxyConfig(t, map[string]string{EnvAuthProxyURL: "http://auth-service:8095", EnvOrgWritesOwned: "true"})
	if !cfg.OrgWritesOwned {
		t.Fatal("true did not turn the switch on")
	}
	for _, aggregate := range AuthAggregates {
		if cfg.Enabled(aggregate) {
			t.Errorf("the switch moved the %s routes", aggregate)
		}
	}
	if _, err := ParseAuthProxyConfig(lookupFrom(map[string]string{EnvOrgWritesOwned: "yes"})); err == nil ||
		!strings.Contains(err.Error(), EnvOrgWritesOwned) {
		t.Fatalf("a non-boolean value: err = %v, want a refusal naming %s", err, EnvOrgWritesOwned)
	}
}

// Off, there is no writer (go-api writes the row); on with the organization client, the writer is that client; on
// without it (AUTH_PROXY_ORG_PROVISIONING off), one ERROR line and a writer that refuses every write, never nil, so no
// write falls back to go-api.
func TestOrgWriterFollowsTheSwitchAndTheOrgClient(t *testing.T) {
	ctx := context.Background()
	logger, logs := impersonationLogger()
	if got := orgWriter(ctx, AuthProxyConfig{}, nil, logger); got != nil || logs.Len() != 0 {
		t.Fatalf("switch off: writer %v, log %q", got, logs.String())
	}
	real := &orgreactivate.Client{}
	if got := orgWriter(ctx, AuthProxyConfig{OrgWritesOwned: true}, real, logger); got != real || logs.Len() != 0 {
		t.Fatalf("switch on with the client: writer %T, log %q", got, logs.String())
	}
	got := orgWriter(ctx, AuthProxyConfig{OrgWritesOwned: true}, nil, logger)
	if got == nil {
		t.Fatal("switch on without the client: no writer, so go-api would write the row itself")
	}
	if !strings.Contains(logs.String(), "level=ERROR") || strings.Count(logs.String(), "\n") != 1 ||
		!strings.Contains(logs.String(), EnvAuthProxyOrgProvisioning) {
		t.Fatalf("switch on without the client: log %q, want one ERROR line naming %s", logs.String(), EnvAuthProxyOrgProvisioning)
	}
	org, actor := uuid.New(), uuid.New()
	for verb, err := range map[string]error{
		"profile":      got.Profile(ctx, org, actor, nil, nil),
		"onboarding":   got.OnboardingSkip(ctx, org, actor),
		"admin update": got.AdminUpdate(ctx, org, actor, nil, nil, nil),
	} {
		if !errors.Is(err, orgreactivate.ErrUnavailable) {
			t.Errorf("%s: err = %v, want unavailable", verb, err)
		}
	}
}

// The is_active reconcile loop is read-only exactly when go-api has an organization writer (the switch on).
func TestOrgStateReconcilerIsReadOnlyWithTheOrgWriter(t *testing.T) {
	state := &orgreactivate.Client{}
	for _, c := range []struct {
		writer orgreactivate.OrgWriter
		want   bool
	}{{nil, false}, {state, true}, {unavailableOrgWriter{}, true}} {
		components := orgStateReconciler(Deps{Pool: &pgxpool.Pool{}, OrgState: state, OrgWriter: c.writer}, quietLogger())
		if len(components) != 1 {
			t.Fatalf("writer %T: %d components, want the one reconciler", c.writer, len(components))
		}
		r, ok := components[0].(*admin.OrgStateReconciler)
		if !ok || r.WritesOwned() != c.want {
			t.Errorf("writer %T: reconciler %T read-only %v, want %v", c.writer, components[0], ok && r.WritesOwned(), c.want)
		}
	}
}
