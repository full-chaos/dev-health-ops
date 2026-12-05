//go:build integration

package identity

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

func (e *env) seedGitLabProvider(t *testing.T, ctx context.Context, org uuid.UUID, baseURL string) Provider {
	t.Helper()
	id := uuid.New()
	if _, err := e.admin.Exec(ctx, `INSERT INTO public.sso_providers (id, org_id, name, protocol, status, config)
VALUES ($1, $2, $3, 'oauth_gitlab', 'active', jsonb_build_object('base_url', $4::text))`, id, org, "gl-"+id.String(), baseURL); err != nil {
		t.Fatalf("seed gitlab provider: %v", err)
	}
	return Provider(id.String())
}

func (e *env) seedGitLabUser(t *testing.T, ctx context.Context, subject string, bound *Provider, org uuid.UUID) uuid.UUID {
	t.Helper()
	id := uuid.New()
	var row *uuid.UUID
	if bound != nil {
		r := uuid.MustParse(string(*bound))
		row = &r
	}
	if _, err := e.admin.Exec(ctx, `INSERT INTO public.users
	(id, email, auth_provider, auth_provider_id, sso_provider_id, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, $2, 'gitlab', $3, $4, true, true, false, 0, now(), now())`, id, uniqueEmail("gitlab"), subject, row); err != nil {
		t.Fatalf("seed gitlab user: %v", err)
	}
	e.seedMembership(t, ctx, id, org)
	e.project(t, ctx, id)
	return id
}

// GitLabInstanceIssuerSQL is the twin of GitLabInstanceIssuer: the same issuer for every base_url, NULL where Go refuses.
func TestGitLabInstanceIssuerSQLMatchesGo(t *testing.T) {
	e := getEnv(t)
	ctx := context.Background()
	for _, base := range []string{
		"", "https://gitlab.com", "https://GitLab.com/", "https://gitlab.com//", "https://gitlab.com/group",
		"https://git.corp.example", "https://Git.Corp.Example:8443/gl/", "HTTPS://git.corp.example", "http://127.0.0.1:8080",
		"https://user:pw@git.corp.example/x", "git.corp.example", "//git.corp.example", "ftp://git.corp.example", "https://",
	} {
		want, err := GitLabInstanceIssuer(base)
		var got *string
		if qerr := e.admin.QueryRow(ctx, `SELECT `+GitLabInstanceIssuerSQL("$1::text"), base).Scan(&got); qerr != nil {
			t.Fatalf("base_url %q: %v", base, qerr)
		}
		switch {
		case err != nil && got != nil:
			t.Fatalf("base_url %q: Go refuses, SQL = %q", base, *got)
		case err == nil && (got == nil || *got != want):
			t.Fatalf("base_url %q: Go = %q, SQL = %v", base, want, got)
		}
	}
}
