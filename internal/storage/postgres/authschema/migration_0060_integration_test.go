//go:build integration

package authschema

import (
	"context"
	"strings"
	"testing"
	"time"
)

const m60Org = "5a000000-0000-4000-8000-000000000060"

func TestMigration0060SSODomainProofsConstraints(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	if err := guardedExec(ctx, env.admin, `INSERT INTO auth.organizations (id, slug, name) VALUES ($1, 'm60-org', 'M60')`, m60Org); err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("a", 64)
	insert := func(domain, tokenHash, state string, verifiedAt any) error {
		return guardedExec(ctx, env.admin, `INSERT INTO auth.sso_domain_proofs (id, organization_id, domain, token_hash, state, verified_at, expires_at)
			VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, now() + interval '1 hour')`, m60Org, domain, tokenHash, state, verifiedAt)
	}
	if err := insert("corp.example.test", hash, "pending", nil); err != nil {
		t.Fatalf("a valid pending proof was refused: %v", err)
	}
	if err := insert("corp.example.test", hash, "pending", nil); err == nil {
		t.Error("a second proof for the same organization and domain was stored")
	}
	if err := insert("ok.example.test", hash, "verified", time.Now()); err != nil {
		t.Errorf("a valid verified proof was refused: %v", err)
	}
	for name, args := range map[string][4]any{
		"upper-case domain":        {"Corp.Example.Test", hash, "pending", nil},
		"one label":                {"corp", hash, "pending", nil},
		"trailing dot":             {"a.example.test.", hash, "pending", nil},
		"underscore":               {"a_b.example.test", hash, "pending", nil},
		"leading hyphen label":     {"-a.example.test", hash, "pending", nil},
		"64 octet label":           {strings.Repeat("a", 64) + ".example.test", hash, "pending", nil},
		"long domain":              {strings.Repeat("a.", 130) + "test", hash, "pending", nil},
		"upper-case hash":          {"h1.example.test", strings.Repeat("A", 64), "pending", nil},
		"short hash":               {"h2.example.test", strings.Repeat("a", 63), "pending", nil},
		"unknown state":            {"s1.example.test", hash, "expired", nil},
		"verified without a stamp": {"s2.example.test", hash, "verified", nil},
		"pending with a stamp":     {"s3.example.test", hash, "pending", time.Now()},
	} {
		if err := insert(args[0].(string), args[1].(string), args[2].(string), args[3]); err == nil {
			t.Errorf("%s was stored", name)
		}
	}
	if _, err := env.admin.Exec(ctx, `INSERT INTO auth.sso_domain_proofs (id, organization_id, domain, token_hash, expires_at)
		VALUES (gen_random_uuid(), $1, 'unguarded.example.test', $2, now() + interval '1 hour')`, m60Org, hash); err == nil {
		t.Error("a write outside audit.Commit was stored")
	}
}
