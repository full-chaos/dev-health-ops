//go:build integration

package authschema

import (
	"context"
	"strings"
	"testing"
	"time"
)

const (
	m61OrgA = "5a000000-0000-4000-8000-000000000611"
	m61OrgB = "5a000000-0000-4000-8000-000000000612"
)

// One verified organization per domain: two organizations may hold a pending proof of one domain, the first verify
// stands, a second verified row of the domain is refused (in either order of insert and update), and a pending row
// beside a verified one is still admitted.
func TestMigration0061OneVerifiedOrganizationPerDomain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	for slug, id := range map[string]string{"m61-a": m61OrgA, "m61-b": m61OrgB} {
		if err := guardedExec(ctx, env.admin, `INSERT INTO auth.organizations (id, slug, name) VALUES ($1, $2, 'M61')`, id, slug); err != nil {
			t.Fatal(err)
		}
	}
	hash := strings.Repeat("b", 64)
	insert := func(org, domain, state string) error {
		var verifiedAt any
		if state == "verified" {
			verifiedAt = time.Now()
		}
		return guardedExec(ctx, env.admin, `INSERT INTO auth.sso_domain_proofs (id, organization_id, domain, token_hash, state, verified_at, expires_at)
			VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, now() + interval '1 hour')`, org, domain, hash, state, verifiedAt)
	}
	if err := insert(m61OrgA, "shared.example.test", "pending"); err != nil {
		t.Fatalf("a pending proof was refused: %v", err)
	}
	if err := insert(m61OrgB, "shared.example.test", "pending"); err != nil {
		t.Fatalf("a second organization's pending proof of the domain was refused: %v", err)
	}
	if err := guardedExec(ctx, env.admin, `UPDATE auth.sso_domain_proofs SET state = 'verified', verified_at = now()
		WHERE organization_id = $1 AND domain = 'shared.example.test'`, m61OrgA); err != nil {
		t.Fatalf("the first verify was refused: %v", err)
	}
	err := guardedExec(ctx, env.admin, `UPDATE auth.sso_domain_proofs SET state = 'verified', verified_at = now()
		WHERE organization_id = $1 AND domain = 'shared.example.test'`, m61OrgB)
	if err == nil || !strings.Contains(err.Error(), "sso_domain_proofs_verified_domain_key") {
		t.Fatalf("a second verified proof of the domain was stored (err %v), want the sso_domain_proofs_verified_domain_key refusal", err)
	}
	if err := insert(m61OrgA, "direct.example.test", "verified"); err != nil {
		t.Fatalf("a verified proof was refused: %v", err)
	}
	if err := insert(m61OrgB, "direct.example.test", "verified"); err == nil {
		t.Fatal("a second verified proof of the domain was inserted")
	}
	if err := insert(m61OrgB, "direct.example.test", "pending"); err != nil {
		t.Fatalf("a pending proof beside another organization's verified one was refused: %v", err)
	}
}
