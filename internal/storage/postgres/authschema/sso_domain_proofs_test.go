package authschema

import (
	"regexp"
	"strings"
	"testing"
)

// The proof table is created once, is written only inside audit.Commit, and the runtime role holds the four
// privileges of the later routes and nothing wider.
func TestSSODomainProofsTableIsGuardedAndGrantedExactly(t *testing.T) {
	migrations, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	created := 0
	var sql string
	for _, m := range migrations {
		if regexp.MustCompile(`(?i)CREATE TABLE sso_domain_proofs\b`).MatchString(stripComments(m.SQL)) {
			created++
			sql = stripComments(m.SQL)
		}
	}
	if created != 1 {
		t.Fatalf("sso_domain_proofs is created by %d migrations, want 1", created)
	}
	for _, want := range []string{
		"CREATE TRIGGER sso_domain_proofs_commit_guard",
		"CREATE TRIGGER sso_domain_proofs_truncate_guard",
		"UNIQUE (organization_id, domain)",
		"token_hash ~ '^[0-9a-f]{64}$'",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("the migration lacks %q", want)
		}
	}
	var rows []TablePrivilege
	for _, entry := range RuntimePosture() {
		if entry.Table == "sso_domain_proofs" {
			rows = append(rows, entry)
		}
	}
	if len(rows) != 1 {
		t.Fatalf("RuntimePosture has %d rows for sso_domain_proofs, want 1", len(rows))
	}
	got := rows[0]
	if !got.Select || !got.Insert || !got.Update || !got.Delete {
		t.Errorf("privileges = %+v, want select, insert, update, delete", got)
	}
	for _, entry := range PublicReadColumns() {
		if entry.Table == "sso_domain_proofs" {
			t.Errorf("the public column reads list sso_domain_proofs")
		}
	}
}
