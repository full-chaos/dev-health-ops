//go:build integration

package authschema

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestPublicAuditWriteGrantIsColumnInsertWhateverTheSwitch: on the first apply and
// on a re-apply, the runtime role holds INSERT on exactly the
// PublicAuditWriteColumns of public.audit_logs and nothing else there (no
// SELECT, UPDATE, DELETE, TRUNCATE, no table-level privilege), the posture is
// clean, and an UPDATE, DELETE or SELECT by the runtime role is refused, and so
// is an INSERT into another public table (D6509).
func TestPublicAuditWriteGrantIsColumnInsertWhateverTheSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env := newPublicReadsFixture(t, ctx)
	want := slices.Clone(PublicAuditWriteColumns())
	slices.Sort(want)
	for _, run := range []string{"first apply", "re-apply"} {
		options := env.options(&bytes.Buffer{})
		if _, err := Apply(ctx, env.migration, options); err != nil {
			t.Fatalf("Apply (%s): %v", run, err)
		}
		conn, err := env.migration.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		found, err := VerifyRuntimePosture(ctx, conn.Conn(), options)
		conn.Release()
		if err != nil {
			t.Fatalf("VerifyRuntimePosture: %v", err)
		}
		if len(found) > 0 {
			t.Fatalf("posture (%s) is not clean:\n%s", run, describe(found))
		}
		if got := env.heldColumns(t, ctx, "audit_logs", "INSERT"); !slices.Equal(got, want) {
			t.Errorf("%s: INSERT columns %v, want %v", run, got, want)
		}
		for _, privilege := range []string{"SELECT", "UPDATE", "REFERENCES"} {
			if got := env.heldColumns(t, ctx, "audit_logs", privilege); len(got) != 0 {
				t.Errorf("%s: %s held on %v", run, privilege, got)
			}
		}
		for _, privilege := range []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"} {
			if env.tablePrivilege(t, ctx, "audit_logs", privilege) {
				t.Errorf("%s: table-level %s held", run, privilege)
			}
		}
		for name, statement := range map[string]string{
			"update":                           `UPDATE public.audit_logs SET status = 'success' WHERE false`,
			"delete":                           `DELETE FROM public.audit_logs WHERE false`,
			"select":                           `SELECT count(*) FROM public.audit_logs`,
			"insert into public.sso_providers": `INSERT INTO public.sso_providers DEFAULT VALUES`,
			"insert into public.org_licenses":  `INSERT INTO public.org_licenses DEFAULT VALUES`,
		} {
			if err := env.runtimeStatement(ctx, statement); err == nil || !strings.Contains(err.Error(), "permission denied") {
				t.Errorf("%s: %s by the runtime role: err = %v, want permission denied", run, name, err)
			}
		}
	}
}
