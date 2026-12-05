package membershipreads_test

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/membershipreads"
)

// CHAOS-10867: every SQL statement go-api runs on the auth tables is a row of census_ledger_test.go. A statement the table does
// not list, or a new write, fails by name.

func TestGoAPIAuthTableStatementsAreListed(t *testing.T) {
	ledger, err := membershipreads.ParseLedger(authTableLedger)
	if err != nil {
		t.Fatal(err)
	}
	got, err := membershipreads.Statements(repoRoot(t), membershipreads.GoAPIScopes)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) < 100 {
		t.Fatalf("the scan found %d rows: it measured nothing", len(got))
	}
	if diff := membershipreads.Diff(got, ledger); len(diff) != 0 {
		t.Fatalf("%d difference(s) between go-api and census_ledger_test.go:\n%s", len(diff), strings.Join(diff, "\n"))
	}
}

func TestTheLedgerHoldsTheKnownWritersSoItIsNotVacuous(t *testing.T) {
	ledger, err := membershipreads.ParseLedger(authTableLedger)
	if err != nil {
		t.Fatal(err)
	}
	have := map[string]bool{}
	for _, s := range ledger {
		have[s.Op+" "+s.Table] = true
	}
	for _, want := range []string{
		"SELECT users", "SELECT memberships", "SELECT organizations", "SELECT org_invites", "SELECT impersonation_sessions",
		"INSERT memberships", "UPDATE memberships", "DELETE memberships", "INSERT organizations", "UPDATE organizations",
		"INSERT org_invites", "UPDATE org_invites",
		"INSERT impersonation_sessions", "UPDATE impersonation_sessions", "DYNAMIC-DELETE (dynamic)", "NAME memberships",
	} {
		if !have[want] {
			t.Errorf("the ledger holds no %s row", want)
		}
	}
	// CHAOS-13357: auth-service owns users; go-api holds no public.users write.
	for _, banned := range []string{"INSERT users", "UPDATE users", "DELETE users"} {
		if have[banned] {
			t.Errorf("the ledger holds a %s row: go-api writes no public.users", banned)
		}
	}
}

func scan(t *testing.T, files map[string]string, ledger string) []string {
	t.Helper()
	rows, err := membershipreads.ParseLedger(ledger)
	if err != nil {
		t.Fatal(err)
	}
	got, err := membershipreads.Statements(writeTree(t, files), membershipreads.GoAPIScopes)
	if err != nil {
		t.Fatal(err)
	}
	return membershipreads.Diff(got, rows)
}

func TestPlantedUnlistedReadInAnUnlistedFileIsRefusedByName(t *testing.T) {
	diff := scan(t, map[string]string{"internal/apiservice/planted/x.go": head + "\"SELECT role FROM memberships WHERE user_id = $1\"\n"}, "")
	wantOne(t, diff, "unlisted SELECT statement on memberships in internal/apiservice/planted/x.go", "columns role")
}

func TestPlantedNewWriteInAListedFunctionIsRefusedByName(t *testing.T) {
	const ledger = "internal/apiservice/x.go\tf\tSELECT\torganizations\tname\t1\n"
	src := "package p\n\nfunc f() {\n\t_ = \"SELECT name FROM organizations WHERE id = $1\"\n\t_ = \"UPDATE organizations SET slug = $2 WHERE id = $1\"\n}\n"
	diff := scan(t, map[string]string{"internal/apiservice/x.go": src}, ledger)
	wantOne(t, diff, "unlisted UPDATE statement on organizations in internal/apiservice/x.go f", "columns slug")
}

func TestPlantedSecondStatementInAListedRowMovesTheCount(t *testing.T) {
	const ledger = "internal/api/x.go\tf\tDELETE\tmemberships\t-\t1\n"
	src := "package p\n\nfunc f() {\n\t_ = \"DELETE FROM memberships WHERE id = $1\"\n\t_ = \"DELETE FROM memberships WHERE org_id = $1\"\n}\n"
	wantOne(t, scan(t, map[string]string{"internal/api/x.go": src}, ledger), "count moved for DELETE memberships", "ledger 1, code 2")
}

func TestAStatementTheCodeNoLongerHoldsLeavesAStaleRow(t *testing.T) {
	const ledger = "internal/api/x.go\tf\tDELETE\tmemberships\t-\t1\n"
	wantOne(t, scan(t, map[string]string{"internal/api/x.go": "package p\n"}, ledger), "stale ledger row")
}

func TestPlantedSpellingsOfAWriteAreRowsNotMisses(t *testing.T) {
	src := "package p\n\nconst schema = \"public\"\n\nfunc f(table string) {\n" +
		"\t_ = \"insert into public.memberships (id, role) values ($1, $2) on conflict (id) do update set role = excluded.role, updated_at = now()\"\n" +
		"\t_ = \"UPDATE \\\"organizations\\\" o SET (name, tier) = ($2, $3), o.updated_at = now() WHERE o.id = $1\"\n" +
		"\t_ = \"DELETE FROM \" + schema + \".org_invites WHERE org_id = $1\"\n" +
		"\t_ = \"DELETE FROM \" + table + \" WHERE id = $1\"\n" +
		"\t_ = \"SELECT m.role, m.org_id, o.name FROM memberships m JOIN organizations o ON o.id = m.org_id\"\n" +
		"\t_ = \"SELECT count(*) FROM users\"\n" +
		"\t_ = \"SELECT 1 FROM auth.sessions WHERE id = $1 FOR UPDATE\"\n" +
		"\t_ = \"organizations\"\n" +
		"}\n"
	got, err := membershipreads.Statements(writeTree(t, map[string]string{"internal/api/w.go": src}), membershipreads.GoAPIScopes)
	if err != nil {
		t.Fatal(err)
	}
	var rows []string
	for _, s := range got {
		rows = append(rows, strings.TrimPrefix(s.Row(), "internal/api/w.go\tf\t"))
	}
	want := []string{
		"DELETE\torg_invites\t-\t1",
		"DYNAMIC-DELETE\t(dynamic)\t-\t1",
		"INSERT\tmemberships\tid,role\t1",
		"NAME\torganizations\t-\t1",
		"SELECT\tauth.sessions\t-\t1",
		"SELECT\tmemberships\torg_id,role\t1",
		"SELECT\torganizations\tid,name\t1",
		"SELECT\tusers\t-\t1",
		"UPDATE\tmemberships\trole,updated_at\t1",
		"UPDATE\torganizations\tname,tier,updated_at\t1",
	}
	if strings.Join(rows, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rows:\n%s\nwant:\n%s", strings.Join(rows, "\n"), strings.Join(want, "\n"))
	}
}

func TestOtherSchemasAndOtherTablesAreNotRows(t *testing.T) {
	src := "package p\n\nfunc f() {\n" +
		"\t_ = \"SELECT 1 FROM auth.users WHERE id = $1\"\n" +
		"\t_ = \"SELECT 1 FROM sessions WHERE id = $1\"\n" +
		"\t_ = \"SELECT 1 FROM integrations WHERE org_id = $1\"\n" +
		"\t_ = \"removed from organizations list\"\n" +
		"}\n"
	got, err := membershipreads.Statements(writeTree(t, map[string]string{"internal/api/o.go": src}), membershipreads.GoAPIScopes)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range got {
		if s.Op != "SELECT" || s.Table != "organizations" {
			t.Errorf("unexpected row %q", s.Row())
		}
	}
}
