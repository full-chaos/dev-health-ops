//go:build integration

package pgmigrate_test

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CHAOS-14922: the removal of the 2 ask_dev override rows that revision 0171 copied (census/remove_copied_ask_dev_overrides.sql)
// runs here on synthetic rows after the real 0171, with the target text filled the way the run card fills it. Fixtures: 2
// copied orgs, an org with an expired agent_context_runtime row, an org with both keys before the copy, and an admin ask_dev
// grant after the copy (both ask_dev rows must stay). The cell shows each gate firing, each refusal leaving every row as it was,
// each planted fault moving the outcome, and the real run removing exactly the 2 copies. Every proof line is logged.

// rolledBack runs sql in a read-write transaction, counts the ask_dev override rows inside it and rolls back.
func (f *grantFixture) rolledBack(sql string) (int, error) {
	ctx := context.Background()
	tx, err := f.conn.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, sql); err != nil {
		return 0, err
	}
	var n int
	err = tx.QueryRow(ctx, `SELECT count(*) FROM public.org_feature_overrides o JOIN public.feature_flags fl ON fl.id = o.feature_id WHERE fl.key = 'ask_dev'`).Scan(&n)
	return n, err
}

func TestRemoveCopiedAskDevOverridesProofs(t *testing.T) {
	f := newGrantFixture(t)
	statements := removalStatements(t)
	var proof []string
	record := func(format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		proof = append(proof, line)
		t.Log("PROOF " + line)
	}

	copyA := f.seed(t, grantOrg{slug: "rm-copy-a", legacy: "on"})
	copyB := f.seed(t, grantOrg{slug: "rm-copy-b", legacy: "on"})
	f.seed(t, grantOrg{slug: "rm-legacy-expired", legacy: "expired-on"})
	both := f.seed(t, grantOrg{slug: "rm-both-keys", legacy: "on", ask: "on"})
	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	f.requireHead(t)
	admin := f.seed(t, grantOrg{slug: "rm-admin-ask", ask: "on"})

	stamp := func(org uuid.UUID) string {
		return f.utcSecond(t, "SELECT o.created_at FROM public.org_feature_overrides o JOIN public.feature_flags fl ON fl.id = o.feature_id WHERE fl.key = $1 AND o.org_id = $2", askKey, org)
	}
	target := fmt.Sprintf("target(org8, stamp) AS MATERIALIZED (VALUES ('%s', '%s'), ('%s', '%s')),", copyA.String()[:8], stamp(copyA), copyB.String()[:8], stamp(copyB))
	filled := map[string]string{}
	for _, name := range removalNames {
		text := statements[name]
		if name != "stmt0" && strings.Count(text, removalSyntheticTarget) != 1 {
			t.Fatalf("%s holds the synthetic target %d times, want once", name, strings.Count(text, removalSyntheticTarget))
		}
		filled[name] = strings.Replace(text, removalSyntheticTarget, target, 1)
	}
	writeSection := func(stmt2 string) string { return "BEGIN;\n" + stmt2 + "\n" + filled["stmt3"] + "\nCOMMIT;" }
	countRows := func(key string) int {
		var n int
		if err := f.conn.QueryRow(context.Background(), "SELECT count(*) FROM public.org_feature_overrides o JOIN public.feature_flags fl ON fl.id = o.feature_id WHERE ($1 = '' OR fl.key = $1)", key).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	rowsBefore, askBefore := countRows(""), countRows(askKey)

	// PRE prints exactly the target state.
	pre0, err := f.formLines(filled["stmt0"])
	if err != nil || !slices.Equal(pre0, []string{"G0|cost_gate_ok=0"}) {
		t.Fatalf("stmt0: %v %v", pre0, err)
	}
	pre1, err := f.formLines(filled["stmt1"])
	wantPre := []string{"P|orgs_by_prefix=2|copy_rows=2|legacy_active_enabled=2", fmt.Sprintf("N|ofo_rows=%d|ask_rows_total=%d", rowsBefore, askBefore)}
	if err != nil || !slices.Equal(pre1, wantPre) {
		t.Fatalf("stmt1: %v %v, want %v", pre1, err, wantPre)
	}
	record("PRE: %s / %s", pre1[0], pre1[1])

	// Each gate fires with its cap set to 0.
	for _, name := range removalNames {
		wantText := "STOP-COST-GATE " + name + " bytes="
		_, err := f.formLines(strings.ReplaceAll(filled[name], censusCap, "0"))
		if err == nil || !strings.Contains(err.Error(), wantText) {
			t.Fatalf("%s with cap 0: error %v, want %s", name, err, wantText)
		}
		record("gate %s fires with cap 0 (%s)", name, wantText)
	}

	// A copy row that a later write changed is not a copy: PRE stops, the write refuses, nothing changes.
	moveAsk := func(org uuid.UUID, set string) {
		f.exec(t, `UPDATE public.org_feature_overrides a SET updated_at = `+set+`
FROM public.feature_flags fa, public.org_feature_overrides l, public.feature_flags fl
WHERE fa.id = a.feature_id AND fa.key = $1 AND a.org_id = $2 AND l.org_id = a.org_id AND fl.id = l.feature_id AND fl.key = $3`, askKey, org, legacyKey)
	}
	moveAsk(copyA, "l.updated_at + interval '1 minute'")
	before := f.snapshot(t)
	if _, err := f.formLines(filled["stmt1"]); err == nil || !strings.Contains(err.Error(), "STOP-PRE orgs_by_prefix=2 copy_rows=1") {
		t.Fatalf("PRE over a touched copy: %v", err)
	}
	if _, err := f.conn.Exec(context.Background(), writeSection(filled["stmt2"])); err == nil || !strings.Contains(err.Error(), "STOP-REMOVAL-SELECT rows=1") {
		t.Fatalf("the write over a touched copy: %v", err)
	}
	_, _ = f.conn.Exec(context.Background(), "ROLLBACK")
	if got := f.snapshot(t); got != before {
		t.Fatal("the refused write changed rows")
	}
	record("a copy row changed later: PRE stops (STOP-PRE copy_rows=1), the write refuses (STOP-REMOVAL-SELECT rows=1), every row as it was")
	markerFrom := "AND a.updated_at = l.updated_at AND a.created_by"
	if !strings.Contains(filled["stmt2"], markerFrom) {
		t.Fatalf("the write holds no %q", markerFrom)
	}
	if left, err := f.rolledBack(strings.Replace(filled["stmt2"], markerFrom, "AND a.created_by", 1)); err != nil || left != askBefore-2 {
		t.Fatalf("plant drop the marker: left %d, err %v; want it to delete the changed row too (%d left)", left, err, askBefore-2)
	}
	record("plant \"drop the marker\" (updated_at match) deletes the changed row too (rolled back)")
	moveAsk(copyA, "l.updated_at")

	// A widened key selects 4 rows: the write refuses and rolls back; without the count check it deletes the admin row.
	wide := regexp.MustCompile(`(?s)sel AS MATERIALIZED \(.*?\)\),\n(\s*)leg AS`).ReplaceAllString(filled["stmt2"], "sel AS MATERIALIZED (SELECT a.id, a.org_id FROM ov a WHERE a.key = 'ask_dev'),\n${1}leg AS")
	if wide == filled["stmt2"] {
		t.Fatal("the widen plant did not apply")
	}
	before = f.snapshot(t)
	if _, err := f.conn.Exec(context.Background(), writeSection(wide)); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("STOP-REMOVAL-SELECT rows=%d", askBefore)) {
		t.Fatalf("plant widen the key: %v", err)
	}
	_, _ = f.conn.Exec(context.Background(), "ROLLBACK")
	if got := f.snapshot(t); got != before {
		t.Fatal("the widened write changed rows")
	}
	record("plant \"widen the key\" selects %d rows (the admin and both-keys rows too): STOP-REMOVAL-SELECT, ROLLBACK, every row as it was", askBefore)
	noCheck := regexp.MustCompile(`(?s)\n\s*IF coalesce\(array_length\(ids, 1\), 0\) <> 2 THEN.*?END IF;`).ReplaceAllString(wide, "")
	noCheck = regexp.MustCompile(`(?s)\n\s*IF gone IS DISTINCT FROM ids THEN.*?END IF;`).ReplaceAllString(noCheck, "")
	if left, err := f.rolledBack(noCheck); err != nil || left != 0 {
		t.Fatalf("plant drop the rowcount check: left %d, err %v; want every ask_dev row gone", left, err)
	}
	record("plant \"drop the rowcount check\" with a widened key deletes all %d ask_dev rows (rolled back)", askBefore)

	// The real run: the whole file, as the card runs it.
	whole := removalText(t)
	whole = strings.ReplaceAll(whole, removalSyntheticTarget, target)
	if _, err := f.conn.Exec(context.Background(), whole); err != nil {
		t.Fatalf("the removal: %v", err)
	}
	post, err := f.formLines(filled["stmt4"])
	wantPost := []string{"Q|copy_rows=0|target_ask_rows=0|target_legacy_active_enabled=2", fmt.Sprintf("N|ofo_rows=%d|ask_rows_total=%d", rowsBefore-2, askBefore-2)}
	if err != nil || !slices.Equal(post, wantPost) {
		t.Fatalf("POST: %v %v, want %v", post, err, wantPost)
	}
	for _, keep := range []uuid.UUID{admin, both} {
		if f.overrideRows(t, keep, askKey) == "" {
			t.Errorf("the ask_dev row of %s was removed", keep)
		}
	}
	for _, keep := range []uuid.UUID{copyA, copyB, both} {
		if f.overrideRows(t, keep, legacyKey) == "" {
			t.Errorf("the agent_context_runtime row of %s was removed", keep)
		}
	}
	record("real run: POST %s / %s; ofo_rows and ask_rows_total each fell by exactly 2; admin and both-keys ask_dev rows and every agent_context_runtime row stay", post[0], post[1])
	if _, err := f.formLines(filled["stmt1"]); err == nil || !strings.Contains(err.Error(), "STOP-PRE orgs_by_prefix=2 copy_rows=0") {
		t.Fatalf("PRE after the removal: %v", err)
	}
	record("a second run stops at PRE (STOP-PRE copy_rows=0): the write cannot run twice")

	expected := []string{"PRE: P|", "a copy row changed later", "plant \"drop the marker\"", "plant \"widen the key\"", "plant \"drop the rowcount check\"", "real run: POST", "a second run stops"}
	for _, name := range removalNames {
		expected = append(expected, "gate "+name+" fires")
	}
	for _, want := range expected {
		if !slices.ContainsFunc(proof, func(line string) bool { return strings.Contains(line, want) }) {
			t.Errorf("proof line %q is missing", want)
		}
	}
}
