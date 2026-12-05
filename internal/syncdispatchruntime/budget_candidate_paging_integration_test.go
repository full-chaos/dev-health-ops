//go:build integration

package syncdispatchruntime

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/providerfamilycontract"
)

// statementRowsTx records the rows of every sync_run_units read, paged or not.
type statementRowsTx struct {
	pgx.Tx
	statements *[]int
}

func (tx statementRowsTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := tx.Tx.Query(ctx, sql, args...)
	if err != nil || !strings.Contains(sql, "FROM public.sync_run_units") {
		return rows, err
	}
	return &countingRows{Rows: rows, pages: tx.statements}, nil
}

func pagingFixtureID(index int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", index+1)
}

func pagingTimestamp(at *time.Time) pgtype.Timestamptz {
	if at == nil {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: *at, Valid: true}
}

// seedPagingUnits inserts the fixtures: the first through insertCandidateUnit, which creates the run, integration and
// source rows, and the rest in one statement on the same parents.
func seedPagingUnits(t *testing.T, ctx context.Context, pool *pgxpool.Pool, fixtures []candidateUnitFixture) {
	t.Helper()
	if len(fixtures) == 0 {
		return
	}
	insertCandidateUnit(t, ctx, pool, fixtures[0])
	rest := fixtures[1:]
	if len(rest) == 0 {
		return
	}
	ids := make([]string, len(rest))
	statuses := make([]string, len(rest))
	datasets := make([]string, len(rest))
	results := make([]string, len(rest))
	updatedAt := make([]pgtype.Timestamptz, len(rest))
	availableAt := make([]pgtype.Timestamptz, len(rest))
	firstDeferred := make([]pgtype.Timestamptz, len(rest))
	firstBlocked := make([]pgtype.Timestamptz, len(rest))
	for index, fixture := range rest {
		ids[index], statuses[index], datasets[index], results[index] = fixture.id, fixture.status, "commits", "{}"
		if fixture.datasetKey != "" {
			datasets[index] = fixture.datasetKey
		}
		if fixture.resultJSON != "" {
			results[index] = fixture.resultJSON
		}
		updated := fixture.updatedAt
		updatedAt[index] = pagingTimestamp(&updated)
		availableAt[index] = pagingTimestamp(fixture.availableAt)
		firstDeferred[index] = pagingTimestamp(fixture.budgetFirstDefAt)
		firstBlocked[index] = pagingTimestamp(fixture.firstBlockedAt)
	}
	_, err := pool.Exec(ctx, `
INSERT INTO sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class,
	mode, status, attempts, result, created_at, updated_at, available_at, budget_first_deferred_at, first_blocked_at)
SELECT unit.id::uuid, 'org-1', $1::uuid, $2::uuid, $3::uuid, 'github', unit.dataset_key, 'rest_core',
	'incremental', unit.status, 0, unit.result::json, now(), unit.updated_at, unit.available_at, unit.first_deferred,
	unit.first_blocked
FROM unnest($4::text[], $5::text[], $6::text[], $7::text[], $8::timestamptz[], $9::timestamptz[], $10::timestamptz[],
	$11::timestamptz[]) AS unit(id, status, dataset_key, result, updated_at, available_at, first_deferred, first_blocked)`,
		budgetCandidatesRunID, "00000000-0000-4000-8000-000000000010", "00000000-0000-4000-8000-000000000011",
		ids, statuses, datasets, results, updatedAt, availableAt, firstDeferred, firstBlocked)
	if err != nil {
		t.Fatal(err)
	}
}

// assertStatementsAtMostAPage fails unless every statement returned at most one page and together they read n rows.
func assertStatementsAtMostAPage(t *testing.T, statements []int, n int) {
	t.Helper()
	total := 0
	for _, rows := range statements {
		if rows > unitPageSize {
			t.Fatalf("a statement returned %d rows, want at most %d (statements %v)", rows, unitPageSize, statements)
		}
		total += rows
	}
	if total != n {
		t.Fatalf("the statements read %d rows, want %d (statements %v)", total, n, statements)
	}
}

// beginPagingTx opens a transaction; the caller defers rollbackPagingTx inside the pool callback, so a failed cell
// releases the connection before withBudgetCandidatesPool closes the pool (pool.Close waits for every connection).
func beginPagingTx(t *testing.T, ctx context.Context, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func rollbackPagingTx(tx pgx.Tx) {
	if tx != nil {
		_ = tx.Rollback(context.Background())
	}
}

// More dispatch candidates than one page: no statement returns more than a page, and every candidate comes back once,
// in id order.
func TestDispatchCandidateUnitsReadsAtMostAPagePerStatementOverPostgres(t *testing.T) {
	withBudgetCandidatesPool(t, func(ctx context.Context, pool *pgxpool.Pool) {
		now := pgNow()
		n := unitPageSize + 1
		fixtures := make([]candidateUnitFixture, n)
		for index := range fixtures {
			fixtures[index] = candidateUnitFixture{id: pagingFixtureID(index), status: syncRunUnitStatusPlanned, updatedAt: now}
		}
		seedPagingUnits(t, ctx, pool, fixtures)
		var statements []int
		opened := beginPagingTx(t, ctx, pool)
		defer rollbackPagingTx(opened)
		tx := statementRowsTx{Tx: opened, statements: &statements}
		units, err := dispatchCandidateUnits(ctx, tx, budgetCandidatesRunID, nil, now)
		if err != nil {
			t.Fatal(err)
		}
		assertStatementsAtMostAPage(t, statements, n)
		if len(units) != n {
			t.Fatalf("%d candidates, want %d", len(units), n)
		}
		for index, unit := range units {
			if unit.id != pagingFixtureID(index) {
				t.Fatalf("candidate %d = %s, want %s", index, unit.id, pagingFixtureID(index))
			}
		}
	})
}

// More candidates than one page with invalid claims at both page edges: no statement returns more than a page, and
// every invalid claim is found once, in id order.
func TestInvalidClaimsAmongDispatchCandidatesReadsAtMostAPagePerStatementOverPostgres(t *testing.T) {
	withBudgetCandidatesPool(t, func(ctx context.Context, pool *pgxpool.Pool) {
		now := pgNow()
		n := unitPageSize + 1
		invalidOrdinals := []int{0, unitPageSize - 1, unitPageSize}
		fixtures := make([]candidateUnitFixture, n)
		for index := range fixtures {
			fixtures[index] = candidateUnitFixture{id: pagingFixtureID(index), status: syncRunUnitStatusPlanned, updatedAt: now}
		}
		for _, ordinal := range invalidOrdinals {
			fixtures[ordinal].datasetKey = "pr-reviews"
		}
		seedPagingUnits(t, ctx, pool, fixtures)
		var statements []int
		opened := beginPagingTx(t, ctx, pool)
		defer rollbackPagingTx(opened)
		tx := statementRowsTx{Tx: opened, statements: &statements}
		invalid, err := invalidClaimsAmongDispatchCandidates(ctx, tx, budgetCandidatesRunID, now)
		if err != nil {
			t.Fatal(err)
		}
		assertStatementsAtMostAPage(t, statements, n)
		if len(invalid) != len(invalidOrdinals) {
			t.Fatalf("%d invalid claims, want %d", len(invalid), len(invalidOrdinals))
		}
		for index, ordinal := range invalidOrdinals {
			if invalid[index].unit.id != pagingFixtureID(ordinal) {
				t.Fatalf("invalid claim %d = %s, want %s", index, invalid[index].unit.id, pagingFixtureID(ordinal))
			}
		}
	})
}

// More budget-deferred units than one page: no statement returns more than a page, and the pick keeps the
// configured count.
func TestSurplusRetryCandidatesReadsAtMostAPagePerStatementOverPostgres(t *testing.T) {
	t.Setenv("SYNC_BUDGET_SURPLUS_MAX_CANDIDATES", "")
	withBudgetCandidatesPool(t, func(ctx context.Context, pool *pgxpool.Pool) {
		now := pgNow()
		future := now.Add(time.Hour)
		n := unitPageSize + 1
		fixtures := make([]candidateUnitFixture, n)
		for index := range fixtures {
			first := now.Add(-time.Duration(index%7) * time.Hour)
			fixtures[index] = candidateUnitFixture{id: pagingFixtureID(index), status: syncRunUnitStatusRetrying, updatedAt: now}
			fixtures[index].availableAt = &future
			fixtures[index].budgetFirstDefAt = &first
			fixtures[index].resultJSON = `{"error_category":"budget_deferred"}`
		}
		seedPagingUnits(t, ctx, pool, fixtures)
		var statements []int
		opened := beginPagingTx(t, ctx, pool)
		defer rollbackPagingTx(opened)
		tx := statementRowsTx{Tx: opened, statements: &statements}
		headroom := map[dispatchBucket]int{{orgID: "org-1", provider: "github", costClass: "rest_core"}: 1}
		picked, err := surplusRetryCandidates(ctx, tx, nil, budgetCandidatesRunID, nil, headroom, now)
		if err != nil {
			t.Fatal(err)
		}
		assertStatementsAtMostAPage(t, statements, n)
		if len(picked) != budgetSurplusMaxCandidates() {
			t.Fatalf("picked %d, want %d", len(picked), budgetSurplusMaxCandidates())
		}
	})
}

const unpagedDispatchCandidatesSQL = `
SELECT` + budgetUnitSelectColumns + `
FROM public.sync_run_units
WHERE sync_run_id = $1::uuid
  AND (
        status = $2
     OR (status = $3 AND available_at IS NOT NULL AND available_at <= $4)
     OR (status = $5 AND updated_at <= $6)
      )
ORDER BY id`

const unpagedSurplusSQL = `
SELECT` + budgetUnitSelectColumns + `
FROM public.sync_run_units
WHERE sync_run_id = $1::uuid AND status = $2 AND available_at IS NOT NULL AND available_at > $3
ORDER BY id`

// unpagedUnits is one statement of the reads as they were before paging, scanned row by row.
func unpagedUnits(t *testing.T, ctx context.Context, tx pgx.Tx, sql string, args ...any) []budgetUnit {
	t.Helper()
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var units []budgetUnit
	for rows.Next() {
		unit, err := scanBudgetUnit(rows, budgetCandidatesRunID)
		if err != nil {
			t.Fatal(err)
		}
		units = append(units, unit)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return units
}

func withoutIgnored(units []budgetUnit, ignored map[string]bool) []budgetUnit {
	var kept []budgetUnit
	for _, unit := range units {
		if !ignored[unit.id] {
			kept = append(kept, unit)
		}
	}
	return kept
}

func assertSameBudgetUnits(t *testing.T, label string, got, want []budgetUnit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d units, want %d", label, len(got), len(want))
	}
	for index := range want {
		if !reflect.DeepEqual(got[index], want[index]) {
			t.Fatalf("%s: unit %d = %+v, want %+v", label, index, got[index], want[index])
		}
	}
}

// pagingEqualityFixtures mixes every candidate status with units that are not candidates, budget-deferred units with
// ties and missing timestamps, and invalid claims.
func pagingEqualityFixtures(n int, now time.Time) []candidateUnitFixture {
	past := now.Add(-time.Hour)
	future := now.Add(time.Hour)
	stale := staleDispatchCutoff(now).Add(-time.Minute)
	fixtures := make([]candidateUnitFixture, n)
	for index := range fixtures {
		fixture := candidateUnitFixture{id: pagingFixtureID(index), updatedAt: now}
		switch index % 5 {
		case 0:
			fixture.status = syncRunUnitStatusPlanned
		case 1:
			fixture.status, fixture.availableAt = syncRunUnitStatusRetrying, &past
		case 2:
			fixture.status, fixture.availableAt = syncRunUnitStatusRetrying, &future
			fixture.resultJSON = `{"error_category":"budget_deferred"}`
			if index%13 != 2 {
				first := now.Add(-time.Duration(index%7) * time.Hour)
				fixture.budgetFirstDefAt = &first
			}
			if index%4 == 0 {
				blocked := now.Add(-time.Duration(index%3) * time.Minute)
				fixture.firstBlockedAt = &blocked
			}
		case 3:
			fixture.status, fixture.updatedAt = syncRunUnitStatusDispatching, stale
		default:
			fixture.status = syncRunUnitStatusRunning
		}
		if index%97 == 5 {
			fixture.datasetKey = "pr-reviews"
		}
		fixtures[index] = fixture
	}
	return fixtures
}

// The paged reads give the same candidates, invalid claims and surplus pick as the one-statement reads, for N in
// {0, K, K+1, 10K+7}.
func TestPagedBudgetReadsEqualTheUnpagedFormOverPostgres(t *testing.T) {
	t.Setenv("SYNC_BUDGET_SURPLUS_MAX_CANDIDATES", "")
	withBudgetCandidatesPool(t, func(ctx context.Context, pool *pgxpool.Pool) {
		var tx pgx.Tx
		defer func() { rollbackPagingTx(tx) }()
		for _, n := range []int{0, unitPageSize, unitPageSize + 1, 10*unitPageSize + 7} {
			_, err := pool.Exec(ctx, `DELETE FROM sync_run_units WHERE sync_run_id = $1::uuid`, budgetCandidatesRunID)
			if err != nil {
				t.Fatal(err)
			}
			now := pgNow()
			seedPagingUnits(t, ctx, pool, pagingEqualityFixtures(n, now))
			tx = beginPagingTx(t, ctx, pool)
			label := fmt.Sprintf("N=%d", n)
			ignored := map[string]bool{}
			for index := 0; index < n; index += 11 {
				ignored[pagingFixtureID(index)] = true
			}
			candidates := unpagedUnits(t, ctx, tx, unpagedDispatchCandidatesSQL, budgetCandidatesRunID, syncRunUnitStatusPlanned,
				syncRunUnitStatusRetrying, now, syncRunUnitStatusDispatching, staleDispatchCutoff(now))
			for _, ignore := range []map[string]bool{nil, ignored} {
				got, err := dispatchCandidateUnits(ctx, tx, budgetCandidatesRunID, ignore, now)
				if err != nil {
					t.Fatal(err)
				}
				assertSameBudgetUnits(t, label+" candidates", got, withoutIgnored(candidates, ignore))
			}

			var wantInvalid []string
			for _, unit := range candidates {
				err := providerfamilycontract.ValidateClaim(unit.provider, unit.datasetKey, unit.processorFlags, true)
				if err != nil {
					wantInvalid = append(wantInvalid, unit.id+"|"+unit.status+"|"+invalidClaimReason(unit.provider, unit.datasetKey, err))
				}
			}
			if n > unitPageSize && len(wantInvalid) == 0 {
				t.Fatalf("%s: no invalid claim seeded", label)
			}
			invalid, err := invalidClaimsAmongDispatchCandidates(ctx, tx, budgetCandidatesRunID, now)
			if err != nil {
				t.Fatal(err)
			}
			gotInvalid := make([]string, len(invalid))
			for index, entry := range invalid {
				gotInvalid[index] = entry.unit.id + "|" + entry.unit.status + "|" + entry.reason
			}
			if !reflect.DeepEqual(gotInvalid, wantInvalid) && (len(gotInvalid) != 0 || len(wantInvalid) != 0) {
				t.Fatalf("%s: invalid claims %v, want %v", label, gotInvalid, wantInvalid)
			}

			var deferred []budgetUnit
			future := unpagedUnits(t, ctx, tx, unpagedSurplusSQL, budgetCandidatesRunID, syncRunUnitStatusRetrying, now)
			for _, unit := range withoutIgnored(future, ignored) {
				if unit.lastErrorCategory() == budgetDeferredCategory {
					deferred = append(deferred, unit)
				}
			}
			sort.SliceStable(deferred, func(i, j int) bool {
				firstDeferredI, firstBlockedI, idI := surplusRetryOrder(deferred[i])
				firstDeferredJ, firstBlockedJ, idJ := surplusRetryOrder(deferred[j])
				if !firstDeferredI.Equal(firstDeferredJ) {
					return firstDeferredI.Before(firstDeferredJ)
				}
				if !firstBlockedI.Equal(firstBlockedJ) {
					return firstBlockedI.Before(firstBlockedJ)
				}
				return idI < idJ
			})
			if limit := budgetSurplusMaxCandidates(); len(deferred) > limit {
				deferred = deferred[:limit]
			}
			headroom := map[dispatchBucket]int{{orgID: "org-1", provider: "github", costClass: "rest_core"}: 1}
			picked, err := surplusRetryCandidates(ctx, tx, nil, budgetCandidatesRunID, ignored, headroom, now)
			if err != nil {
				t.Fatal(err)
			}
			assertSameBudgetUnits(t, label+" surplus", picked, deferred)
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}
	})
}
