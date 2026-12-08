package syncdispatchruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/providerfamilycontract"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime/synclog"
)

const pagingRunID = "00000000-0000-4000-8000-0000000002b0"

func budgetPagingSizes() []int {
	return []int{0, unitPageSize, unitPageSize + 1, 10*unitPageSize + 7}
}

func pagingNow() time.Time {
	return time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
}

func pagingHeadroom() map[dispatchBucket]int {
	return map[dispatchBucket]int{{orgID: "org-1", provider: "github", costClass: "rest_core"}: 1}
}

// pagedFakeTx answers every sync_run_units read from one id-ordered table the way Postgres answers a keyset page: the
// rows after the "id > $n" argument, at most the "LIMIT $n" argument, and every row when the statement has neither.
// It does not evaluate the WHERE clause, so a test loads only the rows its read selects. It records the rows of each
// statement.
type pagedFakeTx struct {
	pgx.Tx
	table      []budgetUnit
	statements *[]int
}

func (tx pagedFakeTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !strings.Contains(sql, "FROM public.sync_run_units") {
		return nil, fmt.Errorf("unexpected statement: %s", sql)
	}
	limit := len(tx.table)
	if match := regexp.MustCompile(`LIMIT \$(\d+)`).FindStringSubmatch(sql); match != nil {
		value, err := pagingArg(args, match[1])
		if err != nil {
			return nil, err
		}
		switch typed := value.(type) {
		case int:
			limit = typed
		case int64:
			limit = int(typed)
		default:
			return nil, fmt.Errorf("LIMIT argument of type %T", value)
		}
	}
	after := ""
	if match := regexp.MustCompile(`\bid > \$(\d+)`).FindStringSubmatch(sql); match != nil {
		value, err := pagingArg(args, match[1])
		if err != nil {
			return nil, err
		}
		id, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("keyset argument of type %T", value)
		}
		after = id
	}
	var rows [][]any
	for _, unit := range tx.table {
		if len(rows) == limit {
			break
		}
		if after != "" && unit.id <= after {
			continue
		}
		rows = append(rows, budgetUnitRow(unit))
	}
	*tx.statements = append(*tx.statements, len(rows))
	return &fakeBudgetRows{rows: rows, next: -1}, nil
}

func pagingArg(args []any, position string) (any, error) {
	index, err := strconv.Atoi(position)
	if err != nil || index < 1 || index > len(args) {
		return nil, fmt.Errorf("argument $%s of %d", position, len(args))
	}
	return args[index-1], nil
}

// fakeBudgetRows hands scanBudgetUnit one prepared row per Next, in budgetUnitSelectColumns order.
type fakeBudgetRows struct {
	pgx.Rows
	rows [][]any
	next int
}

func (rows *fakeBudgetRows) Next() bool {
	rows.next++
	return rows.next < len(rows.rows)
}

func (rows *fakeBudgetRows) Scan(dest ...any) error {
	row := rows.rows[rows.next]
	if len(dest) != len(row) {
		return fmt.Errorf("scan of %d columns, the row has %d", len(dest), len(row))
	}
	for index, target := range dest {
		value := reflect.ValueOf(target).Elem()
		if row[index] == nil {
			value.Set(reflect.Zero(value.Type()))
			continue
		}
		value.Set(reflect.ValueOf(row[index]))
	}
	return nil
}

func (rows *fakeBudgetRows) Err() error { return nil }

func (rows *fakeBudgetRows) Close() {}

// budgetUnitRow is unit as the columns of budgetUnitSelectColumns, in their order.
func budgetUnitRow(unit budgetUnit) []any {
	var result, flags []byte
	if unit.result != nil {
		result, _ = json.Marshal(unit.result)
	}
	if unit.processorFlags != nil {
		flags, _ = json.Marshal(unit.processorFlags)
	}
	return []any{
		unit.id, unit.orgID, unit.integrationID, unit.sourceID, unit.provider, unit.datasetKey, unit.costClass,
		unit.sinceAt, unit.beforeAt, unit.status, unit.availableAt, unit.updatedAt,
		unit.leaseOwner, unit.leaseExpiresAt, unit.lastHeartbeat,
		unit.rateLimitDeferrals, unit.rateLimitFirstSeenAt,
		unit.budgetDeferrals, unit.budgetFirstDeferredAt, unit.firstBlockedAt, result, flags,
	}
}

// pagingTable is n PLANNED units of one run in id order; shape, when set, changes unit index.
func pagingTable(n int, shape func(index int, unit *budgetUnit)) []budgetUnit {
	table := make([]budgetUnit, n)
	for index := range table {
		unit := budgetUnit{id: fmt.Sprintf("00000000-0000-4000-8000-%012d", index+1), orgID: "org-1", syncRunID: pagingRunID}
		unit.integrationID = "00000000-0000-4000-8000-000000000010"
		unit.sourceID = "00000000-0000-4000-8000-000000000011"
		unit.provider, unit.datasetKey, unit.costClass = "github", "commits", "rest_core"
		unit.status = syncRunUnitStatusPlanned
		unit.updatedAt = time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
		if shape != nil {
			shape(index, &unit)
		}
		table[index] = unit
	}
	return table
}

// unpagedBudgetUnits is the read before paging: one statement over the whole table, scanned row by row.
func unpagedBudgetUnits(t *testing.T, table []budgetUnit) []budgetUnit {
	t.Helper()
	rows := &fakeBudgetRows{next: -1}
	for _, unit := range table {
		rows.rows = append(rows.rows, budgetUnitRow(unit))
	}
	var units []budgetUnit
	for rows.Next() {
		unit, err := scanBudgetUnit(rows, pagingRunID)
		if err != nil {
			t.Fatal(err)
		}
		units = append(units, unit)
	}
	return units
}

// assertPageBound fails unless every statement returned at most one page and the statements read the n rows once.
func assertPageBound(t *testing.T, statements []int, n int) {
	t.Helper()
	total := 0
	for _, rows := range statements {
		if rows > unitPageSize {
			t.Fatalf("a statement returned %d rows, want at most %d (statements %v)", rows, unitPageSize, statements)
		}
		total += rows
	}
	if want := n/unitPageSize + 1; len(statements) != want || total != n {
		t.Fatalf("%d statements read %d rows, want %d statements reading %d rows", len(statements), total, want, n)
	}
}

func assertSameUnits(t *testing.T, got, want []budgetUnit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d units, want %d", len(got), len(want))
	}
	for index := range want {
		if !reflect.DeepEqual(got[index], want[index]) {
			t.Fatalf("unit %d = %+v, want %+v", index, got[index], want[index])
		}
	}
}

var pagingStatuses = []string{syncRunUnitStatusPlanned, syncRunUnitStatusRetrying, syncRunUnitStatusDispatching}

// Every dispatch candidate read returns at most one page, and the paged result equals the one-statement read, for N
// in {0, K, K+1, 10K+7}, also when a whole page is ignored.
func TestDispatchCandidateUnitsReadsAtMostAPagePerStatement(t *testing.T) {
	for _, n := range budgetPagingSizes() {
		for _, ignoreFirstPage := range []bool{false, true} {
			t.Run(fmt.Sprintf("N=%d/ignoreFirstPage=%v", n, ignoreFirstPage), func(t *testing.T) {
				table := pagingTable(n, func(index int, unit *budgetUnit) {
					unit.status = pagingStatuses[index%3]
					unit.result = map[string]any{"error_category": fmt.Sprintf("category-%d", index%4)}
				})
				ignored := map[string]bool{}
				for index, unit := range table {
					if (ignoreFirstPage && index < unitPageSize) || index%7 == 3 {
						ignored[unit.id] = true
					}
				}
				var want []budgetUnit
				for _, unit := range unpagedBudgetUnits(t, table) {
					if !ignored[unit.id] {
						want = append(want, unit)
					}
				}
				var statements []int
				tx := pagedFakeTx{table: table, statements: &statements}
				got, err := dispatchCandidateUnits(context.Background(), tx, pagingRunID, ignored, pagingNow())
				if err != nil {
					t.Fatal(err)
				}
				assertSameUnits(t, got, want)
				assertPageBound(t, statements, n)
			})
		}
	}
}

// invalidClaimKey is what terminalizeInvalidClaimUnits reads of an invalid claim.
func invalidClaimKey(entry invalidClaimUnit) string {
	unit := entry.unit
	fields := []string{unit.id, unit.syncRunID, unit.orgID, unit.provider, unit.costClass, unit.status, entry.reason}
	return strings.Join(fields, "|")
}

// The invalid-claim check reads at most one page per statement and finds the same invalid units, with the same
// reasons, as the one-statement read, for N in {0, K, K+1, 10K+7}.
func TestInvalidClaimsAmongDispatchCandidatesReadsAtMostAPagePerStatement(t *testing.T) {
	for _, n := range budgetPagingSizes() {
		t.Run(fmt.Sprintf("N=%d", n), func(t *testing.T) {
			table := pagingTable(n, func(index int, unit *budgetUnit) {
				unit.status = pagingStatuses[index%3]
				if index == 0 || index == unitPageSize-1 || index == unitPageSize || index == n-1 || index%97 == 5 {
					unit.datasetKey = "pr-reviews"
				}
			})
			var want []invalidClaimUnit
			for _, unit := range unpagedBudgetUnits(t, table) {
				err := providerfamilycontract.ValidateClaim(unit.provider, unit.datasetKey, unit.processorFlags, true)
				if err != nil {
					want = append(want, invalidClaimUnit{unit: unit, reason: invalidClaimReason(unit.provider, unit.datasetKey, err)})
				}
			}
			if n > 0 && len(want) == 0 {
				t.Fatal("the table has no invalid claim, so the cell proves nothing")
			}
			var statements []int
			tx := pagedFakeTx{table: table, statements: &statements}
			got, err := invalidClaimsAmongDispatchCandidates(context.Background(), tx, pagingRunID, pagingNow())
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) {
				t.Fatalf("%d invalid claims, want %d", len(got), len(want))
			}
			for index := range want {
				if invalidClaimKey(got[index]) != invalidClaimKey(want[index]) {
					t.Fatalf("invalid claim %d = %s, want %s", index, invalidClaimKey(got[index]), invalidClaimKey(want[index]))
				}
			}
			assertPageBound(t, statements, n)
		})
	}
}

// surplusPagingTable is n future-RETRYING units with ties and missing timestamps in the surplus order, and some whose
// last cause is not a budget deferral.
func surplusPagingTable(n int) []budgetUnit {
	base := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	future := pagingNow().Add(time.Hour)
	return pagingTable(n, func(index int, unit *budgetUnit) {
		unit.status = syncRunUnitStatusRetrying
		unit.availableAt = &future
		switch index % 5 {
		case 0:
		case 1:
			first := base.Add(time.Duration(index%11) * time.Hour)
			unit.budgetFirstDeferredAt = &first
		default:
			first := base.Add(time.Duration(index%3) * time.Hour)
			blocked := base.Add(time.Duration(index%4) * time.Minute)
			unit.budgetFirstDeferredAt = &first
			unit.firstBlockedAt = &blocked
		}
		category := budgetDeferredCategory
		if index%9 == 4 {
			category = "rate_limited"
		}
		unit.result = map[string]any{"error_category": category}
	})
}

// unpagedSurplusPick is the surplus pick before paging: every deferred unit of one statement, a stable full sort in
// the surplus order, then the first budgetSurplusMaxCandidates. It returns the pick and the deferred count.
func unpagedSurplusPick(t *testing.T, table []budgetUnit, ignored map[string]bool) ([]budgetUnit, int) {
	t.Helper()
	var deferred []budgetUnit
	for _, unit := range unpagedBudgetUnits(t, table) {
		if !ignored[unit.id] && unit.lastErrorCategory() == budgetDeferredCategory {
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
	count := len(deferred)
	if limit := budgetSurplusMaxCandidates(); count > limit {
		deferred = deferred[:limit]
	}
	return deferred, count
}

// assertSurplusCutLog fails unless the cut line is logged exactly when the deferred count passes the limit, with
// that count.
func assertSurplusCutLog(t *testing.T, logs string, deferred int) {
	t.Helper()
	cut := strings.Contains(logs, "budget_surplus_candidates_truncated")
	if limit := budgetSurplusMaxCandidates(); deferred <= limit {
		if cut {
			t.Fatalf("%d deferred units fit the limit %d, but the cut was logged: %s", deferred, limit, logs)
		}
		return
	}
	if !cut || !strings.Contains(logs, fmt.Sprintf(`"deferred_units":%d`, deferred)) {
		t.Fatalf("want the cut line with deferred_units %d, logs: %s", deferred, logs)
	}
}

// The surplus pick reads at most one page per statement, keeps the same first units of the surplus order, and logs
// the same deferred count when it cuts, as the one-statement read with its full sort, for N in {0, K, K+1, 10K+7}.
func TestSurplusRetryCandidatesReadsAtMostAPagePerStatement(t *testing.T) {
	t.Setenv("SYNC_BUDGET_SURPLUS_MAX_CANDIDATES", "")
	for _, n := range budgetPagingSizes() {
		t.Run(fmt.Sprintf("N=%d", n), func(t *testing.T) {
			table := surplusPagingTable(n)
			ignored := map[string]bool{}
			for index, unit := range table {
				if index%11 == 2 {
					ignored[unit.id] = true
				}
			}
			want, deferred := unpagedSurplusPick(t, table, ignored)
			var logs bytes.Buffer
			logger := synclog.New(slog.New(slog.NewJSONHandler(&logs, nil)))
			var statements []int
			tx := pagedFakeTx{table: table, statements: &statements}
			got, err := surplusRetryCandidates(context.Background(), tx, logger, pagingRunID, ignored, pagingHeadroom(), pagingNow())
			if err != nil {
				t.Fatal(err)
			}
			assertSameUnits(t, got, want)
			assertSurplusCutLog(t, logs.String(), deferred)
			assertPageBound(t, statements, n)
		})
	}
}

// The pick keeps the configured count, zero included, in the surplus order.
func TestSurplusRetryCandidatesKeepsTheConfiguredCountInTheSurplusOrder(t *testing.T) {
	for _, limit := range []string{"0", "3", "40"} {
		t.Run("limit="+limit, func(t *testing.T) {
			t.Setenv("SYNC_BUDGET_SURPLUS_MAX_CANDIDATES", limit)
			table := surplusPagingTable(unitPageSize + 1)
			want, deferred := unpagedSurplusPick(t, table, nil)
			var logs bytes.Buffer
			logger := synclog.New(slog.New(slog.NewJSONHandler(&logs, nil)))
			var statements []int
			tx := pagedFakeTx{table: table, statements: &statements}
			got, err := surplusRetryCandidates(context.Background(), tx, logger, pagingRunID, nil, pagingHeadroom(), pagingNow())
			if err != nil {
				t.Fatal(err)
			}
			assertSameUnits(t, got, want)
			assertSurplusCutLog(t, logs.String(), deferred)
		})
	}
}
