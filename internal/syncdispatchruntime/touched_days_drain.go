package syncdispatchruntime

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime/synclog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The drain of the pending touched days (CHAOS-8846).
//
// A post-sync fan-out starts a daily run for the PostSyncTouchedDaysPerFanout
// newest pending days and leaves the rest. Without the drain only a later
// fan-out takes them, so an organization with no later sync keeps them for
// ever. A drain pass takes the newest pending days too, in the order of the
// fan-out, so the derived rows grow back from today in one piece and never
// leave a hole between two filled ranges. Because a chain of passes goes on
// until nothing is pending, the old days are reached when no new touches
// arrive; the age of the oldest pending touch is exported for the case that
// they keep arriving.
//
// A pass is triggered by the dispatch of the nightly run of the organization
// (the floor: once a day, with or without a sync) and by the end of every
// daily run of the organization (the continuation). A chain of passes ends by
// itself: a pass that starts no run produces no run end.
//
// Design, delivery guarantees and limits:
// the retired docs archive (architecture/data-pipeline.md), "Drain of the pending
// touched days".

const (
	// TouchedDaysPerDrainPass is the number of days one pass starts a run
	// for. Each is a whole daily_metrics_runs pipeline, as in the fan-out.
	TouchedDaysPerDrainPass = PostSyncTouchedDaysPerFanout

	// touchedDrainInFlightWindow bounds how long a drain run that has not
	// ended holds back the next pass. The nightly trigger comes once in this
	// time, so a run that never ends delays the drain by one night and no
	// more; the blocked-run marker reports such a run.
	touchedDrainInFlightWindow = 24 * time.Hour

	// touchedDrainReturnRunLimit bounds the runs without a result whose keys
	// one pass returns. The read has no bound on the age of a run; a pass that
	// hits this bound logs an error and counts it, and the runs behind it are
	// reached when the keys of the returned ones were taken again. An
	// organization has none or a few such runs; the bound is the same number
	// as the bound of the pending days, for a backlog where every run fails.
	touchedDrainReturnRunLimit = postSyncTouchedPendingDayReadLimit

	// touchedDrainRetryAfter is how long after the newest run of a skipped
	// day the drain starts one more run for it. A skipped day therefore costs
	// one run in this time, and comes back without an operator when the cause
	// of its failures is gone.
	touchedDrainRetryAfter = 24 * time.Hour

	// TouchedDrainFailedRunsBeforeSkip is the number of newest runs of a day
	// that must all have ended without a result (failed, canceled, or not
	// ended in touchedDrainInFlightWindow) for the drain to stop starting
	// runs for it. The day stays pending and is reported. It is started again
	// touchedDrainRetryAfter after its newest run, and a run of any other
	// trigger that succeeds makes it startable at once.
	TouchedDrainFailedRunsBeforeSkip = 3

	// touchedDrainStopCheckRunLimit bounds the runs whose mark one pass checks.
	// The newest runs of the last touchedDrainInFlightWindow are checked; a pass
	// that hits the bound logs an error and counts it.
	touchedDrainStopCheckRunLimit = 200
)

// ErrTouchedTakeTimeUnwritten is returned by a writer that could not record the
// take time of its runs because the column is absent (a build that runs before
// its migration). The runs are committed without a take time.
var ErrTouchedTakeTimeUnwritten = errors.New("the take time of the runs was not recorded")

// ErrTouchedChecksUnwritten is returned by MarkRunsChecked when the column that
// records a check is absent (a build that runs before its migration). The runs
// are read again by the next pass.
var ErrTouchedChecksUnwritten = errors.New("the checks of the runs were not recorded")

// TouchedDaysDrainStore is the part of the touched-day record the drain
// reads and writes. Every failure is an error: an implementation never
// answers "no day".
type TouchedDaysDrainStore interface {
	Backlog(ctx context.Context, organizationID string, limit int) (TouchedDaysBacklog, error)
	PendingRepositories(ctx context.Context, organizationID string, days []time.Time, limitPerDay int) (map[string][]string, error)
	MarkDispatched(ctx context.Context, organizationID string, at time.Time, fullDays []time.Time, keys []TouchedDayKey) error
	// ReturnToPending makes the listed keys pending again that are not
	// pending, and returns the number of days it did that for.
	ReturnToPending(ctx context.Context, organizationID string, runs []TouchedRunKeys) (int, error)
	// DaysPendingSinceBeforeTake returns the days among the keys the runs list
	// that have a key still pending whose last touch is strictly before the
	// take time of the run that lists it. Such a key was touched before the
	// run read the pending days, so the mark of that run would have ended it:
	// the mark did not reach the record. A key touched at or after the take
	// time, or after the mark, is pending for a reason of its own and is not
	// counted. A run with no take time is not counted.
	DaysPendingSinceBeforeTake(ctx context.Context, organizationID string, runs []TouchedRunKeys) ([]time.Time, error)
}

// TouchedDaysDrainRuns is the daily-run state the drain reads and writes.
type TouchedDaysDrainRuns interface {
	// RepositoryLimit is the largest repository list one run accepts.
	RepositoryLimit() int
	// OwnedKeysOfRunsWithoutResult are the keys whose owner run ended without
	// a result. The owner of a key is the newest run of a fan-out or of the
	// drain that lists it; a run without a result is failed, canceled, or not
	// ended notEndedAfter after its creation. At most limit runs, newest
	// first; the flag says that more exist.
	OwnedKeysOfRunsWithoutResult(ctx context.Context, organizationID string, notEndedAfter time.Duration, limit int) ([]TouchedRunKeys, bool, error)
	// MarkingRunsToCheck are the runs whose mark the pass checks: the run
	// endedRunID when it is a run of a post-sync fan-out or of the drain
	// (whatever its take time), and the ended, not yet checked runs of those two
	// kinds created in the last window that have a take time. At most limit, newest first; the
	// flag says that more exist.
	MarkingRunsToCheck(ctx context.Context, organizationID, endedRunID string, window time.Duration, limit int) ([]TouchedRunKeys, bool, error)
	// MarkRunsChecked records that the pass checked the mark of the runs, so
	// no later pass reads them again. It returns ErrTouchedChecksUnwritten, and
	// writes nothing, when the database cannot hold it.
	MarkRunsChecked(ctx context.Context, organizationID string, runIDs []string) error
	// StampTakeTx records the take time on every run of the pass that has none.
	// It returns ErrTouchedTakeTimeUnwritten, and writes nothing, when the
	// database cannot hold it.
	StampTakeTx(ctx context.Context, tx pgx.Tx, organizationID, passID string, takenAt time.Time) error
	// DaysWithOnlyFailedRuns are the days among days (keys 2006-01-02) whose
	// newest threshold runs all ended without a result. The value is true
	// when the newest run of the day is older than retryAfter.
	DaysWithOnlyFailedRuns(ctx context.Context, organizationID string, days []time.Time, threshold int, notEndedAfter, retryAfter time.Duration) (map[string]bool, error)
	// RunsStateTx returns a value that is another one after any daily run of
	// the organization was created. A pass reads it before its first read
	// and again under its lock: the same value says that no run exists that
	// the reads of the pass did not see.
	RunsStateTx(ctx context.Context, tx pgx.Tx, organizationID string) (string, error)
	// InFlightTx counts the drain runs of the organization that are not
	// ended and were created at or after since.
	InFlightTx(ctx context.Context, tx pgx.Tx, organizationID string, since time.Time) (int, error)
	// StartTx starts the run of day for repositoryIDs under the generation of
	// the pass. It returns false, and starts nothing, when the run exists.
	StartTx(ctx context.Context, tx pgx.Tx, organizationID string, day time.Time, passID string, repositoryIDs []string) (bool, error)
}

// TouchedDaysDrain starts daily runs for the pending touched days of an
// organization, newest first.
type TouchedDaysDrain struct {
	pool     *pgxpool.Pool
	store    TouchedDaysDrainStore
	runs     TouchedDaysDrainRuns
	logger   *synclog.Logger
	observer jobruntime.TouchedDaysDrainObserver
	now      func() time.Time
	// testopsWindow is true for the drain of the testops window lane: its own
	// lock keys, a cap on the keys of a pass, its own counters and no
	// pending-age gauge.
	testopsWindow bool
	// repoDayBudget replaces PostSyncTestopsWindowRepoDaysPerFanout for the
	// window lane when above zero (SetRepoDayCap).
	repoDayBudget int
}

// NewTouchedDaysDrain builds the drain. Every collaborator but the logger is
// required.
func NewTouchedDaysDrain(
	pool *pgxpool.Pool, store TouchedDaysDrainStore, runs TouchedDaysDrainRuns, logger *synclog.Logger,
) (*TouchedDaysDrain, error) {
	if pool == nil || store == nil || runs == nil || runs.RepositoryLimit() < 1 {
		return nil, unavailable(stageDrainConstruct, nil)
	}
	if logger == nil {
		logger = synclog.Default()
	}
	return &TouchedDaysDrain{pool: pool, store: store, runs: runs, logger: logger, now: time.Now}, nil
}

// NewTestopsWindowDrain builds the drain of the testops window lane
// (CHAOS-14562): store and runs are the lane's (the window kinds of the
// record, the tw- generations of the runs). A pass runs under lock keys of its
// own, so it is serialized with the passes of its lane only, and takes at most
// PostSyncTestopsWindowRepoDaysPerFanout keys.
func NewTestopsWindowDrain(
	pool *pgxpool.Pool, store TouchedDaysDrainStore, runs TouchedDaysDrainRuns, logger *synclog.Logger,
) (*TouchedDaysDrain, error) {
	drain, err := NewTouchedDaysDrain(pool, store, runs, logger)
	if err != nil {
		return nil, err
	}
	drain.testopsWindow = true
	return drain, nil
}

// SetRepoDayCap replaces the cap on the keys of one pass of the testops window
// lane (PostSyncTestopsWindowRepoDaysPerFanout). It is for tests; n < 1 keeps
// the default.
func (drain *TouchedDaysDrain) SetRepoDayCap(n int) {
	if drain != nil {
		drain.repoDayBudget = n
	}
}

func (drain *TouchedDaysDrain) startLockNamespace() int {
	if drain.testopsWindow {
		return testopsWindowDrainLockNamespace
	}
	return touchedDrainLockNamespace
}

func (drain *TouchedDaysDrain) checkLockNamespace() int {
	if drain.testopsWindow {
		return testopsWindowCheckLockNamespace
	}
	return touchedCheckLockNamespace
}

// repoDayCap is the cap on the (day, repository) keys of one pass: none for the
// touched-day lane (its passes are bounded in days).
func (drain *TouchedDaysDrain) repoDayCap() int {
	if !drain.testopsWindow {
		return 0
	}
	if drain.repoDayBudget > 0 {
		return drain.repoDayBudget
	}
	return PostSyncTestopsWindowRepoDaysPerFanout
}

// SetObserver wires the optional counters and the pending-age gauge. A nil
// observer (the default) means a pass still logs its line.
func (drain *TouchedDaysDrain) SetObserver(observer jobruntime.TouchedDaysDrainObserver) {
	if drain != nil {
		drain.observer = observer
	}
}

// touchedDrainStart is one run a pass will start: a day and the pending
// repositories it takes of it.
type touchedDrainStart struct {
	day          time.Time
	repositories []string
	// split is true when the day has more pending repositories than the
	// list: the rest stays pending for a later pass.
	split bool
	// retry is true for a day whose newest runs all ended without a result
	// and whose newest run is older than touchedDrainRetryAfter.
	retry bool
}

// touchedDrainPass is what one pass did, for its report.
type touchedDrainPass struct {
	organizationID string
	passID         string
	returned       int
	// returnTruncated is true when more runs without a result own keys than
	// the pass read.
	returnTruncated bool
	backlog         TouchedDaysBacklog
	skipped         []time.Time
	starts          []touchedDrainStart
	started         []touchedDrainStart
	alreadyStarted  int
	inFlight        int
	// runsState is the state of the daily runs of the organization, read
	// before every other read of the pass.
	runsState string
	// runsChanged is true when a run of the organization was created between
	// the reads of the pass and its lock: the pass started nothing.
	runsChanged bool
	// triggerChecked is true when the run whose end triggered the pass was
	// among the runs whose mark the pass checked.
	triggerChecked bool
	// keysTaken and keysDeferred are, for a pass with a key cap, the keys it
	// chose and the keys of its eligible days that a cap left pending.
	keysTaken, keysDeferred int
}

// DrainTouchedDays runs one pass for the organization. passID names the
// trigger (the same trigger always gives the same passID), and with it the
// generation of the runs the pass starts.
//
// It returns nothing and fails nothing: every failure is one Error line and
// one counter, and leaves each day pending or its run started.
func (drain *TouchedDaysDrain) DrainTouchedDays(ctx context.Context, organizationID, passID string) {
	if drain == nil || ctx == nil || organizationID == "" || passID == "" {
		return
	}
	pass := &touchedDrainPass{organizationID: organizationID, passID: passID}
	// A cheap first look, outside the lock: while runs of an earlier pass are
	// not ended this trigger does nothing, and the end of each of those runs
	// is a trigger of its own.
	inFlight, runsState, err := drain.inFlight(ctx, organizationID)
	if err != nil {
		drain.fail(ctx, pass, "in_flight_read")
		return
	}
	pass.runsState = runsState
	if inFlight > 0 {
		drain.observe(jobruntime.TouchedDaysDrainInFlight, 1)
		return
	}
	if stopped, err := drain.markOfPassMissing(ctx, pass); err != nil {
		drain.fail(ctx, pass, "mark_read")
		return
	} else if stopped {
		return
	}
	if err := drain.returnFailedDays(ctx, pass); err != nil {
		drain.fail(ctx, pass, "return_failed_days")
		return
	}
	if err := drain.take(ctx, pass); err != nil {
		drain.fail(ctx, pass, "read")
		return
	}
	drain.observe(jobruntime.TouchedDaysDrainPasses, 1)
	if len(pass.starts) > 0 {
		if err := drain.start(ctx, pass); err != nil {
			drain.fail(ctx, pass, "start")
			return
		}
		drain.mark(ctx, pass)
	}
	drain.report(ctx, pass)
}

// inFlight reads the state of the daily runs of the organization and then
// counts its drain runs that are not ended, in a transaction of its own. The
// state is the first read of a pass: every later read of the pass sees at
// least the runs it stands for.
func (drain *TouchedDaysDrain) inFlight(ctx context.Context, organizationID string) (int, string, error) {
	tx, err := drain.pool.Begin(ctx)
	if err != nil {
		return 0, "", unavailable(stageDrainInFlightBeg, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	runsState, err := drain.runs.RunsStateTx(ctx, tx, organizationID)
	if err != nil {
		return 0, "", err
	}
	inFlight, err := drain.runs.InFlightTx(ctx, tx, organizationID, drain.now().UTC().Add(-touchedDrainInFlightWindow))
	return inFlight, runsState, err
}

// touchedDrainEndTrigger is the prefix of the passID of a pass that the end
// of a daily run triggered. The id of that run follows it.
const touchedDrainEndTrigger = "e:"

// markOfPassMissing stops the chain when the mark of a run that started before
// this pass did not reach the touched-day record.
//
// A chain goes on because the end of a run triggers the next pass. The runs of
// a fan-out or of a pass are committed before their mark, so a mark that fails
// leaves their days pending, and the next pass would start the same newest
// days again, for as long as the mark fails, and never reach an older day. The
// pass therefore checks the marks of the runs behind it, whatever the run
// whose end triggered it: the run itself and the ended runs of the last day
// that started keys (touchedDrainStopCheckRunLimit of them at most).
//
// A run records its take time with the run (daily_metrics_runs.touched_take_at,
// the ClickHouse time read before the pending days it was started for), and the
// mark stamps its keys one millisecond before it. A key of the run that is
// pending, and was last touched before the take time, is a key whose mark did
// not land: this is known, not inferred. A key touched at or after the take
// time was touched again while the run ran, which is normal after a sync with a
// wide window, and does not stop the chain. One case reads as a missing mark
// although the mark landed: a touch whose event time is before the take time
// but that became visible after the mark (the touch reads the clock, then
// inserts). The window is the insert latency of that touch, seconds for a wide
// window. It is a delay only: the key stays pending, and the nightly pass or
// the next fan-out starts runs again.
//
// A run with no take time (started by a build before the column) cannot be
// checked: it does not stop the chain, and the run whose end triggered the pass
// is counted and logged. The nightly pass (the floor of the drain) never stops:
// it is the one that starts runs again when a mark kept failing.
func (drain *TouchedDaysDrain) markOfPassMissing(ctx context.Context, pass *touchedDrainPass) (bool, error) {
	endedRunID, ok := strings.CutPrefix(pass.passID, touchedDrainEndTrigger)
	if !ok {
		return false, nil
	}
	// Two passes of one organization check the same unchecked runs. A clean
	// pass stamps them and a pass that stops must leave them unchecked, so the
	// read, the decision and the stamp of one pass run under a lock: the
	// second pass reads after the first one ended.
	lock, err := drain.pool.Begin(ctx)
	if err != nil {
		return false, unavailable(stageDrainCheckBegin, err)
	}
	defer func() { _ = lock.Rollback(ctx) }()
	if _, err := lock.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`,
		drain.checkLockNamespace(), pass.organizationID); err != nil {
		return false, unavailable(stageDrainCheckLock, err)
	}
	runs, truncated, err := drain.runs.MarkingRunsToCheck(
		ctx, pass.organizationID, endedRunID, touchedDrainInFlightWindow, touchedDrainStopCheckRunLimit)
	if err != nil {
		return false, err
	}
	if truncated {
		// An organization with more ended marking runs than the bound in a day
		// is a healthy state, not a fault: a warning and the counter say so.
		drain.logger.Warn(ctx, synclog.MsgTouchedDaysDrainFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel("stop_check_truncated")),
			synclog.Org(synclog.ParseID(pass.organizationID)), drain.passAttr(pass.passID))
		drain.observe(jobruntime.TouchedDaysDrainStopCheckTruncated, 1)
	}
	checkable := make([]TouchedRunKeys, 0, len(runs))
	for _, run := range runs {
		if run.RunID == endedRunID {
			pass.triggerChecked = true
		}
		if run.TakenAt.IsZero() {
			if run.RunID == endedRunID {
				drain.logger.Warn(ctx, synclog.MsgTouchedDaysDrainFailed,
					synclog.Text(synclog.KeyPhase, synclog.ParseLabel("take_time_absent")),
					synclog.Org(synclog.ParseID(pass.organizationID)), drain.passAttr(pass.passID))
				drain.observe(jobruntime.TouchedDaysDrainTakeTimeAbsent, 1)
			}
			continue
		}
		checkable = append(checkable, run)
	}
	if len(checkable) == 0 {
		return false, nil
	}
	days, err := drain.store.DaysPendingSinceBeforeTake(ctx, pass.organizationID, checkable)
	if err != nil {
		return false, err
	}
	if len(days) == 0 {
		checked := make([]string, 0, len(checkable))
		for _, run := range checkable {
			checked = append(checked, run.RunID)
		}
		switch err := drain.runs.MarkRunsChecked(ctx, pass.organizationID, checked); {
		case errors.Is(err, ErrTouchedChecksUnwritten):
			drain.logger.Warn(ctx, synclog.MsgTouchedDaysDrainFailed,
				synclog.Text(synclog.KeyPhase, synclog.ParseLabel("checked_column_absent")),
				synclog.Org(synclog.ParseID(pass.organizationID)), drain.passAttr(pass.passID))
			drain.observe(jobruntime.TouchedDaysDrainChecksUnwritten, 1)
			return false, nil
		case err != nil:
			return false, err
		}
		return false, nil
	}
	drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainFailed,
		synclog.Text(synclog.KeyPhase, synclog.ParseLabel("chain_stopped_mark_missing")),
		synclog.Org(synclog.ParseID(pass.organizationID)),
		drain.passAttr(pass.passID),
		synclog.Count(synclog.KeyDrainDaysNotMarked, len(days)),
		synclog.Flag(synclog.KeyDrainTriggerChecked, pass.triggerChecked),
	)
	drain.observe(jobruntime.TouchedDaysDrainChainStopped, 1)
	return true, nil
}

// returnFailedDays makes the keys pending again whose owner run ended without
// a result: it failed, it was canceled, or it is not ended after
// touchedDrainInFlightWindow. The keys were marked when the run started;
// without this step they would be lost.
//
// The run state names the keys (the list of the run, and "newest run that
// lists the key" for the owner) and the touched-day record is asked only
// which of them are not pending. No time of one is compared with a time of the
// other, so the two clocks can differ by any amount.
func (drain *TouchedDaysDrain) returnFailedDays(ctx context.Context, pass *touchedDrainPass) error {
	runs, truncated, err := drain.runs.OwnedKeysOfRunsWithoutResult(
		ctx, pass.organizationID, touchedDrainInFlightWindow, touchedDrainReturnRunLimit)
	if err != nil {
		return err
	}
	pass.returnTruncated = truncated
	if truncated {
		// Reported here and not with the pass line: a later step of the pass
		// can fail, and the runs behind the bound must have their line then
		// too.
		drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel("return_read_truncated")),
			synclog.Org(synclog.ParseID(pass.organizationID)), drain.passAttr(pass.passID))
		drain.observe(jobruntime.TouchedDaysDrainReturnReadTruncated, 1)
	}
	if len(runs) == 0 {
		return nil
	}
	returned, err := drain.store.ReturnToPending(ctx, pass.organizationID, runs)
	if err != nil {
		return err
	}
	pass.returned = returned
	return nil
}

// take reads the pending days, newest first, and chooses the runs of the pass.
// It holds no Postgres transaction while it talks to ClickHouse.
//
// A day whose newest runs all ended without a result gets no run: it would
// fail again, and its end would trigger the next pass, which would start it
// again. It stays pending, it is reported, and it never holds one of the
// slots. When its newest run is older than touchedDrainRetryAfter it gets one
// run: that run is then its newest, so the passes of the same chain skip the
// day again, whatever the end of the run.
//
// A day with more pending repositories than one run accepts is split: the pass
// takes as many as one run accepts and leaves the rest pending. The next pass
// has another generation, so it can start a run of the same day with the next
// repositories. A part of a day is a run of listed repositories, which is what
// the fan-out starts for every touched day: what such a run writes for a row
// that spans repositories (a work scope) is the rule of the work-item
// families, named in data-pipeline.md.
func (drain *TouchedDaysDrain) take(ctx context.Context, pass *touchedDrainPass) error {
	backlog, err := drain.store.Backlog(ctx, pass.organizationID, postSyncTouchedPendingDayReadLimit)
	if err != nil {
		return err
	}
	pass.backlog = backlog
	if len(backlog.Days) == 0 {
		return nil
	}
	onlyFailed, err := drain.runs.DaysWithOnlyFailedRuns(
		ctx, pass.organizationID, backlog.Days, TouchedDrainFailedRunsBeforeSkip,
		touchedDrainInFlightWindow, touchedDrainRetryAfter)
	if err != nil {
		return err
	}
	// The days that are not skipped come first, newest first, and the retries
	// of skipped days come after them, newest first: the retries share the
	// slots of the pass and only use the ones the other days leave. A retry
	// that failed again never holds the slots of an older healthy day.
	candidates := make([]time.Time, 0, len(backlog.Days))
	var retries []time.Time
	for _, day := range backlog.Days {
		if retryDue, failed := onlyFailed[day.UTC().Format("2006-01-02")]; failed {
			if !retryDue {
				pass.skipped = append(pass.skipped, day)
				continue
			}
			retries = append(retries, day)
			continue
		}
		candidates = append(candidates, day)
	}
	candidates = append(candidates, retries...)
	if drain.testopsWindow {
		// The window lane takes its eligible keys newest day first, a due
		// retry by its day like any other: its cap is on keys, and the newest
		// days are the ones the next recurrences read.
		sort.Slice(candidates, func(left, right int) bool { return candidates[left].After(candidates[right]) })
	}
	limit := drain.runs.RepositoryLimit()
	budget := drain.repoDayCap()
	remaining := budget
	spent := func() bool { return budget > 0 && remaining <= 0 }
	scanned := 0
	for scanned < len(candidates) && len(pass.starts) < TouchedDaysPerDrainPass && !spent() {
		end := min(scanned+TouchedDaysPerDrainPass, len(candidates))
		chunk := candidates[scanned:end]
		repositories, err := drain.store.PendingRepositories(ctx, pass.organizationID, chunk, limit+1)
		if err != nil {
			return err
		}
		for _, day := range chunk {
			if len(pass.starts) >= TouchedDaysPerDrainPass || spent() {
				break
			}
			scanned++
			identifiers := repositories[day.UTC().Format("2006-01-02")]
			if len(identifiers) == 0 {
				// A fan-out dispatched the day between the two reads.
				continue
			}
			key := day.UTC().Format("2006-01-02")
			start := touchedDrainStart{day: day, repositories: identifiers}
			start.retry = onlyFailed[key]
			if budget > 0 {
				taken := min(len(identifiers), limit, remaining)
				start.repositories, start.split = identifiers[:taken], taken < len(identifiers)
				remaining -= taken
				pass.keysTaken += taken
				pass.keysDeferred += max(backlog.Keys[key]-taken, 0)
			} else if len(identifiers) > limit {
				start.repositories, start.split = identifiers[:limit], true
			}
			pass.starts = append(pass.starts, start)
		}
	}
	if budget > 0 {
		// The eligible days the walk did not reach: every key of theirs is
		// deferred by a cap. Skipped days are not eligible and not counted.
		for _, day := range candidates[scanned:] {
			pass.keysDeferred += backlog.Keys[day.UTC().Format("2006-01-02")]
		}
	}
	return nil
}

// touchedDrainLockNamespace is the first key of the advisory lock of a pass.
// The second key is a hash of the organization id.
const touchedDrainLockNamespace = 8846

// touchedCheckLockNamespace is the first key of the advisory lock of a mark
// check; the second key is a hash of the organization id.
const touchedCheckLockNamespace = 8847

// testopsWindowDrainLockNamespace and testopsWindowCheckLockNamespace are the
// same two locks for the drain of the testops window lane.
const (
	testopsWindowDrainLockNamespace = 8848
	testopsWindowCheckLockNamespace = 8849
)

// start starts the runs of the pass in one transaction.
//
// The advisory lock puts two passes of one organization in sequence, and the
// count under the lock is what makes the second one start nothing: it sees the
// committed runs of the first, which hold the same days until they are marked.
//
// Everything the pass decided before the lock (the keys it returned, the days
// and repositories it chose, the days it skips or starts once more) was read
// from a state of the runs that can be old by now: another pass or a fan-out
// can have started a run since, and that run can have ended already, so the
// count of the runs in flight does not show it. The pass therefore reads the
// state of the runs again under the lock and starts nothing when it is not the
// one of its first read. The days stay pending, and the end of the run that
// changed the state triggers the next pass, which reads again. This is what
// keeps a skipped day at one more run in touchedDrainRetryAfter when two
// passes find it due at the same time.
//
// A fan-out does not take this lock: a run it commits after this check is not
// seen, and costs one more recompute of its days.
func (drain *TouchedDaysDrain) start(ctx context.Context, pass *touchedDrainPass) error {
	tx, err := drain.pool.Begin(ctx)
	if err != nil {
		return unavailable(stageDrainStartBegin, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`,
		drain.startLockNamespace(), pass.organizationID); err != nil {
		return unavailable(stageDrainStartLock, err)
	}
	inFlight, err := drain.runs.InFlightTx(
		ctx, tx, pass.organizationID, drain.now().UTC().Add(-touchedDrainInFlightWindow))
	if err != nil {
		return err
	}
	if inFlight > 0 {
		pass.inFlight = inFlight
		return tx.Commit(ctx)
	}
	runsState, err := drain.runs.RunsStateTx(ctx, tx, pass.organizationID)
	if err != nil {
		return err
	}
	if runsState != pass.runsState {
		pass.runsChanged = true
		return tx.Commit(ctx)
	}
	var started []touchedDrainStart
	alreadyStarted := 0
	for _, start := range pass.starts {
		created, err := drain.runs.StartTx(ctx, tx, pass.organizationID, start.day, pass.passID, start.repositories)
		if err != nil {
			return err
		}
		if !created {
			alreadyStarted++
			continue
		}
		started = append(started, start)
	}
	takeUnwritten := false
	if len(started) > 0 {
		// The take time goes in the transaction of the runs: a run never exists
		// without it, and the mark that follows is judged against it.
		switch err := drain.runs.StampTakeTx(ctx, tx, pass.organizationID, pass.passID, pass.backlog.TakenAt); {
		case errors.Is(err, ErrTouchedTakeTimeUnwritten):
			takeUnwritten = true
		case err != nil:
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return unavailable(stageDrainStartCommit, err)
	}
	pass.started, pass.alreadyStarted = started, alreadyStarted
	if takeUnwritten {
		drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel("take_time_unwritten")),
			synclog.Org(synclog.ParseID(pass.organizationID)), drain.passAttr(pass.passID))
		drain.observe(jobruntime.TouchedDaysDrainTakeTimeUnwritten, 1)
	}
	return nil
}

// mark runs after the transaction of the pass committed. It marks exactly the
// keys the started runs list, at the time the pending days were read.
//
// A failed mark is not a failure of the pass: the runs are committed and the
// days stay pending, so a later pass computes them once more. It ends the
// chain: the pass that the end of one of these runs triggers finds the keys
// not marked and starts nothing (markOfPassMissing).
func (drain *TouchedDaysDrain) mark(ctx context.Context, pass *touchedDrainPass) {
	var keys []TouchedDayKey
	for _, start := range pass.started {
		for _, repositoryID := range start.repositories {
			keys = append(keys, TouchedDayKey{Day: start.day, RepositoryID: repositoryID})
		}
	}
	if len(keys) == 0 {
		return
	}
	if err := drain.store.MarkDispatched(ctx, pass.organizationID, pass.backlog.TakenAt, nil, keys); err != nil {
		drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel("mark")),
			synclog.Org(synclog.ParseID(pass.organizationID)),
			drain.passAttr(pass.passID),
		)
		drain.observe(jobruntime.TouchedDaysDrainMarkFailed, 1)
	}
}

// report logs and counts one pass that read the pending days.
func (drain *TouchedDaysDrain) report(ctx context.Context, pass *touchedDrainPass) {
	org := synclog.Org(synclog.ParseID(pass.organizationID))
	passAttr := drain.passAttr(pass.passID)
	split, retried := 0, 0
	for _, start := range pass.started {
		if start.retry {
			retried++
		}
		if !start.split {
			continue
		}
		split++
		if drain.testopsWindow {
			// The window lane reports its cut once, counts only (above).
			continue
		}
		// One line for each split day: its numbers are whole only after the
		// passes that take the rest of its repositories.
		drain.logger.Warn(ctx, synclog.MsgTouchedDaysDrainSplit, org, passAttr,
			synclog.Instant(synclog.KeyDrainOldestPendingDay, start.day.UTC()),
			synclog.Count(synclog.KeyRepoCount, len(start.repositories)),
		)
	}
	if len(pass.skipped) > 0 {
		// One line for each pass, never one for each day: the same days are
		// found again by every pass until a run of them succeeds.
		drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainSkipped, org, passAttr,
			synclog.Count(synclog.KeyDrainDaysSkipped, len(pass.skipped)),
			synclog.Instant(synclog.KeyDrainOldestPendingDay, pass.skipped[len(pass.skipped)-1].UTC()),
			synclog.Instant(synclog.KeyDrainNewestSkippedDay, pass.skipped[0].UTC()),
		)
	}
	if pass.backlog.Truncated {
		drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel("read_truncated")), org, passAttr)
		drain.observe(jobruntime.TouchedDaysDrainReadTruncated, 1)
	}
	// A day is left pending when the pass did not take every pending key of
	// it. The count is of the days the read returned: with Truncated it is a
	// lower bound.
	whole := 0
	for _, start := range pass.started {
		if !start.split {
			whole++
		}
	}
	pendingLeft := len(pass.backlog.Days) - whole
	if drain.testopsWindow && pass.keysDeferred > 0 && len(pass.started) > 0 {
		// After the runs committed, one line, counts only: the keys a cap of
		// the pass left pending. The next pass, which the end of these runs
		// triggers, takes them.
		drain.logger.Warn(ctx, synclog.MsgTouchedDaysDrainTestopsWindowDeferred,
			synclog.Count(synclog.KeyTestopsWindowRepoDaysTaken, pass.keysTaken),
			synclog.Count(synclog.KeyTestopsWindowKeysDeferred, pass.keysDeferred),
			synclog.Count(synclog.KeyTestopsWindowRepoDaysCap, drain.repoDayCap()),
		)
		if drain.observer != nil {
			_ = drain.observer.ObserveTouchedDaysDrain(jobruntime.TouchedDaysDrainTestopsWindowKeysDeferred, uint64(pass.keysDeferred))
		}
	}
	var age time.Duration
	if pendingLeft > 0 && !pass.backlog.OldestTouchedAt.IsZero() {
		age = max(pass.backlog.TakenAt.Sub(pass.backlog.OldestTouchedAt), time.Millisecond)
	}
	outcome := "started"
	switch {
	case len(pass.backlog.Days) == 0:
		outcome = "nothing_pending"
	case pass.inFlight > 0:
		outcome = "in_flight"
	case pass.runsChanged:
		outcome = "runs_changed_since_read"
	case len(pass.started) == 0:
		outcome = "started_none"
	}
	if outcome == "nothing_pending" && pass.returned == 0 {
		// The usual pass of an organization with no backlog: counted, not
		// logged, because every end of a daily run triggers one.
		drain.observe(jobruntime.TouchedDaysDrainNothingPending, 1)
		drain.observeAge(pass.organizationID, 0)
		return
	}
	attrs := []synclog.Attr{
		org, passAttr,
		synclog.Text(synclog.KeyOutcome, synclog.ParseLabel(outcome)),
		synclog.Count(synclog.KeyDrainDaysStarted, len(pass.started)),
		synclog.Count(synclog.KeyDrainDaysPendingLeft, pendingLeft),
		synclog.Count(synclog.KeyDrainDaysSplit, split),
		synclog.Count(synclog.KeyDrainDaysAlreadyStarted, pass.alreadyStarted),
		synclog.Count(synclog.KeyDrainDaysReturned, pass.returned),
		synclog.Count(synclog.KeyDrainDaysSkipped, len(pass.skipped)),
		synclog.Count(synclog.KeyDrainDaysRetried, retried),
		synclog.Count(synclog.KeyDrainRunsInFlight, pass.inFlight),
		synclog.Elapsed(synclog.KeyDrainOldestPendingAge, age),
		synclog.Flag(synclog.KeyDrainReadTruncated, pass.backlog.Truncated),
		synclog.Flag(synclog.KeyDrainTriggerChecked, pass.triggerChecked),
	}
	if len(pass.backlog.Days) > 0 {
		// The days are newest first: the last one is the oldest the read
		// returned (with Truncated, older ones exist).
		attrs = append(attrs, synclog.Instant(
			synclog.KeyDrainOldestPendingDay, pass.backlog.Days[len(pass.backlog.Days)-1].UTC()))
	}
	drain.logger.Info(ctx, synclog.MsgTouchedDaysDrainPass, attrs...)
	drain.observe(jobruntime.TouchedDaysDrainDaysStarted, uint64(len(pass.started)))
	drain.observe(jobruntime.TouchedDaysDrainDaysSplit, uint64(split))
	drain.observe(jobruntime.TouchedDaysDrainDaysAlreadyStarted, uint64(pass.alreadyStarted))
	drain.observe(jobruntime.TouchedDaysDrainDaysReturned, uint64(pass.returned))
	drain.observe(jobruntime.TouchedDaysDrainDaysSkipped, uint64(len(pass.skipped)))
	drain.observe(jobruntime.TouchedDaysDrainDaysRetried, uint64(retried))
	if pass.inFlight > 0 {
		drain.observe(jobruntime.TouchedDaysDrainInFlight, 1)
	}
	if len(pass.backlog.Days) == 0 {
		drain.observe(jobruntime.TouchedDaysDrainNothingPending, 1)
	}
	drain.observeAge(pass.organizationID, age)
}

// drainPassAttr is the pass of a line: the trigger letter and the id of the run
// that triggered it. A label of a log line has no "-", so the id is written
// with "_" in its place; without that every line would say "invalid".
func drainPassAttr(passID string) synclog.Attr {
	return synclog.Text(synclog.KeyDrainPass, synclog.ParseLabel(strings.ReplaceAll(passID, "-", "_")))
}

// passAttr is drainPassAttr, with "tw_" before the pass of the testops window
// lane: the two drains run for the same trigger.
func (drain *TouchedDaysDrain) passAttr(passID string) synclog.Attr {
	if drain.testopsWindow {
		return drainPassAttr("tw_" + passID)
	}
	return drainPassAttr(passID)
}

// fail logs and counts one pass that failed before its runs were committed.
// phase is a fixed word of this file, never an error text.
func (drain *TouchedDaysDrain) fail(ctx context.Context, pass *touchedDrainPass, phase string) {
	drain.logger.Error(ctx, synclog.MsgTouchedDaysDrainFailed,
		synclog.Text(synclog.KeyPhase, synclog.ParseLabel(phase)),
		synclog.Org(synclog.ParseID(pass.organizationID)),
		drain.passAttr(pass.passID),
	)
	drain.observe(jobruntime.TouchedDaysDrainPassFailed, 1)
}

func (drain *TouchedDaysDrain) observe(event jobruntime.TouchedDaysDrainEvent, count uint64) {
	if drain.observer == nil {
		return
	}
	if drain.testopsWindow {
		windowEvent, counted := testopsWindowDrainEvents[event]
		if !counted {
			return
		}
		event = windowEvent
	}
	_ = drain.observer.ObserveTouchedDaysDrain(event, count)
}

// testopsWindowDrainEvents are the events the drain of the testops window lane
// counts, under names of its own. The others are not counted for the lane.
var testopsWindowDrainEvents = map[jobruntime.TouchedDaysDrainEvent]jobruntime.TouchedDaysDrainEvent{
	jobruntime.TouchedDaysDrainPasses:       jobruntime.TouchedDaysDrainTestopsWindowPasses,
	jobruntime.TouchedDaysDrainDaysStarted:  jobruntime.TouchedDaysDrainTestopsWindowDaysStarted,
	jobruntime.TouchedDaysDrainDaysReturned: jobruntime.TouchedDaysDrainTestopsWindowDaysReturned,
	jobruntime.TouchedDaysDrainDaysSkipped:  jobruntime.TouchedDaysDrainTestopsWindowDaysSkipped,
	jobruntime.TouchedDaysDrainChainStopped: jobruntime.TouchedDaysDrainTestopsWindowChainStopped,
	jobruntime.TouchedDaysDrainPassFailed:   jobruntime.TouchedDaysDrainTestopsWindowPassFailed,
	jobruntime.TouchedDaysDrainMarkFailed:   jobruntime.TouchedDaysDrainTestopsWindowMarkFailed,
}

// observeAge sets the pending-age gauge of the touched-day lane; the testops
// window lane has none.
func (drain *TouchedDaysDrain) observeAge(organizationID string, age time.Duration) {
	if drain.observer != nil && !drain.testopsWindow {
		_ = drain.observer.ObserveTouchedDaysOldestPendingAge(organizationID, age)
	}
}
