package syncdispatchruntime

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime/synclog"
	"github.com/jackc/pgx/v5"
)

// PostSyncTouchedDaysPerFanout is the number of touched days outside the
// full-organization window that one post-sync fan-out starts a daily run for,
// newest first. Each day is a whole daily_metrics_runs pipeline, so one sync
// of a long history must not start hundreds at once. The remainder stays
// pending: each later fan-out of the organization takes this many more of the
// newest, and the drain (touched_days_drain.go) takes the rest without a sync,
// newest first too.
const PostSyncTouchedDaysPerFanout = 31

// PostSyncTestopsWindowRepoDaysPerFanout is the number of (day, repository)
// keys of the testops window lane that one post-sync fan-out, and one pass of
// its drain, starts runs for: the window of 29 days of PostSyncTouchedDaysPerFanout
// retraction days. A run of the lane computes two families of a repository-day
// (testops_test and testops_risk), not every family. The keys over the cap stay
// pending for the drain, newest first; the cut is logged and counted.
const PostSyncTestopsWindowRepoDaysPerFanout = PostSyncTouchedDaysPerFanout * 29

// postSyncTouchedPendingDayReadLimit bounds the read of the pending days of
// one organization (ten years of days). A fan-out that hits the bound logs an
// error and counts it: the days older than the bound are not seen until the
// newer ones are dispatched.
const postSyncTouchedPendingDayReadLimit = 3660

// postSyncTouchedClockMargin is subtracted from the start time of the sync run
// before the fan-out reads the raw rows the run wrote.
//
// The two times come from two clocks: sync_runs.started_at is the clock of the
// coordinator process that queued the first unit, and last_synced of a raw row
// is the clock of the worker process that wrote it. A unit starts only after
// the coordinator committed started_at, so without clock skew every row of the
// run has last_synced >= started_at. The margin is the largest skew between
// two processes of the platform that the read tolerates. A larger margin only
// records rows of an earlier run again, which costs one more recompute of
// their days; a margin smaller than the real skew loses a day.
const postSyncTouchedClockMargin = 5 * time.Minute

// workItemUnitWindow is the window of one successful work-items unit, as
// sync_run_units stores it.
type workItemUnitWindow struct {
	since, before *time.Time
}

// workItemUnitsWindowDays returns the UTC days of the windows of the
// work-items units of one sync run, ascending and distinct.
//
// A unit computed nothing for these days when it ran: the daily job is the one
// writer of the tables computed from stored work-item rows. Every day of a
// unit's window is therefore recorded as touched, so the daily job computes
// it. An item with no event on a day of the window can still count on that
// day (it was open, or in a state), which the event days of the stored rows
// do not show.
//
// The days of one window are providersync.WorkItemsUnitWindowDays, the
// function the route validated the unit with: the two cannot drift. A unit
// with no `before` ended its window on the day of its own clock, which this
// process does not have. That clock is between the start of the run and now,
// so the window is taken up to the day the run started and every day from
// there to now is added.
//
// A window the route would refuse is an error: a successful unit passed the
// same rule, so the stored window is not the one the unit ran with.
func workItemUnitsWindowDays(units []workItemUnitWindow, runStartedAt, now time.Time) ([]time.Time, error) {
	accumulator := newWorkItemDayAccumulator(runStartedAt, now)
	for _, unit := range units {
		accumulator.add(unit.since, unit.before)
	}
	return accumulator.days()
}

// workItemDayAccumulator is workItemUnitsWindowDays one window at a time: it keeps the distinct days, never the windows,
// so a run of any number of units holds only the days its windows cover. The first window the route would refuse is
// kept and returned by days(), the same error the slice form returns for it.
type workItemDayAccumulator struct {
	runStartedAt, now time.Time
	distinct          map[time.Time]struct{}
	added             int
	err               error
}

func newWorkItemDayAccumulator(runStartedAt, now time.Time) *workItemDayAccumulator {
	return &workItemDayAccumulator{runStartedAt: runStartedAt, now: now, distinct: map[time.Time]struct{}{}}
}

func (accumulator *workItemDayAccumulator) add(since, before *time.Time) {
	accumulator.added++
	if accumulator.err != nil || accumulator.runStartedAt.IsZero() || accumulator.now.IsZero() {
		return
	}
	days, err := providersync.WorkItemsUnitWindowDays(since, before, accumulator.runStartedAt)
	if err != nil {
		accumulator.err = unavailable(stageTouchedWindow, err)
		return
	}
	for _, day := range days {
		accumulator.distinct[day] = struct{}{}
	}
	if before != nil {
		return
	}
	for day := utcDay(accumulator.runStartedAt); !day.After(utcDay(accumulator.now)); day = day.AddDate(0, 0, 1) {
		accumulator.distinct[day] = struct{}{}
	}
}

func (accumulator *workItemDayAccumulator) days() ([]time.Time, error) {
	if accumulator.added == 0 {
		return nil, nil
	}
	if accumulator.runStartedAt.IsZero() || accumulator.now.IsZero() {
		return nil, unavailable(stageTouchedWindow, nil)
	}
	if accumulator.err != nil {
		return nil, accumulator.err
	}
	days := make([]time.Time, 0, len(accumulator.distinct))
	for day := range accumulator.distinct {
		days = append(days, day)
	}
	sort.Slice(days, func(left, right int) bool { return days[left].Before(days[right]) })
	return days, nil
}

// TouchedDayKey is one (day, repository) key of the touched-day record. The
// nil UUID is the repository of the work items that have none.
type TouchedDayKey struct {
	Day          time.Time
	RepositoryID string
}

// TouchedDaysPending is one read of the pending days of an organization.
type TouchedDaysPending struct {
	// TakenAt is the time of the store's own clock, read before the days.
	TakenAt time.Time
	// Days are the pending days, newest first.
	Days []time.Time
	// Truncated is true when older pending days exist that the read did not
	// return.
	Truncated bool
	// Keys are the pending keys of each day of Days (2006-01-02), at the read.
	Keys map[string]int
}

// TouchedDaysStore is the record of the days that stored raw rows touched.
// Every failure is an error: an implementation never answers "no day".
type TouchedDaysStore interface {
	// RecordTouched records the days of the raw rows written at or after
	// since and, for every repository a work item was written of at or after
	// since, each of windowDays.
	RecordTouched(ctx context.Context, organizationID string, since time.Time, windowDays []time.Time) (uint64, error)
	// RecordTouchedGit records the days of the commits, pull requests and pull
	// request reviews written at or after since (CHAOS-9169), each under its own
	// repository, and, when commitStats is true, the committer days of the
	// commits whose stats were written at or after since (CHAOS-14673).
	RecordTouchedGit(ctx context.Context, organizationID string, since time.Time, commitStats bool) (uint64, error)
	// RecordTouchedTests records the day of every test suite row of each
	// workflow run that had a suite row written at or after since: every
	// attempt, slot and legacy row of the run, so a re-run that moves the
	// counted suite off a day still marks that day (CHAOS-14006).
	RecordTouchedTests(ctx context.Context, organizationID string, since time.Time) (uint64, error)
	PendingDays(ctx context.Context, organizationID string, limit int) (TouchedDaysPending, error)
	PendingRepositories(ctx context.Context, organizationID string, days []time.Time, limitPerDay int) (map[string][]string, error)
	MarkDispatched(ctx context.Context, organizationID string, at time.Time, fullDays []time.Time, keys []TouchedDayKey) error
}

// TouchedDayPostSyncWriter starts the daily run of one touched day inside the
// fan-out transaction.
type TouchedDayPostSyncWriter interface {
	// FullOrganizationDays are the days DailyPostSyncWriter.StartRunTx starts
	// a run of every repository for. The fan-out starts no second run for
	// them.
	FullOrganizationDays(plan PostSyncPlan) []time.Time
	// RepositoryLimit is the largest repository list one run accepts. A day
	// with more touched repositories is skipped and stays pending.
	RepositoryLimit() int
	// StartTouchedDayTx starts the run of day for repositoryIDs (none = every
	// repository). It returns false, and starts nothing, when a run of this
	// sync run exists for the day already.
	StartTouchedDayTx(ctx context.Context, tx pgx.Tx, plan PostSyncPlan, day time.Time, repositoryIDs []string) (bool, error)
	// StampTakeTx records takenAt on every run of the sync run that has no take
	// time: the window runs and the runs of the touched days. It returns
	// ErrTouchedTakeTimeUnwritten, and writes nothing, when the database
	// cannot hold it.
	StampTakeTx(ctx context.Context, tx pgx.Tx, plan PostSyncPlan, takenAt time.Time) error
}

// SetTouchedDays wires the touched-day recompute (CHAOS-8813): the fan-out
// then records the days that the raw rows of its sync run touched and starts
// a daily run for each pending day. Without it the fan-out recomputes only
// the window of the sync run.
//
// Design, delivery guarantees and limits:
// the retired docs archive (architecture/data-pipeline.md), "Post-sync recompute of
// the touched days".
func (service *NativePostSyncService) SetTouchedDays(store TouchedDaysStore, writer TouchedDayPostSyncWriter) error {
	if service == nil || store == nil || writer == nil || writer.RepositoryLimit() < 1 {
		return unavailable(stageTouchedSetup, nil)
	}
	service.touched = store
	service.touchedWriter = writer
	return nil
}

// SetTestopsWindowDays wires the testops window lane (CHAOS-14562): the
// fan-out then starts runs for the pending keys of that lane, as for the
// touched days, under the writer's own generations. The record of the lane is
// written by RecordTouchedTests of the touched-day store.
func (service *NativePostSyncService) SetTestopsWindowDays(store TouchedDaysStore, writer TouchedDayPostSyncWriter) error {
	if service == nil || store == nil || writer == nil || writer.RepositoryLimit() < 1 {
		return unavailable(stageTouchedSetup, nil)
	}
	service.testopsWindow = store
	service.testopsWindowWriter = writer
	return nil
}

// SetTestopsWindowRepoDayCap replaces PostSyncTestopsWindowRepoDaysPerFanout
// for this fan-out. It is for tests; n < 1 keeps the default.
func (service *NativePostSyncService) SetTestopsWindowRepoDayCap(n int) {
	if service != nil {
		service.testopsWindowBudget = n
	}
}

// SetTouchedDaysObserver wires the optional touched-day counters. A nil
// observer (the default) means the fan-out still logs its line.
func (service *NativePostSyncService) SetTouchedDaysObserver(observer jobruntime.PostSyncTouchedDaysObserver) {
	if service == nil {
		return
	}
	service.touchedObserver = observer
}

// touchedDayStart is one day the fan-out will start a run for. An empty
// repository list is a run of every repository.
type touchedDayStart struct {
	day          time.Time
	repositories []string
}

// touchedDaysTake is what one fan-out read from the touched-day record before
// its Postgres transaction.
type touchedDaysTake struct {
	organizationID string
	plan           *PostSyncPlan
	recorded       uint64
	// testopsWindow is what the record wrote to the testops window lane.
	testopsWindow TestopsWindowReport
	// keysTaken and keysDeferred are, for a take with a key budget, the keys
	// the take started runs for and the keys of the eligible days it left
	// pending (a cap: the budget, the runs of one fan-out, the repositories of
	// one run).
	keysTaken, keysDeferred int
	window                  TouchedWindowReport
	takenAt                 time.Time
	starts                  []touchedDayStart
	// windowPending are the pending days that DailyPostSyncWriter.StartRunTx
	// computes for every repository.
	windowPending []time.Time
	carriedOver   int
	truncated     bool
	// pendingKeys are the pending keys of each day at the read (2006-01-02).
	pendingKeys map[string]int
	// overLimit are the days with more pending repositories than one run
	// accepts. No run is started for them and they stay pending.
	overLimit []time.Time
}

// touchedDaysResult is what the fan-out transaction did with a take.
type touchedDaysResult struct {
	// dailyStarted is true when DailyPostSyncWriter.StartRunTx ran in the
	// transaction, so the window days have their run.
	dailyStarted   bool
	started        []touchedDayStart
	alreadyStarted int
	// takeUnwritten is true when the runs were committed without a take time.
	takeUnwritten bool
}

// takeTouchedDays records the days that the raw rows of the sync run touched
// and reads the pending days this fan-out will start a run for.
//
// It runs before the fan-out transaction and holds no Postgres transaction
// while it talks to ClickHouse. It returns nil with no error when the fan-out
// will start no daily run: the route is not current, or the sync run has
// nothing that a daily run reads.
//
// The record is complete because a post_sync job exists only after every
// unit of its sync run is success or failed (NativeFinalizeSyncRunService
// commits nothing else while one unit is in another state), so no unit of the
// run writes a raw row after this read.
func (service *NativePostSyncService) takeTouchedDays(
	ctx context.Context, args PostSyncArgs, now time.Time,
) (*touchedDaysTake, error) {
	plan, err := service.touchedDaysPlan(ctx, args, now)
	if err != nil || plan == nil {
		return nil, err
	}
	take := &touchedDaysTake{organizationID: plan.OrganizationID, plan: plan}
	if err := recordPlanTouchedDays(WithTestopsWindowSink(ctx, &take.testopsWindow), service.touched, plan, take); err != nil {
		return nil, err
	}
	if err := service.takePendingDays(ctx, service.touched, service.touchedWriter, 0, take); err != nil {
		return nil, err
	}
	return take, nil
}

// takeTestopsWindowDays reads the pending keys of the testops window lane this
// fan-out starts runs for, after the take of the touched days (which loaded the
// plan and wrote the record of both lanes). It returns nil when the lane is not
// wired or the fan-out starts no daily run.
func (service *NativePostSyncService) takeTestopsWindowDays(ctx context.Context, touched *touchedDaysTake) (*touchedDaysTake, error) {
	if service.testopsWindow == nil || touched == nil || touched.plan == nil {
		return nil, nil
	}
	budget := service.testopsWindowBudget
	if budget < 1 {
		budget = PostSyncTestopsWindowRepoDaysPerFanout
	}
	take := &touchedDaysTake{organizationID: touched.organizationID, plan: touched.plan, testopsWindow: touched.testopsWindow}
	if err := service.takePendingDays(ctx, service.testopsWindow, service.testopsWindowWriter, budget, take); err != nil {
		return nil, err
	}
	return take, nil
}

// takePendingDays reads the pending days of one lane of the record and chooses
// the runs the fan-out starts for them. budget, when above zero, bounds the
// (day, repository) keys taken.
func (service *NativePostSyncService) takePendingDays(
	ctx context.Context, store TouchedDaysStore, writer TouchedDayPostSyncWriter, budget int, take *touchedDaysTake,
) error {
	plan := take.plan
	pending, err := store.PendingDays(ctx, plan.OrganizationID, postSyncTouchedPendingDayReadLimit)
	if err != nil {
		return err
	}
	take.takenAt = pending.TakenAt
	take.pendingKeys = pending.Keys
	take.truncated = pending.Truncated
	window := make(map[string]struct{})
	for _, day := range writer.FullOrganizationDays(*plan) {
		window[day.UTC().Format("2006-01-02")] = struct{}{}
	}
	var candidates []time.Time
	for _, day := range pending.Days {
		if _, inWindow := window[day.UTC().Format("2006-01-02")]; inWindow {
			take.windowPending = append(take.windowPending, day)
			continue
		}
		candidates = append(candidates, day)
	}
	return chooseTouchedDayStarts(ctx, store, writer, budget, plan.OrganizationID, candidates, take)
}

// chooseTouchedDayStarts walks the pending days newest first and keeps the
// PostSyncTouchedDaysPerFanout newest days that a run can start for.
//
// A day with more pending repositories than one run accepts can start no run
// (a run of every repository is refused above the same cap), and a refused run
// must not end the day: the day stays pending and is reported, but it never
// holds one of the slots, so the days behind it still get their runs.
//
// The walk reads the repositories of one chunk of PostSyncTouchedDaysPerFanout
// days at a time and is bounded by candidates, which the pending read bounds
// at postSyncTouchedPendingDayReadLimit days (at most 119 reads). When every
// scanned day is over the limit, no run starts and all of them are reported
// once. Days the walk did not reach count as carried over.
//
// A budget above zero bounds the (day, repository) keys the walk takes, newest
// day first: a day is taken in part when the budget or the repository limit of
// one run cuts it (its first repositories), never skipped whole for the limit,
// and the walk ends when the budget is spent. The keys it leaves stay pending
// and are counted as deferred: the rest of every day taken in part and every
// eligible day the walk did not reach.
func chooseTouchedDayStarts(
	ctx context.Context, store TouchedDaysStore, writer TouchedDayPostSyncWriter, budget int,
	organizationID string, candidates []time.Time, take *touchedDaysTake,
) error {
	limit := writer.RepositoryLimit()
	scanned := 0
	remaining := budget
	spent := func() bool { return budget > 0 && remaining <= 0 }
	for scanned < len(candidates) && len(take.starts) < PostSyncTouchedDaysPerFanout && !spent() {
		end := min(scanned+PostSyncTouchedDaysPerFanout, len(candidates))
		chunk := candidates[scanned:end]
		repositories, err := store.PendingRepositories(ctx, organizationID, chunk, limit+1)
		if err != nil {
			return err
		}
		for _, day := range chunk {
			if len(take.starts) >= PostSyncTouchedDaysPerFanout || spent() {
				break
			}
			scanned++
			identifiers := repositories[day.UTC().Format("2006-01-02")]
			if len(identifiers) == 0 {
				// Another fan-out dispatched the day between the two reads.
				continue
			}
			key := day.UTC().Format("2006-01-02")
			if budget > 0 {
				identifiers = identifiers[:min(len(identifiers), limit, remaining)]
				remaining -= len(identifiers)
				take.keysTaken += len(identifiers)
				take.keysDeferred += max(take.pendingKeys[key]-len(identifiers), 0)
				take.starts = append(take.starts, touchedDayStart{day: day, repositories: identifiers})
				continue
			}
			if len(identifiers) > limit {
				take.overLimit = append(take.overLimit, day)
				continue
			}
			take.starts = append(take.starts, touchedDayStart{day: day, repositories: identifiers})
		}
	}
	take.carriedOver = len(candidates) - scanned
	if budget > 0 {
		for _, day := range candidates[scanned:] {
			take.keysDeferred += take.pendingKeys[day.UTC().Format("2006-01-02")]
		}
	}
	return nil
}

// recordPlanTouchedDays appends the touched days of each kind of raw row the
// sync run wrote, all read from the same lower bound.
func recordPlanTouchedDays(ctx context.Context, touched TouchedDaysStore, plan *PostSyncPlan, take *touchedDaysTake) error {
	if !plan.WorkItems && !plan.Git && !plan.TestReports {
		return nil
	}
	if plan.RunStartedAt.IsZero() {
		return unavailable(stageTouchedPlan, nil)
	}
	since := plan.RunStartedAt.Add(-postSyncTouchedClockMargin)
	if plan.WorkItems {
		recorded, err := touched.RecordTouched(
			WithTouchedWindowSink(ctx, &take.window), plan.OrganizationID, since, plan.WorkItemWindowDays)
		if err != nil {
			return err
		}
		take.recorded += recorded
	}
	if plan.Git {
		recorded, err := touched.RecordTouchedGit(ctx, plan.OrganizationID, since, plan.CommitStats)
		if err != nil {
			return err
		}
		take.recorded += recorded
	}
	if plan.TestReports {
		recorded, err := touched.RecordTouchedTests(ctx, plan.OrganizationID, since)
		if err != nil {
			return err
		}
		take.recorded += recorded
	}
	return nil
}

// touchedDaysPlan loads the plan of the sync run in a transaction of its own,
// which ends before any ClickHouse call.
func (service *NativePostSyncService) touchedDaysPlan(
	ctx context.Context, args PostSyncArgs, now time.Time,
) (*PostSyncPlan, error) {
	tx, err := service.pool.Begin(ctx)
	if err != nil {
		return nil, unavailable(stageTouchedBegin, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	current, err := currentPostSyncReference(ctx, tx, args)
	if err != nil || !current {
		return nil, err
	}
	plan, err := loadPostSyncPlan(ctx, tx, args, now)
	if err != nil || plan == nil || !plan.Daily {
		return nil, err
	}
	return plan, nil
}

// startTouchedDaysTx starts the runs of a take inside the fan-out transaction.
func (service *NativePostSyncService) startTouchedDaysTx(
	ctx context.Context, tx pgx.Tx, writer TouchedDayPostSyncWriter, plan PostSyncPlan, take *touchedDaysTake, result *touchedDaysResult,
) error {
	result.dailyStarted = true
	for _, start := range take.starts {
		started, err := writer.StartTouchedDayTx(ctx, tx, plan, start.day, start.repositories)
		if err != nil {
			return err
		}
		if !started {
			result.alreadyStarted++
			continue
		}
		result.started = append(result.started, start)
	}
	if take.takenAt.IsZero() {
		return nil
	}
	// The take time goes in the transaction of the runs, so no run exists without
	// it, and the drain judges the mark against it.
	switch err := writer.StampTakeTx(ctx, tx, plan, take.takenAt); {
	case errors.Is(err, ErrTouchedTakeTimeUnwritten):
		result.takeUnwritten = true
	case err != nil:
		return err
	}
	return nil
}

// finishTouchedDays runs after the fan-out transaction committed. It marks
// the started days as dispatched and reports the fan-out.
//
// A failed mark is not an error of the fan-out: the runs are committed, and
// the days stay pending, so a later fan-out computes them once more. Nothing
// here can lose a day.
func (service *NativePostSyncService) finishTouchedDays(
	ctx context.Context, args PostSyncArgs, take *touchedDaysTake, result touchedDaysResult,
) {
	var (
		fullDays []time.Time
		keys     []TouchedDayKey
	)
	if result.dailyStarted {
		fullDays = append(fullDays, take.windowPending...)
	}
	for _, start := range result.started {
		if len(start.repositories) == 0 {
			fullDays = append(fullDays, start.day)
			continue
		}
		for _, repositoryID := range start.repositories {
			keys = append(keys, TouchedDayKey{Day: start.day, RepositoryID: repositoryID})
		}
	}
	if len(fullDays) > 0 || len(keys) > 0 {
		if err := service.touched.MarkDispatched(ctx, take.organizationID, take.takenAt, fullDays, keys); err != nil {
			service.observeTouchedDaysFailure(ctx, args, "mark", jobruntime.PostSyncTouchedDaysMarkFailed)
		}
	}
	if result.takeUnwritten {
		service.observeTouchedDaysFailure(ctx, args, "take_time_unwritten", jobruntime.PostSyncTouchedDaysTakeTimeUnwritten)
	}
	if len(take.overLimit) > 0 {
		// One line for each fan-out, never one for each day: the same days are
		// found again by every later fan-out until a run can take them.
		service.logger.Error(ctx, synclog.MsgPostSyncTouchedDaysFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel(touchedDaysPhaseOverRepositoryLimit)),
			synclog.Org(synclog.ParseID(args.OrganizationID())),
			synclog.Run(synclog.ParseID(args.SyncRunID())),
			synclog.Count(synclog.KeyTouchedDaysOverLimit, len(take.overLimit)),
			synclog.Instant(synclog.KeyTouchedDaysOverLimitNewest, take.overLimit[0].UTC()),
			synclog.Instant(synclog.KeyTouchedDaysOverLimitOldest, take.overLimit[len(take.overLimit)-1].UTC()),
		)
		if service.touchedObserver != nil {
			_ = service.touchedObserver.ObservePostSyncTouchedDays(
				jobruntime.PostSyncTouchedDaysOverRepositoryLimit, uint64(len(take.overLimit)))
		}
	}
	if take.truncated {
		service.logger.Error(ctx, synclog.MsgPostSyncTouchedDaysFailed,
			synclog.Text(synclog.KeyPhase, synclog.ParseLabel("read_truncated")),
			synclog.Org(synclog.ParseID(args.OrganizationID())),
			synclog.Run(synclog.ParseID(args.SyncRunID())),
		)
	}
	if take.window.OverBound() {
		service.logger.Error(ctx, synclog.MsgPostSyncTouchedWindowOverBound,
			synclog.Org(synclog.ParseID(args.OrganizationID())),
			synclog.Run(synclog.ParseID(args.SyncRunID())),
			synclog.Count(synclog.KeyTouchedWindowDays, take.window.Days),
			synclog.Count(synclog.KeyTouchedWindowRepos, take.window.Repos),
			synclog.Count(synclog.KeyTouchedWindowKeysAppended, take.window.Keys),
			synclog.Count(synclog.KeyTouchedWindowKeysBound, TouchedWindowKeysBound),
		)
		if service.touchedObserver != nil {
			_ = service.touchedObserver.ObservePostSyncTouchedDays(jobruntime.PostSyncTouchedDaysWindowOverBound, 1)
		}
	}
	service.logger.Info(ctx, synclog.MsgPostSyncTouchedDays,
		synclog.Org(synclog.ParseID(args.OrganizationID())),
		synclog.Run(synclog.ParseID(args.SyncRunID())),
		synclog.Count(synclog.KeyTouchedKeysRecorded, int64(take.recorded)),
		synclog.Count(synclog.KeyTouchedWindowDays, take.window.Days),
		synclog.Count(synclog.KeyTouchedWindowRepos, take.window.Repos),
		synclog.Count(synclog.KeyTouchedWindowKeysAppended, take.window.Keys),
		synclog.Count(synclog.KeyTouchedDaysDispatched, len(result.started)),
		synclog.Count(synclog.KeyTouchedDaysCarriedOver, take.carriedOver),
		synclog.Count(synclog.KeyTouchedDaysAlreadyStarted, result.alreadyStarted),
		synclog.Flag(synclog.KeyTouchedDaysReadTruncated, take.truncated),
	)
	if service.touchedObserver == nil {
		return
	}
	_ = service.touchedObserver.ObservePostSyncTouchedDays(jobruntime.PostSyncTouchedDaysKeysRecorded, take.recorded)
	_ = service.touchedObserver.ObservePostSyncTouchedDays(jobruntime.PostSyncTouchedDaysDispatched, uint64(len(result.started)))
	_ = service.touchedObserver.ObservePostSyncTouchedDays(jobruntime.PostSyncTouchedDaysCarriedOver, uint64(take.carriedOver))
	_ = service.touchedObserver.ObservePostSyncTouchedDays(jobruntime.PostSyncTouchedDaysAlreadyStarted, uint64(result.alreadyStarted))
	if take.truncated {
		_ = service.touchedObserver.ObservePostSyncTouchedDays(jobruntime.PostSyncTouchedDaysReadTruncated, 1)
	}
}

// touchedDaysPhaseOverRepositoryLimit is the phase word of the report of a day
// that has more pending repositories than one run accepts.
const touchedDaysPhaseOverRepositoryLimit = "over_repository_limit"

// observeTouchedDaysFailure logs and counts one failed step of the touched-day
// record. phase is a fixed word of this file, never an error text.
func (service *NativePostSyncService) observeTouchedDaysFailure(
	ctx context.Context, args PostSyncArgs, phase string, event jobruntime.PostSyncTouchedDaysEvent,
) {
	service.logger.Error(ctx, synclog.MsgPostSyncTouchedDaysFailed,
		synclog.Text(synclog.KeyPhase, synclog.ParseLabel(phase)),
		synclog.Org(synclog.ParseID(args.OrganizationID())),
		synclog.Run(synclog.ParseID(args.SyncRunID())),
	)
	if service.touchedObserver != nil {
		_ = service.touchedObserver.ObservePostSyncTouchedDays(event, 1)
	}
}

// finishTestopsWindowDays runs after the fan-out transaction committed. It
// marks the started keys of the testops window lane and reports what the
// record wrote to the lane and what the cap left pending. Counts only: no line
// names a day, a repository or an error.
func (service *NativePostSyncService) finishTestopsWindowDays(
	ctx context.Context, args PostSyncArgs, recorded TestopsWindowReport, take *touchedDaysTake, result touchedDaysResult,
) {
	org := synclog.Org(synclog.ParseID(args.OrganizationID()))
	run := synclog.Run(synclog.ParseID(args.SyncRunID()))
	if recorded.OverBound() {
		service.logger.Warn(ctx, synclog.MsgPostSyncTestopsWindowOverBound, org, run,
			synclog.Count(synclog.KeyTestopsWindowKeysRecorded, int64(recorded.Keys)),
			synclog.Count(synclog.KeyTestopsWindowKeysBound, TestopsWindowKeysBound),
		)
		service.observeTouchedDays(jobruntime.PostSyncTouchedDaysTestopsWindowOverBound, 1)
	}
	service.observeTouchedDays(jobruntime.PostSyncTouchedDaysTestopsWindowKeysRecorded, recorded.Keys)
	if take == nil {
		return
	}
	var (
		fullDays []time.Time
		keys     []TouchedDayKey
	)
	if result.dailyStarted {
		fullDays = append(fullDays, take.windowPending...)
	}
	keysTaken := 0
	for _, start := range result.started {
		keysTaken += len(start.repositories)
		for _, repositoryID := range start.repositories {
			keys = append(keys, TouchedDayKey{Day: start.day, RepositoryID: repositoryID})
		}
	}
	if len(fullDays) > 0 || len(keys) > 0 {
		if err := service.testopsWindow.MarkDispatched(ctx, take.organizationID, take.takenAt, fullDays, keys); err != nil {
			service.observeTouchedDaysFailure(ctx, args, "testops_window_mark", jobruntime.PostSyncTouchedDaysTestopsWindowMarkFailed)
		}
	}
	budget := service.testopsWindowBudget
	if budget < 1 {
		budget = PostSyncTestopsWindowRepoDaysPerFanout
	}
	// The keys the caps of the take left pending, once its runs committed.
	deferred := 0
	if result.dailyStarted {
		deferred = take.keysDeferred
	}
	if deferred > 0 {
		// One line for each fan-out, counts only: the keys left are pending,
		// and the drain takes them, newest first.
		service.logger.Warn(ctx, synclog.MsgPostSyncTestopsWindowCut,
			synclog.Count(synclog.KeyTestopsWindowRepoDaysTaken, keysTaken),
			synclog.Count(synclog.KeyTestopsWindowKeysDeferred, deferred),
			synclog.Count(synclog.KeyTestopsWindowRepoDaysCap, budget),
		)
		service.observeTouchedDays(jobruntime.PostSyncTouchedDaysTestopsWindowKeysDeferred, uint64(deferred))
	}
	if recorded.Keys > 0 || len(result.started) > 0 || deferred > 0 || len(take.windowPending) > 0 {
		service.logger.Info(ctx, synclog.MsgPostSyncTestopsWindowDays, org, run,
			synclog.Count(synclog.KeyTestopsWindowKeysRecorded, int64(recorded.Keys)),
			synclog.Count(synclog.KeyTouchedDaysDispatched, len(result.started)),
			synclog.Count(synclog.KeyTestopsWindowRepoDaysTaken, keysTaken),
			synclog.Count(synclog.KeyTestopsWindowKeysDeferred, deferred),
			synclog.Count(synclog.KeyTouchedDaysAlreadyStarted, result.alreadyStarted),
			synclog.Flag(synclog.KeyTouchedDaysReadTruncated, take.truncated),
		)
	}
	service.observeTouchedDays(jobruntime.PostSyncTouchedDaysTestopsWindowDaysDispatched, uint64(len(result.started)))
}

// observeTouchedDays adds count to one touched-day counter, when an observer is
// wired.
func (service *NativePostSyncService) observeTouchedDays(event jobruntime.PostSyncTouchedDaysEvent, count uint64) {
	if service.touchedObserver != nil {
		_ = service.touchedObserver.ObservePostSyncTouchedDays(event, count)
	}
}
