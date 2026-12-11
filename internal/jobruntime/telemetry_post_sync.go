package jobruntime

import (
	"errors"
	"slices"
	"strings"
	"time"
)

// PostSyncFanoutOutcome is the bounded result of NativePostSyncService.Fanout
// deciding whether one completed sync's post_sync job re-drove daily metrics
// (CHAOS-4263, codex adversarial-review round 2). "no_repositories" here
// names the same "nothing published" outcome as DailyMetricsDiscoveryOutcome
// for dashboard continuity, even though at THIS layer it means "this sync had
// no daily-relevant capability" or "no successful sync_run_unit at all" --
// live ClickHouse repository discovery itself happens later, inside the
// daily_dispatch job this outcome would have published, never inside Fanout.
type PostSyncFanoutOutcome string

const (
	PostSyncFanoutOutcomePublished      PostSyncFanoutOutcome = "published"
	PostSyncFanoutOutcomeNoRepositories PostSyncFanoutOutcome = "no_repositories"
	PostSyncFanoutOutcomeError          PostSyncFanoutOutcome = "error"
)

// PostSyncTouchedDaysEvent is the bounded label of the touched-day counter of
// NativePostSyncService.Fanout (CHAOS-8813). Each value counts days or keys,
// never an identifier.
type PostSyncTouchedDaysEvent string

const (
	// PostSyncTouchedDaysKeysRecorded counts the (day, repository) keys that a
	// fan-out recorded from the raw rows of its sync run.
	PostSyncTouchedDaysKeysRecorded PostSyncTouchedDaysEvent = "keys_recorded"
	// PostSyncTouchedDaysDispatched counts the touched days a fan-out started
	// a daily run for.
	PostSyncTouchedDaysDispatched PostSyncTouchedDaysEvent = "days_dispatched"
	// PostSyncTouchedDaysCarriedOver counts the touched days a fan-out left
	// for a later fan-out because of its day budget.
	PostSyncTouchedDaysCarriedOver PostSyncTouchedDaysEvent = "days_carried_over"
	// PostSyncTouchedDaysAlreadyStarted counts the touched days a fan-out
	// skipped because a run of its own generation existed for the day.
	PostSyncTouchedDaysAlreadyStarted PostSyncTouchedDaysEvent = "days_already_started"
	// PostSyncTouchedDaysReadTruncated counts the fan-outs whose read of the
	// touched days hit its bound: older touched days were not seen.
	PostSyncTouchedDaysReadTruncated PostSyncTouchedDaysEvent = "read_truncated"
	// PostSyncTouchedDaysRecordFailed counts the fan-outs that failed before
	// their Postgres transaction because the record or the read failed.
	PostSyncTouchedDaysRecordFailed PostSyncTouchedDaysEvent = "record_failed"
	// PostSyncTouchedDaysMarkFailed counts the fan-outs whose started days
	// stay recorded as touched: each is computed once more.
	PostSyncTouchedDaysMarkFailed PostSyncTouchedDaysEvent = "mark_failed"
	// PostSyncTouchedDaysOverRepositoryLimit counts the pending days a fan-out
	// started no run for because the day has more pending repositories than
	// one run accepts. The day stays pending.
	PostSyncTouchedDaysOverRepositoryLimit PostSyncTouchedDaysEvent = "over_repository_limit"
	// PostSyncTouchedDaysWindowOverBound counts the fan-outs whose window marks
	// (days x repositories) were above the bound. Every mark is still recorded.
	PostSyncTouchedDaysWindowOverBound PostSyncTouchedDaysEvent = "window_over_bound"
	// PostSyncTouchedDaysTakeTimeUnwritten counts the fan-outs whose runs were
	// committed without a take time because the column is absent (a build that
	// runs before its migration). The drain cannot check the mark of such runs.
	PostSyncTouchedDaysTakeTimeUnwritten PostSyncTouchedDaysEvent = "take_time_unwritten"
	// PostSyncTouchedDaysTestopsWindowKeysRecorded counts the (day, repository)
	// keys of the testops window lane a fan-out recorded: the 29 days after the
	// days of the runs a retraction row was written for.
	PostSyncTouchedDaysTestopsWindowKeysRecorded PostSyncTouchedDaysEvent = "testops_window_keys_recorded"
	// PostSyncTouchedDaysTestopsWindowDaysDispatched counts the days of the
	// testops window lane a fan-out started a run for.
	PostSyncTouchedDaysTestopsWindowDaysDispatched PostSyncTouchedDaysEvent = "testops_window_days_dispatched"
	// PostSyncTouchedDaysTestopsWindowKeysDeferred counts the keys of the
	// eligible days of the testops window lane that a fan-out left pending
	// because of a cap (its key budget, its runs, the repositories of one run).
	// The drain takes them.
	PostSyncTouchedDaysTestopsWindowKeysDeferred PostSyncTouchedDaysEvent = "testops_window_keys_deferred"
	// PostSyncTouchedDaysTestopsWindowOverBound counts the fan-outs whose
	// record of the testops window lane was above its bound. Every key is still
	// recorded.
	PostSyncTouchedDaysTestopsWindowOverBound PostSyncTouchedDaysEvent = "testops_window_over_bound"
	// PostSyncTouchedDaysTestopsWindowTakeFailed counts the fan-outs that
	// could not read the pending keys of the testops window lane. The keys stay
	// pending for the drain.
	PostSyncTouchedDaysTestopsWindowTakeFailed PostSyncTouchedDaysEvent = "testops_window_take_failed"
	// PostSyncTouchedDaysTestopsWindowMarkFailed counts the fan-outs whose
	// started testops window keys stay pending: each is computed once more.
	PostSyncTouchedDaysTestopsWindowMarkFailed PostSyncTouchedDaysEvent = "testops_window_mark_failed"
)

// TouchedDaysDrainEvent is the bounded label of the counter of the drain of
// the pending touched days (CHAOS-8846).
type TouchedDaysDrainEvent string

const (
	// TouchedDaysDrainPasses counts the passes that read the pending days.
	TouchedDaysDrainPasses TouchedDaysDrainEvent = "passes"
	// TouchedDaysDrainDaysStarted counts the days a pass started a run for.
	TouchedDaysDrainDaysStarted TouchedDaysDrainEvent = "days_started"
	// TouchedDaysDrainDaysSplit counts the days with more pending
	// repositories than one run accepts that a pass started a part of.
	TouchedDaysDrainDaysSplit TouchedDaysDrainEvent = "days_split"
	// TouchedDaysDrainDaysAlreadyStarted counts the days a pass found a run
	// of its own generation for (a second delivery of its trigger).
	TouchedDaysDrainDaysAlreadyStarted TouchedDaysDrainEvent = "days_already_started"
	// TouchedDaysDrainDaysReturned counts the days with a run that ended
	// without a result (failed, canceled or never ended) and that a pass
	// made pending again.
	TouchedDaysDrainDaysReturned TouchedDaysDrainEvent = "days_returned_to_pending"
	// TouchedDaysDrainDaysSkipped counts the pending days a pass started no
	// run for because their newest runs all ended without a result.
	TouchedDaysDrainDaysSkipped TouchedDaysDrainEvent = "days_skipped_after_failed_runs"
	// TouchedDaysDrainInFlight counts the triggers that started no pass
	// because drain runs of the organization were not ended.
	TouchedDaysDrainInFlight TouchedDaysDrainEvent = "in_flight"
	// TouchedDaysDrainNothingPending counts the passes that found no pending
	// day.
	TouchedDaysDrainNothingPending TouchedDaysDrainEvent = "nothing_pending"
	// TouchedDaysDrainPassFailed counts the passes that failed before their
	// runs were committed. Their days stay pending.
	TouchedDaysDrainPassFailed TouchedDaysDrainEvent = "pass_failed"
	// TouchedDaysDrainMarkFailed counts the passes whose started days could
	// not be marked. The days stay pending and are computed once more.
	TouchedDaysDrainMarkFailed TouchedDaysDrainEvent = "mark_failed"
	// TouchedDaysDrainReadTruncated counts the passes whose read of the
	// pending days hit its bound.
	TouchedDaysDrainReadTruncated TouchedDaysDrainEvent = "read_truncated"
	// TouchedDaysDrainDaysRetried counts the days a pass started one more run
	// for after their newest runs all ended without a result.
	TouchedDaysDrainDaysRetried TouchedDaysDrainEvent = "days_retried_after_failed_runs"
	// TouchedDaysDrainChainStopped counts the passes that started nothing
	// because the mark of the pass before them did not reach the record.
	TouchedDaysDrainChainStopped TouchedDaysDrainEvent = "chain_stopped_mark_missing"
	// TouchedDaysDrainReturnReadTruncated counts the passes whose read of the
	// runs without a result hit its bound.
	TouchedDaysDrainReturnReadTruncated TouchedDaysDrainEvent = "return_read_truncated"
	// TouchedDaysDrainTakeTimeAbsent counts the passes whose triggering run
	// has no take time (a run of a build before the column): its mark cannot
	// be checked and the pass goes on.
	TouchedDaysDrainTakeTimeAbsent TouchedDaysDrainEvent = "take_time_absent"
	// TouchedDaysDrainTakeTimeUnwritten counts the passes whose runs were
	// committed without a take time because the column is absent.
	TouchedDaysDrainTakeTimeUnwritten TouchedDaysDrainEvent = "take_time_unwritten"
	// TouchedDaysDrainStopCheckTruncated counts the passes that checked the
	// marks of the newest unchecked runs only because more of them than the
	// bound ended in the last day.
	TouchedDaysDrainStopCheckTruncated TouchedDaysDrainEvent = "stop_check_truncated"
	// TouchedDaysDrainChecksUnwritten counts the passes that checked runs but
	// could not record it because the column is absent: those runs are read
	// again by the next pass.
	TouchedDaysDrainChecksUnwritten TouchedDaysDrainEvent = "checked_column_absent"
	// The events of the drain of the testops window lane: the same meaning as
	// the event of the touched-day lane they are named after.
	TouchedDaysDrainTestopsWindowPasses       TouchedDaysDrainEvent = "testops_window_passes"
	TouchedDaysDrainTestopsWindowDaysStarted  TouchedDaysDrainEvent = "testops_window_days_started"
	TouchedDaysDrainTestopsWindowDaysReturned TouchedDaysDrainEvent = "testops_window_days_returned_to_pending"
	TouchedDaysDrainTestopsWindowDaysSkipped  TouchedDaysDrainEvent = "testops_window_days_skipped_after_failed_runs"
	TouchedDaysDrainTestopsWindowChainStopped TouchedDaysDrainEvent = "testops_window_chain_stopped_mark_missing"
	TouchedDaysDrainTestopsWindowPassFailed   TouchedDaysDrainEvent = "testops_window_pass_failed"
	TouchedDaysDrainTestopsWindowMarkFailed   TouchedDaysDrainEvent = "testops_window_mark_failed"
	TouchedDaysDrainTestopsWindowKeysDeferred TouchedDaysDrainEvent = "testops_window_keys_deferred"
)

func touchedDaysDrainEvents() []TouchedDaysDrainEvent {
	return []TouchedDaysDrainEvent{
		TouchedDaysDrainPasses, TouchedDaysDrainDaysStarted, TouchedDaysDrainDaysSplit,
		TouchedDaysDrainDaysAlreadyStarted, TouchedDaysDrainDaysReturned, TouchedDaysDrainDaysSkipped,
		TouchedDaysDrainInFlight, TouchedDaysDrainNothingPending, TouchedDaysDrainPassFailed,
		TouchedDaysDrainMarkFailed, TouchedDaysDrainReadTruncated,
		TouchedDaysDrainDaysRetried, TouchedDaysDrainChainStopped, TouchedDaysDrainReturnReadTruncated,
		TouchedDaysDrainTakeTimeAbsent, TouchedDaysDrainTakeTimeUnwritten, TouchedDaysDrainStopCheckTruncated,
		TouchedDaysDrainChecksUnwritten,
		TouchedDaysDrainTestopsWindowPasses, TouchedDaysDrainTestopsWindowDaysStarted, TouchedDaysDrainTestopsWindowDaysReturned,
		TouchedDaysDrainTestopsWindowDaysSkipped, TouchedDaysDrainTestopsWindowChainStopped, TouchedDaysDrainTestopsWindowPassFailed,
		TouchedDaysDrainTestopsWindowMarkFailed, TouchedDaysDrainTestopsWindowKeysDeferred,
	}
}

func postSyncTouchedDaysEvents() []PostSyncTouchedDaysEvent {
	return []PostSyncTouchedDaysEvent{
		PostSyncTouchedDaysKeysRecorded, PostSyncTouchedDaysDispatched,
		PostSyncTouchedDaysCarriedOver, PostSyncTouchedDaysAlreadyStarted,
		PostSyncTouchedDaysReadTruncated, PostSyncTouchedDaysRecordFailed,
		PostSyncTouchedDaysMarkFailed, PostSyncTouchedDaysOverRepositoryLimit,
		PostSyncTouchedDaysTakeTimeUnwritten, PostSyncTouchedDaysWindowOverBound,
		PostSyncTouchedDaysTestopsWindowKeysRecorded, PostSyncTouchedDaysTestopsWindowDaysDispatched,
		PostSyncTouchedDaysTestopsWindowKeysDeferred, PostSyncTouchedDaysTestopsWindowOverBound,
		PostSyncTouchedDaysTestopsWindowTakeFailed, PostSyncTouchedDaysTestopsWindowMarkFailed,
	}
}

func postSyncFanoutOutcomes() []PostSyncFanoutOutcome {
	return []PostSyncFanoutOutcome{
		PostSyncFanoutOutcomePublished, PostSyncFanoutOutcomeNoRepositories, PostSyncFanoutOutcomeError,
	}
}

// ObservePostSyncFanout records the outcome of one post_sync job's decision
// about whether to re-drive daily metrics for its organization (CHAOS-4263,
// codex adversarial-review round 2).
func (collector *MetricsCollector) ObservePostSyncFanout(outcome PostSyncFanoutOutcome) error {
	if !slices.Contains(postSyncFanoutOutcomes(), outcome) {
		return errors.New("post-sync fanout outcome is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.postSyncFanout[outcome]++
	return nil
}

// ObservePostSyncTouchedDays adds count to one touched-day counter of the
// post-sync fan-out (CHAOS-8813).
func (collector *MetricsCollector) ObservePostSyncTouchedDays(event PostSyncTouchedDaysEvent, count uint64) error {
	if !slices.Contains(postSyncTouchedDaysEvents(), event) {
		return errors.New("post-sync touched-days event is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.postSyncTouchedDays[event] += count
	return nil
}

// ObserveTouchedDaysDrain adds count to one counter of the drain of the
// pending touched days (CHAOS-8846).
func (collector *MetricsCollector) ObserveTouchedDaysDrain(event TouchedDaysDrainEvent, count uint64) error {
	if !slices.Contains(touchedDaysDrainEvents(), event) {
		return errors.New("touched-days drain event is not registered")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.touchedDaysDrain[event] += count
	return nil
}

// touchedDaysPendingAge is one report of ObserveTouchedDaysOldestPendingAge.
type touchedDaysPendingAge struct {
	age        time.Duration
	observedAt time.Time
}

// TouchedDaysOldestPendingAgeStaleness is how long the pending age of an
// organization is exported after the last pass of the organization in this
// process. Every worker process runs passes, so the pass that finds the
// organization drained may run in another process, and this one would export
// its last age for ever. A pass of an organization with a pending day runs at
// least once a night in some process, so a reader that takes the highest
// value over the processes sees an organization with a pending day at every
// moment, and one that was drained for at most this long after its drain.
const TouchedDaysOldestPendingAgeStaleness = 25 * time.Hour

func (collector *MetricsCollector) touchedDaysPendingAgeClock() time.Time {
	if collector.touchedDaysPendingAgeNow != nil {
		return collector.touchedDaysPendingAgeNow()
	}
	return time.Now()
}

// ObserveTouchedDaysOldestPendingAge keeps the age of the oldest pending
// touch that the last drain pass of one organization reported. An age of zero
// or less removes the organization: it has nothing pending.
func (collector *MetricsCollector) ObserveTouchedDaysOldestPendingAge(organizationID string, age time.Duration) error {
	if organizationID == "" {
		return errors.New("touched-days pending age has no organization")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if age <= 0 {
		delete(collector.touchedDaysOldestPendingAge, organizationID)
		return nil
	}
	collector.touchedDaysOldestPendingAge[organizationID] = touchedDaysPendingAge{
		age: age, observedAt: collector.touchedDaysPendingAgeClock(),
	}
	return nil
}

func (collector *MetricsCollector) writePostSyncFanout(output *strings.Builder) {
	writeMetadata(output, "dev_health_post_sync_fanout_total", "Post-sync fanout outcomes: whether a completed sync's post_sync job published a daily-metrics re-drive (CHAOS-4263).", "counter")
	for _, outcome := range postSyncFanoutOutcomes() {
		writeUintSample(output, "dev_health_post_sync_fanout_total",
			[]metricLabel{{"outcome", string(outcome)}}, collector.postSyncFanout[outcome])
	}
}

func (collector *MetricsCollector) writePostSyncTouchedDays(output *strings.Builder) {
	writeMetadata(output, "dev_health_post_sync_touched_days_total", "Post-sync fanout touched days: keys recorded from the raw rows of a sync, days a daily run was started for, days left for a later fan-out (CHAOS-8813).", "counter")
	for _, event := range postSyncTouchedDaysEvents() {
		writeUintSample(output, "dev_health_post_sync_touched_days_total",
			[]metricLabel{{"event", string(event)}}, collector.postSyncTouchedDays[event])
	}
}

// writeTouchedDaysDrain renders the counter of the drain passes and the gauge
// of the oldest pending touch (CHAOS-8846). The gauge has no organization
// label: it is the highest age over the organizations whose last pass in this
// process left a day pending, and 0 when none did. A report older than
// TouchedDaysOldestPendingAgeStaleness is not exported. A reader takes the
// highest value over the worker processes. The log line of a pass names the
// organization and is the exact record.
func (collector *MetricsCollector) writeTouchedDaysDrain(output *strings.Builder) {
	writeMetadata(output, "dev_health_touched_days_drain_total", "Drain of the pending touched days: passes, days a daily run was started for, days split, returned to pending or skipped after failed runs (CHAOS-8846).", "counter")
	for _, event := range touchedDaysDrainEvents() {
		writeUintSample(output, "dev_health_touched_days_drain_total",
			[]metricLabel{{"event", string(event)}}, collector.touchedDaysDrain[event])
	}
	var oldest time.Duration
	now := collector.touchedDaysPendingAgeClock()
	for _, report := range collector.touchedDaysOldestPendingAge {
		if now.Sub(report.observedAt) > TouchedDaysOldestPendingAgeStaleness {
			// Not removed here: a scrape holds the read lock only.
			continue
		}
		oldest = max(oldest, report.age)
	}
	writeMetadata(output, "dev_health_touched_days_oldest_pending_age_seconds", "Highest age of the oldest pending touched day over the organizations whose last drain pass in this process, in the last 25 hours, left a day pending; 0 when none did. Read the highest value over the processes (CHAOS-8846).", "gauge")
	writeFloatSample(output, "dev_health_touched_days_oldest_pending_age_seconds", nil, oldest.Seconds())
}
