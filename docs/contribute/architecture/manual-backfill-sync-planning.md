---
page_id: con-manual-backfill-sync-planning
summary: How a manual Sync Now or Backfill request reaches the Go scheduler planner instead of Python's plan_sync_run, and the rollout flag that scopes it to planner-managed configs only.
content_type: architecture
owner: engineering
source_of_truth:
  - internal/scheduler/sync/backfill_planner.go (BuildBackfillPlan)
  - internal/scheduler/sync/materializer.go (loadMaterializationPlan's sync_manual_triggers lookup, Materialize's mode routing)
  - internal/pgmigrate/baseline/head.json
  - internal/api/syncadmin/manual_trigger.go (the Go trigger and backfill routes)
  - internal/synchandoff/handoff.go (Mint, Wait)
applicability: current
lifecycle: active
---

# Manual Sync Now + Backfill planning architecture

A manual "Sync Now" or an operator/admin Backfill request is planned
in the Go scheduler -- for **planner-managed configs only** -- behind a rollout flag, reusing the
same occurrence identity space and pickup path a cron tick already uses.
{: .fc-page-lede }

## Scope: planner-managed parent configs only

A non-planner-managed config (a child config pinned to one explicit
`source_id`) still plans via the unchanged, untouched `plan_sync_run` call.
The routing decision lives in one place --
`create_sync_execution_trigger` (`execution_trigger.py`) checks
`config.planner_managed AND SYNC_GO_MANUAL_BACKFILL_PLANNER_ENABLED` (env
flag, permanently on) before choosing the Go hand-off branch over the
pre-existing in-process call. It is also enforced structurally, not just by
that routing check: `NativeMaterializer.Materialize`'s own eligibility gate
rejects any occurrence whose `ConfigPlannerManaged` is false
(`ErrOccurrenceIneligible`), so a routing bug cannot silently mis-plan a
child config through the Go path -- it can only fail loud. Porting the
non-planner-managed case is tracked separately.

## The seam: one new table, one reused table

`scheduled_sync_occurrences` (migration 0050) already holds the stable
identity and plan links for a cron-minted occurrence, and the Go
reconciler's pickup query (`internal/scheduler/sync/occurrence_reconciler.go`'s
`dueOccurrenceKeysSQL`/`lockPendingOccurrenceSQL`) is producer-agnostic --
it does not care whether Python or Go inserted the row. The manual path reuses
this table verbatim for a manual/backfill occurrence and adds exactly one
new table, `sync_manual_triggers` (migration 0118), 1:1 with one occurrence:
the mode override (`incremental`/`full_resync`/`backfill`) and, for
backfill, the selector (`since`/`before`/`source_ids`/`dataset_keys`) and
`triggered_by` (`manual`/`backfill`) that carries through verbatim to the
resulting `sync_runs.triggered_by`.

`loadMaterializationPlan` (`materializer.go`) looks up this table by
occurrence_id before deciding mode or eligibility. Finding a row makes its
mode authoritative over the config's own persisted `sync_options`, and
skips the `schedule_cron`-required check entirely -- this is what makes an
intentionally UNSCHEDULED, planner-managed config eligible for a manual
trigger at all (the motivating case: an unscheduled Jira config with no
explicit repo/project scope). Finding no row leaves every check exactly as
it was for an ordinary cron tick.

## The planner: BuildBackfillPlan

`BuildScheduledPlan` explicitly rejects backfill mode
(`ErrBackfillScheduled`). `BuildBackfillPlan` (`backfill_planner.go`) is its
pure sibling, porting Python's `_build_planned_units` +
`_resolve_windows`'s BACKFILL branch (`_backfill_windows`/
`_chunk_to_window`) and both family folds
(`_build_work_item_family_units`/`_build_fold_family_units`) for the one
real difference backfill introduces: a dataset's window resolution can fan
out into many chunked windows (one `PlannedUnit` each, via `ChunkDateRange`)
instead of the single watermark-derived window every other mode plans. It
is verified against the live Python planner (parity oracle,
`planner_oracle_test.go::TestBuildBackfillPlanMatchesLivePythonPlanner`),
not just a hand-copied expectation table.

`Materialize` routes `Mode == "backfill"` to `BuildBackfillPlan` and every
other mode to `BuildScheduledPlan`, unchanged.

## Deterministic IDs: no pre-created JobRun

Go derives `job_run_id`/`sync_run_id` deterministically from `occurrence_id`
(`deterministicMaterializationIDs`, `uuid.NewSHA1` under a fixed namespace
UUID) -- the same derivation a cron-minted occurrence already used. Python's
Go hand-off branch (`_create_go_manual_sync_execution_trigger`) therefore
does **not** pre-create a `JobRun` row the way the legacy in-process path
does (`ensure_pending_sync_job_run`): there is nothing for a
pre-created id to match, and Go's `persistDomainGraph`/`persistCoordinatorGraph`
write the real rows once the occurrence reconciles.

## The response contract: bounded, async-native await

The admin router commits the occurrence + trigger insert, then bounds the
wait on Go materializing it via `await_sync_execution_trigger_materialized`
(modeled on `await_reference_discovery_terminal`'s typed-outcome shape, but
deliberately **not** using its blocking `time.sleep` mechanism: this
function runs inside the admin router's real async request/response cycle,
where a blocking sleep would stall the whole event loop for every
concurrent request, not just this one -- it uses `asyncio.sleep` between
short `session.run_sync` reads instead). Three outcomes:

- **materialized** -- the same `sync_run_id`-present response shape the
  in-process path already returns.
- **pending** (deadline, `SYNC_MANUAL_TRIGGER_AWAIT_SECONDS`, default 10s)
  -- `{"status": "pending", "occurrence_id": ...}`, never an error; the
  occurrence keeps reconciling in the background.
- **failed** -- Go quarantined the occurrence (identity conflict or retry
  exhaustion) -- a client-visible failure, never folded into a silent
  pending.

## Known limitation, ported anyway

Python's `_is_non_project_jira_source` guards against a
legacy-shape Jira source row (`external_id` literally `"jira"`, no
explicit-project-scope marker) that is guaranteed to 400 against Jira's
work-items route. This guard predates the manual path's own source discovery and
such rows already exist in production (and locally) independent of who
wrote them, so it is ported here too, as `PlanSource.NonProjectJiraSource`
-- resolved by `loadPlanSources` (which has the DB access the check needs)
and read by the otherwise-pure planner as a plain bool.

## The Go admin routes

`POST /api/v1/admin/sync-configs/{config_id}/trigger` and `.../backfill` are
served by the Go api (`internal/api/syncadmin`), on the same seam the
integration sync and backfill routes use: `internal/synchandoff` writes the
`scheduled_sync_occurrences` row and its `sync_manual_triggers` payload in one
transaction (with the config's sync job marker and the coverage projection
invalidation) and waits a bounded time for the scheduler's plan. The two rows
are written by the database function `public.mint_sync_manual_trigger`
(migration 0172), the one write path of `sync_manual_triggers`: it re-reads the
configuration and its sync job by id and organization and applies the same
source-scope rule as the Go guard before it writes. The guards run
in Python's order: the config (404), the canonical-incident gate (403), paused
(409), the tier limit (the trigger's `max_work_items`, read from ClickHouse; the
backfill's `backfill_days`), and the credential preflight (409, or 400 for a
credential row that is missing); then the hand-off. The wait is
`SYNC_MANUAL_TRIGGER_AWAIT_SECONDS` (default 10s) and answers `failed` (a
quarantined occurrence), `pending`, `disabled` or `triggered` for the trigger.
The backfill does not wait for the plan: it writes the occurrence, its manual
trigger and its `backfill_jobs` history row in one transaction and answers 202
`accepted` with `backfill_job_id` and `occurrence_id` at once, however wide the
window. The job's `celery_task_id` is `occurrence:<id>` until the scheduler
plans the occurrence; the job reads resolve it to the run (one query on the
occurrence id and the caller's org), so progress shows once the plan exists. An
optional `Idempotency-Key` header (1 to 128 characters of letters, digits and
`.-_:`) makes a repeat return the same job and write nothing. With
`SYNC_RUN_MAX_UNITS` set, a window and scope whose unit floor (sources times
14-day windows) is over it is refused 422 at submit. The api role holds INSERT
on `backfill_jobs`, and the trigger's work items count needs SELECT on
ClickHouse `work_items` for the api login. ClickHouse unreachable allows the
sync with a warning log and the `devhealth_sync_work_items_limit_open_total`
counter (the tier cap is not enforced for that request); an ACCESS_DENIED or
AUTH_FAILED answer (a login without the grant) fails closed with an error log.

`POST /api/v1/admin/integrations/{integration_id}/backfill` answers the same
way: it writes the occurrence and its manual trigger in one transaction and
answers 202 `accepted` with `occurrence_id` and `task_id` (`occurrence:<id>`) at
once, never `sync_run_id` or `total_units`; the occurrence is the handle to the
run the scheduler plans. It writes no `backfill_jobs` row and takes no
`Idempotency-Key`. A window whose since is not before its before is refused 400
and an over-cap window 422 (`SYNC_RUN_MAX_UNITS`, the same check and text as the
sync config route), both before any write. The integration sync trigger still
waits for the plan.

Named divergences from the Python routes: a configuration that is neither
planner-managed nor pinned to one source (which Python plans in process) is
refused with 409 and nothing written, the same ruling as the integration routes;
an infrastructure failure past the guards answers 503 with Go's own error text;
the request bodies follow the pydantic models (`date`, `AwareDatetime`) of the Python routes, which were pinned to pydantic's datetime grammar by executed oracles before the Python api was removed.
