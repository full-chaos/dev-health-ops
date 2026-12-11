---
page_id: op-rb-operator-commands
summary: Full dho workers operator command inventory -- backfill/redrive, blocked-partition repair, team attribution + ownership repair, workgraph rebuild, full reset -- with the Python-legacy verbs it replaces marked or deleted.
content_type: runbook
owner: platform-operations
source_of_truth:
  - internal/workersctl/main.go
  - internal/workersctl/queue_status.go
  - internal/workersctl/verbs_routes.go
  - internal/workersctl/verbs_metrics_daily.go
  - internal/workersctl/verbs_metrics_remaining.go
  - internal/workersctl/verbs_providersync.go
  - internal/workersctl/org_stdin.go
  - internal/workersctl/cli_helpers.go
  - internal/workersctl/repair_metrics_execution.go
  - internal/workersctl/repair_workgraph.go
  - internal/workersctl/trigger_workgraph.go
  - internal/workersctl/trigger_investment.go
  - docs/go-migration-matrix.md
  - docs/contribute/architecture/team-attribution.md
applicability: current
lifecycle: active
---

# Operator commands for the Go worker stack

Prod runs the Go worker fleet (River-queue based). Celery workers and Beat are not live; see [Worker or queue failure](worker-or-queue-failure.md) and
[Run workers and jobs](../run/workers-and-jobs.md) for the current runtime map.
{: .fc-page-lede }

Every mutating command below is `dho workers` (Go binary; compose service `go-workerctl`, profile
`go-cutover`). **Pull both profiles explicitly before using it** --
`--profile go-cutover --profile go-workers pull -q go-workerctl` -- the default `--profile go-workers pull`
does not include `go-cutover` and a real redrive has already run a stale operator image that silently lacked
a needed subcommand because of this.

Auth: none beyond exec access to a worker pod and its database DSNs -- `dho workers` takes no token. Every
mutation -- the job, queue and route verbs and every write verb below -- requires `--reason <reason_code>` and
`--correlation-id <id>` (not with `--dry-run`, which writes nothing) and writes exactly one
`worker_operator_audits` row before it writes anything else; if that row cannot be written, the command stops with
`audit_unavailable` and changes nothing. Every read-only verb below authorizes the same operator principal before it reads (a refusal answers `unauthorized` and prints nothing) and writes no audit row. `--review-evidence`, where a verb takes it, keeps its own meaning. The
metrics/workgraph repair verbs (`workgraph repair`,
`metrics execution-repair`, bulk `daily-redrive`) run Go-native Postgres transactions on the operator (coordinator)
DB role and need no API bridge. The Python `dev-hops` CLI does not exist. The `dev-hops metrics ...` rows below name the `dho` verb that replaces each one.

Which pod: run every `dho workers` verb, and `dho backfill run`, in a `go-scheduler` or `go-reconciler` pod. `dho workers` needs
`POSTGRES_URI`, `WORKER_DATABASE_URI` and `COORDINATOR_DATABASE_URI` and has no fallback: `resolveDSNRequired` in
`internal/workersctl` stops with `COORDINATOR_DATABASE_URI is required` when the coordinator DSN is missing. Only the
scheduler and reconciler groups hold that DSN. `go-ops` is a River-class group (`internal/platform/dsnclass`): it
refuses the coordinator DSN by design, so a data step run there fails. Do not add the DSN to `go-ops`. A verb that
opens ClickHouse (`metrics daily-marker-backfill`, a real `metrics finalize-redrive`, `metrics testops-slot-recompute`)
also needs `CLICKHOUSE_URI` in the pod you run it in; the chart renders it on every Go worker group, but if the
verb prints `operator_backend_unavailable` with `dsn_key` `CLICKHOUSE_URI`, that pod's value does not reach ClickHouse.

## (a) Daily metrics backfill / redrive per org/day/family

| Command | Source | When to use |
|---|---|---|
| `dho workers metrics daily-start (--org <uuid> \| --org-stdin) --day <YYYY-MM-DD> [--to <YYYY-MM-DD>] [--repo-id <uuid> ...] [--rerun-tag <tag>] [--exclude-family testops_test] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsDailyStart`) | Start a fresh daily-metrics run for an org/day range (optionally repo-scoped) through the same `StartRunTx` coordinator path the automatic post-sync/fixed-schedule fanout uses. Bounded to 31 days per call. `--org-stdin` reads the org id from one stdin line (no org id in argv; for `kubectl exec -i`). `already_covered` is a normal answer. `--rerun-tag` computes a day again that already has this run: see [`metrics daily-start`](../../reference/cli/index.md#metrics-daily-start). `--exclude-family testops_test` computes every family but `testops_test` and leaves its stored rows as they are (the scope is part of the run generation). |
| `dho workers metrics testops-slot-recompute (--org <uuid> \| --org-stdin) --from <YYYY-MM-DD> --to <YYYY-MM-DD> [--repo-id <uuid> ...] [--through <YYYY-MM-DD>] --rerun-tag <tag> [--max-repo-days <n>] [--apply --reason <code> --correlation-id <id>]` | `testops_slot_recompute.go` (`dispatchMetricsTestopsSlotRecompute`) | Compute again the days D .. D+29 of every run with a retired test report slot on a day D in `--from` .. `--to`. Previews by default; `--apply` (needs `--through`) starts one tagged daily run per day (`metrics daily-start --rerun-tag` path). Stops before any write over `--max-repo-days` (default 200, at most 10,000) or a day over 1,000 repositories. See [`metrics testops-slot-recompute`](../../reference/cli/index.md#metrics-testops-slot-recompute). |
| `dho workers metrics daily-redrive --org <uuid> --from <YYYY-MM-DD> --to <YYYY-MM-DD> --review-evidence "<text>" --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsDailyRedrive`) | Repair a run stranded because River discarded every `daily_partition` job dispatched for it. Repairs the compatibility-bridge partition ledger first, then republishes. Bulk path only ever authorizes `retry_safe`, never `confirm_succeeded`. `--review-evidence` is required, free text, no default. |
| `dho workers metrics finalize-redrive --org <uuid> --from <YYYY-MM-DD> --to <YYYY-MM-DD> [--include-succeeded=true\|false] [--dry-run] --review-evidence "<text>" --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsFinalizeRedrive`) | Re-run `metrics.daily_finalize` for a day **already completed**, to backfill fields added later (e.g. `compounding_risk_daily(team)`, `team_cognitive_load_daily` later). `--include-succeeded` defaults **true** -- that's the point of this verb; pass `=false` to restrict to the never-attempted/failed/expired-lease subset instead. `--review-evidence` required unless `--dry-run`. |
| `dho workers metrics generation-repair --org <uuid> --from <YYYY-MM-DD> --to <YYYY-MM-DD> [--dry-run] [--timeout 10m] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsGenerationRepair`) | Restore the scheduled fan-out generation of runs the earlier finalize redrive rewrote to `redrive:<nonce>`. A run id is `uuid5(org\|day\|generation)`, so a row is rewritten only when its own id proves the original generation (fixed-schedule, post-sync, touched-drain, manual-daily; `by_family` in the output counts each); every other row is counted (`not_provable`, `not_settled`) and left alone. Sets `full_org=true` on a restored fan-out row only (as migration 0148 does). Run `--dry-run` first; a second pass repairs nothing. Run `daily-marker-backfill` for the range afterwards. A pass that hits `--timeout` exits 0 with `partial=true` and `resume_from`; rerun with `--from <resume_from>` until `partial` is false. |
| `dho workers metrics partition-recompute (--org <uuid> \| --org-stdin) --from <YYYY-MM-DD> --to <YYYY-MM-DD> --family repo_user_commit [--dry-run] --review-evidence "<text>" --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsPartitionRecompute`) | Repair partitions where ALL partitions succeeded but were computed under a now-known-wrong writer (the `org_id=''` writer bug). Only recovery path for a "succeeded but wrong" partition. `--org-stdin` reads the org id from one stdin line, as for `daily-start`. `--family` is restricted to `daily.SupportedPartitionRecomputeFamilies` (today: `repo_user_commit` only) -- it scopes audit intent, not the recompute blast radius: every family in the partition is recomputed, not just the named one. |
| `dho workers metrics remaining start --family <complexity\|dora\|release_impact> --org <uuid> --day <YYYY-MM-DD> [--to <YYYY-MM-DD>] --review-evidence "<text>" --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_remaining.go` (`dispatchMetricsRemainingStart`) (`internal/jobs/metrics/remaining/manual_backfill.go:77`) | Dispatch a NEW remaining-metrics run for a historical (org, family, day) that was **never dispatched at all** -- outside what `daily-redrive`/`jobs retry` can recover. Bounded to 31 days per call; refuses today and the future (a day still open could race the automatic trigger and double-write). Other families use `trigger-backstop` instead. |
| `dho workers metrics remaining start --recompute --basis <label> --family dora --org <uuid> --day <YYYY-MM-DD> --to <YYYY-MM-DD> [--dry-run] --review-evidence "<text>" --reason <code> --correlation-id <id>` | `internal/workersctl/remaining_recompute.go` (`internal/jobs/metrics/remaining/manual_recompute.go`) | Rewrite the **covered** closed days of the window after a basis change (plain `start` refuses them). Explicit `--to`, at most 31 days, before today. Once per basis and day: a second run is a no-op. A day with no succeeded run with output is `not_covered` and is left alone (run `start` without `--recompute` for it). A day with an automatic run still pending or running is `in_progress`. Run it from a worker pod with the coordinator DSN (go-scheduler or go-reconciler), not go-heavy. Do not run it while a wide post-sync catch-up of the window is expected (duplicate computation, same values). `--dry-run` first. |
| `dho workers metrics remaining trigger-backstop --family <work_item_attribution\|complexity\|dora\|release_impact\|capacity\|recommendations\|membership_backfill> --org <uuid> [--day <YYYY-MM-DD>] [--today] --review-evidence "<text>" [--team <uuid>\|--all-teams] [--window <days>] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_remaining.go` (`dispatchMetricsRemainingTriggerBackstop`) | Trigger a fixed-schedule backstop family NOW instead of waiting for its own occurrence (e.g. work_item_attribution's watermark-driven recompute). `--day` is a **dedup key for the run this becomes, not a compute window** -- work_item_attribution always recomputes from its live watermark regardless of `--day`. Defaults to yesterday UTC; `--today` is required to target today explicitly (coexists with, never suppresses, the schedule's own occurrence -- the two compete for the family's single worker slot, not correctness). `capacity`/`recommendations` require exactly one of `--team`/`--all-teams`; every other family ignores both. `membership_backfill` writes a work-graph build in the same transaction and its run waits for that build to complete, as the nightly `membership_backfill_daily_fanout` does. |
| `dev-hops metrics daily` / `rebuild` | deleted (spec S2) | Run `dho workers metrics daily-start` (the row above). |
| `dev-hops metrics complexity` / `dora` / `capacity` | deleted (spec S2) | Run `dho workers metrics remaining trigger-backstop --family <name> --reason <code> --correlation-id <id>` (the row above). |
| `dev-hops metrics compounding-risk` | deleted | No operator verb. The daily finalize already writes `compounding_risk_daily` nightly. |
| `dho metrics validate-flags` | `internal/metricscli/validateflags.go` | Read-only diagnostic, no write. Safe to run any time. |

Daily-metrics family compute status (source of truth: `internal/jobs/metrics/daily/families.json` +
`docs/go-migration-matrix.md`): all real families are NATIVE (Go computes and writes) **except**
`compounding_risk`'s TEAM scope -- **deleted** if that change is in your build, otherwise still Python at finalize time -- and `team_cognitive_load`'s Python
fallback path (retained but skip-gated). Confirm current status against `families.json` and
`docs/go-migration-matrix.md` before relying on this paragraph; it is prose, not the generated table.

## (b) Blocked/failed partition inspection and repair

| Command | Source | When to use |
|---|---|---|
| `dho workers metrics daily-blocked --org <uuid> [--limit N]` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsDailyBlocked`) | Read-only. List blocked runs for an org with failure reasons, failed/succeeded partition counts. No `--repair` flag exists on purpose. The way out depends on the blocked reason: `daily-redrive` for a partition reason; for `finalize_failed` (the run is `failed`, which no redrive selects), a new run with `daily-start --rerun-tag <tag>`. The old `finalize_failed` row clears from `daily-blocked` at the next nightly reconcile once a later run of the day covers it (full-org, or every repository of the failed run; a reopened later run still covers while it recomputes). |
| `dho workers metrics daily-marker-backfill --org <uuid> --from <day> --to <day> [--dry-run] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsDailyMarkerBackfill`) | Appends `daily_metrics_run_marker` rows so ClickHouse agrees with `daily_metrics_runs` for the range. Idempotent: a second run appends nothing. Use it after a `succeeded/failed` marker append (see `dev_health_daily_metrics_run_marker_appends_total`) and for history. Writes ClickHouse marker rows only, plus one audit row (action `metrics.daily_marker_backfill`) written before the pass starts; `--dry-run` needs no `--reason`/`--correlation-id` and writes no row. See [daily run marker](../../reference/metrics/definitions.md#daily-run-marker-did-the-days-metrics-run-succeed). Both this verb and a real `finalize-redrive` open ClickHouse through the ClickHouse settings of the process they run in (`CLICKHOUSE_URI`, or its `DEV_HEALTH_CH_*` components); when that open fails they print `{"error":{"code":"operator_backend_unavailable","dsn_key":"CLICKHOUSE_URI","detail":"<redacted cause>"}}`. |
| `dho workers metrics list-ambiguous-executions [--org <uuid>]` | `repair_metrics_execution.go:150-220` | Read-only. Lists `metric_compatibility_executions` rows stuck `state='ambiguous'`. Each row's output includes a ready-to-copy `metrics execution-repair` command with `--execution`/`--expected-state`/`--expected-attempt-count` pre-filled. |
| `dho workers metrics execution-repair --execution <uuid> --expected-state <executing\|ambiguous> --expected-attempt-count <N> --resolution <confirm_succeeded\|retry_safe> --review-evidence "<text>" [--output-evidence '<json>'] [--dry-run] --reason <code> --correlation-id <id>` | `repair_metrics_execution.go:29-113` | Per-execution repair when a family's readers would SUM-duplicate on a bulk `retry_safe` (e.g. `file_hotspots`). `confirm_succeeded` requires real `--output-evidence` JSON describing the output that already exists; refused for `retry_safe`. |
| `dho workers metrics daily-finalize --run <uuid> --review-evidence "<text>" --reason <code> --correlation-id <id>` **or** `--all-complete [--limit N] --review-evidence "<text>" --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_metrics_daily.go` (`dispatchMetricsDailyFinalize`) | Repair a run stuck `status='running'` with 100% partitions succeeded whose ONE `metrics.daily_finalize` job was discarded. `--all-complete` only ever touches never-attempted (`finalization_status='pending'`) rows; a run whose finalize already ran needs `--run` individually (a human must confirm it didn't already write real output). |
| `dho workers jobs list [--state <s> ...] [--kind K] [--queue Q] [--limit N]` | `internal/workersctl/verbs_routes.go` (`dispatchJobs`) | Read-only. Generic River job listing (default states: available/retryable/running/scheduled). |
| `dho workers jobs inspect <id>` | `internal/workersctl/verbs_routes.go` (`dispatchJobs`) | Read-only. Full job detail by River job id. |
| `dho workers jobs cancel <id> --reason <code> --correlation-id <id>` / `jobs retry <id> --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_routes.go` (`dispatchJobs`) | Generic job-level cancel/retry, audited via `joboperator.Service`'s Action/audit pipeline (unlike the metrics/workgraph repair verbs, which bypass it -- see each verb's own doc comment). |
| `dho workers workgraph list-ambiguous [--org <uuid>]` | `repair_workgraph.go:77-131` | Read-only. Lists `work_graph_execution_requests` rows stuck `state='ambiguous'` on both the request and its ledger row, unleased. Each row includes a ready-to-copy `workgraph repair` command. |
| `dho workers workgraph list-undelivered [--ceiling-hours N]` | `list_undelivered.go` | Read-only. Counts outbox rows that cannot reach River on their own — pending behind a completion fence that cannot or did not arrive, or dead while their work-graph request stayed pending — grouped by job kind and the reason the reconciler's undelivered sweep assigns. See [undelivered outbox rows](../run/job-recovery-lifecycle.md#undelivered-outbox-rows). |
| `dho workers workgraph repair --request <uuid> --resolution <confirm_succeeded\|retry_safe> --expected-attempt-count <N> --review-evidence "<text>" [--output-evidence '<json>'] [--dry-run] --reason <code> --correlation-id <id>` | `repair_workgraph.go:144-228` | Repair a stuck `workgraph.build`/`investment.materialize` ledger row. Runs as one Postgres transaction on the operator role; no API bridge or repair token. |
| `dho workers sync-runs cancel (--org <uuid> \| --org-stdin) --run <uuid> [--dry-run] [--allow-running] --reason <code> --correlation-id <id>` | `sync_runs_cancel.go` | Cancel one unfinished sync run or backfill of one organization: unfinished units and the run go `failed` with `error_category` `cancelled`, and the run's observers close. Cancels no River job: a queued provider-unit job of a cancelled unit (or of a unit the feature gate failed, in a closed run) completes on its next attempt without work (Info `sync_provider_unit_finished`, `result` `unit_closed`, `closed_by` the unit's category); it writes no domain row. Refuses a unit with a live lease unless `--allow-running`; a repeat call reports `already_terminal` and changes no sync row. See [cancel one unfinished sync run](../configure/workers-and-schedules.md#cancel-one-unfinished-sync-run). |
| `dho workers sync-dispatch-outbox close-backlog [--dry-run] [--batch-size N] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_routes.go` (`dispatchSyncDispatchOutboxCloseBacklog`) | Drain a pre-existing `sync_dispatch_outbox` backlog; the forward reconciler stage only prevents new backlog, it doesn't retroactively clean an existing one. Not org-scoped. |

**`investment.materialize` states.** The handler no longer releases `ambiguous` for this kind.
A cancelled or timed-out run (worker drain, deadline), a network or database error and any error with no
deterministic cause are retried: the handler hands the lease back (`pending`, no claim token, no lease) and
River retries; if that release write fails, the 10-minute lease expiry is the fallback and a WARN names it.
If River spends every attempt, the request stays `pending` and strand repair re-arms it. The request
carries a retry budget of 9 claims (every claim counts, cancelled ones too; three River cycles): the 9th
failing claim ends it `failed` with `failure_class=retry_budget_exhausted` and a `last_retryable_class`
label on the ERROR line. Nothing re-arms a `failed` request; the hourly schedule makes the next one. An
operator reads the ledger `failure_detail` and the ERROR line, fixes the cause, and waits for the next
scheduled request (`dho workers workgraph repair` refuses a `failed` request: it only reopens `ambiguous`
ones). Besides the spent budget, a deterministic cause (a deterministic LLM failure, an invalid scope, window or
provider, an evidence encode error) ends the request `failed`; the ERROR line names a class label (`failure_class`), never provider
text. A `failed` request writes no completion fence, so the `membership_backfill` of the same sync run
(gated on it) is classified `prerequisite_failed` by the undelivered sweep
(`internal/joboutbox/undelivered_repair.go:115-116`) and retired on its next pass, NOT held until the 72 h
ceiling; a later sync run makes a new request. The budget is enforced at claim time too: a claim whose count is
already above the budget (a request whose 9th claim lost its lease) is ended `failed` with
`failure_class=retry_budget_exhausted` before any work runs. `ambiguous` now appears only for a claimed request that does not
match its River envelope. Requests that went `ambiguous` before this change (17 on prod, 2026-10-06) are
not touched by the code: `dho workers workgraph repair` still re-opens one (`retry_safe` is safe for
`investment.materialize`: re-runs skip units already categorised), and a later sync run has already made a
new request over the same window.

Quotes of a crashed rewrite (fixed by a completeness check): the output writes are ordered quotes, repo
effort, investment row LAST, so a crashed first run of a unit leaves no visible partial rows. For a unit that ALREADY
has an investment row (re-categorised because its evidence, the model or `force` changed, or its last status was a
fallback), a crash between the writes leaves the new run's quote and effort rows beside the old investment row. After
a ClickHouse merge, a quote of equal text replaces the old run's quote (the quote key has no run id), so the old row
shows fewer or no quotes, and the effort reader shows the half-written run's effort. **That window, between the
crash and the next request, is unchanged.** What heals it: the investment row records `evidence_quote_count` (the
number of distinct `(source_id, quote)` its run wrote; migration 106), and skip-existing compares it with the quotes
visible under the row's run id before it skips a unit. A unit whose visible quotes differ is rewritten by the NEXT
request (one extra LLM call for that unit), including a force-only rewrite of an unchanged unit and a partial loss
(some of the quotes gone). Limits: a row with no recorded count (written before the migration, or by a run that did
not persist snippets) is treated as complete, never checked and never repaired by this check; a unit is rewritten at
most once per loss (the rewrite records the new count, so the next request skips it again); between a crash and a
ClickHouse merge the old quote is still physically there, so the unit still looks complete and is skipped until the
merge has taken it. Executed in `TestCHAOS8788CrashedRewriteOfAnOlderUnitIsHealedByTheNextRequest`,
`TestCHAOS8788PartialQuoteLossIsHealed` and `TestCHAOS8788UnrecordedAndZeroQuoteUnitsAreComplete` (real ClickHouse and
readers).

Operational limit of the retry budget: if the terminal `Fail` write itself keeps failing (database unavailable),
every claim after the 9th still stops at the claim-time gate without running the executor (it stays capped at 9
runs), but the request's claim count and the ledger count keep growing past 9 and the request stays `running` until a
`Fail` lands.

Related reference (not a command, background): [Job recovery lifecycle](../run/job-recovery-lifecycle.md) --
River only rescues a stuck-`running` job after `max(RescueStuckJobsAfter=1h default, kind timeout)`; a job
"stuck" for less than that is not yet eligible for automatic rescue.

## (c) Team attribution + ownership repair

No dedicated `workerctl` subcommand exists for team-attribution repair specifically; it is recovered by
re-running the sync/work-graph/investment chain below, because attribution is derived at query time from
`work_item_team_attributions` (`ReplacingMergeTree`, `FINAL` + fence read) rather than stored denormalized.

**Snapshot first.** `work_item_team_attributions` is `ReplacingMergeTree(computed_at)` -- ClickHouse's
background merges physically collapse each `ORDER BY` key to its newest version over time, so there is no
way to reconstruct "before" state from the table once merges have run. **Before step 2 below**, snapshot the
per-org primary-source distribution:

```sql
SELECT source, count() FROM work_item_team_attributions FINAL
WHERE org_id = {org} AND is_primary = 1 GROUP BY source
```

Diff it against the same query after step 5. This is a prerequisite, not an optional nicety
(`docs/contribute/architecture/team-attribution.md` §5).

| Command | Source | When to use |
|---|---|---|
| No manual trigger | `internal/workerservice/provider_sync.go`'s work-items dataset case | `work_item_team_attributions` is recomputed automatically: the native Go provider-sync route (river `sync_provider` queue, one work-items case per provider) and webhooks keep it current for every provider, with no operator action needed. `dev-hops sync work-items` does not exist. `dho backfill run` dispatches a provider backfill through the SAME native route rather than recomputing attributions on its own; use `dho workers jobs list --queue sync_provider --kind <kind>` / `jobs inspect <id>` to inspect what the river queue is doing for a given org's units. |
| `dho workers workgraph trigger --org <uuid> [--from <YYYY-MM-DD>] [--to <YYYY-MM-DD>] --review-evidence "<text>" [--dry-run] --reason <code> --correlation-id <id>` | `trigger_workgraph.go:98-283` | Step 3: enqueue a fresh `workgraph.build` request through the same `workgraph.RequestWriter.WriteTx` path the automatic post-sync/scheduled producers use. |
| `dho workers investment trigger --org <uuid> [--from <YYYY-MM-DD>] [--to <YYYY-MM-DD>] [--rerun-tag <tag>] --review-evidence "<text>" [--dry-run] --reason <code> --correlation-id <id>` | `trigger_investment.go` | Step 4, native path: enqueue a fresh `investment.materialize` request through the native executor. The request key is org + window (+ `--rerun-tag`). An identical earlier request prints `"status":"duplicate"` and exits 1 (nothing enqueued); `"status":"started"` exit 0 means a new job exists. Pass a new `--rerun-tag` to recompute the same window on purpose. Drops every flag with no Go-side equivalent (`--window-days`, `--repo-id`, `--team-id`, every LLM flag, `--force`, `--persist-evidence-snippets`, `--allow-unscoped`, `--analytics-db`/`--db`) -- only an org id and an optional `--from`/`--to` window exist on the request. |
| `dho workers providersync retire-linear-pseudo-projects [--org <uuid>] [--dry-run] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncRetireLinearPseudoProjects`)  | One-time cleanup of `{org_id}:linear:{team_key}` pseudo-project rows in `projects`. Destructive (physical delete), authorized before any ClickHouse call is attempted. |
| `dho workers providersync retire-stale-linear-project-ownership [--org <uuid>] [--dry-run] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncRetireStaleLinearProjectOwnership`) | One-time cleanup of stale `team_project_ownership` rows still stamped with the old team-key `project_key`. Destructive, same authorization gate as the pseudo-projects cleanup. |
| `dho workers providersync retire-jira-key-projects [--org <uuid>] [--dry-run] --reason <code> --correlation-id <id>` | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncRetireJiraKeyProjects`) | One-time cleanup of the Jira `projects` rows whose id was built from the project key (`{org_id}:jira:{KEY}`). Destructive (physical delete), same authorization gate as the pseudo-projects cleanup. Deletes a row only when the same organization has a native-id row with the same project key; refuses with `no_native_jira_project_rows` when the scope has no native-id Jira project row. Prints counts only. **Order:** deploy the version that writes native Jira project ids, wait for one Jira team-autoimport sync, run with `--dry-run`, read the counts, then run. The sync closes the ownership rows on the key-built id only when its snapshot is complete (every page of the Jira project search read, the legacy links table read): a `jira_team_catalog_ownership_snapshot_incomplete` or `jira_atlassian_teams_project_links_unreadable` warning in the worker log means those rows are still open, and the next complete sync closes them. In production it runs only from a reviewed pin sheet. |
| `dho workers providersync retire-jira-project-as-team --org-stdin [--dry-run] --reason <code> --correlation-id <id>` (organization id on stdin) | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncRetireJiraProjectAsTeam`) | Retires the Jira project-as-team rows of one organization now, with the function every Jira team-catalog run calls: the teams go inactive, their open ownership, membership and derived repository ownership rows are closed. Nothing is deleted. Counts only; no organization id in the output. |
| `dho workers providersync carry-team-ids --org-stdin [--dry-run] --reason <code> --correlation-id <id>` (organization id on stdin) | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncCarryTeamIDs`) | Moves the bare team ids of one organization to the provider-prefixed form now, with the function that runs before every write path of a prefixed team id: new team rows, old rows inactive, open links moved with their first `valid_from`. Nothing is deleted. Computed attribution rows are not rewritten (the recompute follows). Counts only; no organization id in the output. |
| `dho workers providersync compact-ownership-intervals (--org-stdin \| --all-orgs) [--batch-size <n>] [--timeout <duration>] [--progress-every <n>] [--apply --workers-paused [--quiet-seconds <n>] --reason <code> --correlation-id <id>] [--restore-run <run_id>]` | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncCompactOwnershipIntervals`) | One-time compaction of closed ownership intervals left by the old per-sync writer: merges each run of adjacent closed intervals of one shape into one, drops the tombstones that cover no instant, proves the owner-at-T answers are identical before it deletes. **Dry by default; `--apply` deletes rows.** Backup table `<table>_compaction_bak`; `--restore-run` puts a run back. Counts only. In production it runs only as a pin data step dry run first. |
| `dho workers providersync drain-removed-dependencies (--org-stdin \| --all-orgs) [--retain-days <n>] [--apply --workers-paused [--quiet-seconds <n>] --reason <code> --correlation-id <id>] [--restore-run <run_id>]` | `internal/workersctl/verbs_providersync.go` (`dispatchProvidersyncDrainRemovedDependencies`) | Deletes the blocking `work_item_dependencies` rows the provider no longer reports and that were last seen before the retention (default 90 days, floor 30); proves the blocked intervals inside the retention are unchanged before it deletes. **Dry by default; `--apply` deletes rows.** Backup table `work_item_dependencies_drain_bak`; `--restore-run` puts a run back. Counts only. In production it runs only as a pin data step dry run first. |
| Team membership resolution (admin override layer) | `docs/contribute/architecture/team-attribution.md` | Not a CLI command. Admin panel `/org/admin/identities` writes `identities.team_ids`; `teams.manual_members` is the admin-exclusive override roster. No CLI mutation path exists. |

**Team-attribution recovery order** (`docs/contribute/architecture/team-attribution.md` §5): (1) merge +
deploy the mechanism, (2) confirm ALL providers' work-items ingestion is current (automatic via native
provider sync -- `dho backfill run` if a specific window needs forcing), (3) `workgraph trigger`, (4)
`investment trigger`, (5) verify via the query-time join (coverage %, chord). Ingestion does **not** fan out
to work-graph or investment automatically; both must be triggered explicitly.

Attribution precedence (for diagnosing a "wrong team" symptom): repo/project ownership → 2-layer membership
resolution (admin override in `identities`/`teams.manual_members`, else provider-imported
`team_memberships`) → `linked_issue` inheritance → `author_membership` → `manual_fallback`.
9 total precedence tiers; `docs/contribute/architecture/team-attribution.md` §0.1/§0.2 is authoritative.

## `dho workers` on Kubernetes: the one-off operator Pod

`dho workers` needs `COORDINATOR_DATABASE_URI`. The chart gives that DSN only to the
coordinator groups, `reconciler` and `scheduler` (`deploy/helm/dev-health/templates/go-workers.yaml:4`,
`:317-318`). Every other group gets it blank (`go-workers.yaml:297-303`; the names are in
`dev-health.goWorkerDSNNames`, `templates/_helpers.tpl:1223-1225`). An exec in a worker pod such as
go-heavy therefore stops with `{"error":{"code":"configuration_error","detail":"COORDINATOR_DATABASE_URI is required"}}`.
The coordinator pods do carry both the binary and the DSN, but they run their own pinned build, which may
not have the verb or the fix you need, and they are serving pods.

**Solution: one one-off Pod per verb** . Build it from the LIVE
Deployment of the build that has the verb (go-heavy below), not from a hand-written manifest:

- namespace `dev-health`;
- image: the exact `ghcr.io/full-chaos/dev-health-go-operator@sha256:<digest>` of that Deployment
  (check that the digest is the build you need before you apply);
- the Deployment's `serviceAccountName`, `env`, `imagePullSecrets`, pod and container
  `securityContext` and `resources`, copied unchanged; from `envFrom` only the `configMapRef` entries
  (a `secretRef` entry, for example from `goWorkers.extraEnvFrom`, would pass a whole Secret into the Pod:
  the generator refuses it, so add a needed key by `secretKeyRef` instead);
- plus `COORDINATOR_DATABASE_URI` from Secret `dev-health-ops-go-pgbouncer`, key `COORDINATOR_DATABASE_URI`,
  by `secretKeyRef` (the key the coordinator groups use). Never put a DSN in args, flags or a file;
- labels: `app.kubernetes.io/name: ops`, `app.kubernetes.io/instance: dev-health`,
  `app.kubernetes.io/component: go-worker` (the pgbouncer NetworkPolicies admit this component), and
  `dev-health.io/worker-group: operator-oneoff`, so no ReplicaSet adopts the Pod;
- no container ports and no probes; `restartPolicy: Never`; `activeDeadlineSeconds: 3600`;
- `args` = the `dho` verb (the image `ENTRYPOINT` is `/usr/local/bin/dho`, `docker/go-worker.Dockerfile:118-121`).

```bash
kubectl -n dev-health get deploy dev-health-ops-go-heavy -o json > heavy.json
python3 - heavy.json r4-org1 '["workers","metrics","finalize-redrive","--org","<uuid>","--from","<YYYY-MM-DD>","--to","<YYYY-MM-DD>","--dry-run"]' > pod.json <<'EOF'
import sys, json
d = json.load(open(sys.argv[1])); name, args = sys.argv[2], json.loads(sys.argv[3])
ps = d["spec"]["template"]["spec"]; c = ps["containers"][0]
assert all(set(x) <= {"configMapRef", "prefix"} for x in c.get("envFrom", [])), "envFrom holds a non-ConfigMap source: refuse"
env = [e for e in c.get("env", []) if e["name"] != "COORDINATOR_DATABASE_URI"]
env.append({"name": "COORDINATOR_DATABASE_URI", "valueFrom": {"secretKeyRef": {"name": "dev-health-ops-go-pgbouncer", "key": "COORDINATOR_DATABASE_URI"}}})
labels = {k: v for k, v in d["spec"]["template"]["metadata"]["labels"].items()
          if k in ("app.kubernetes.io/name", "app.kubernetes.io/instance", "app.kubernetes.io/component")}
labels["dev-health.io/worker-group"] = "operator-oneoff"
json.dump({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "dev-health", "labels": labels},
  "spec": {"restartPolicy": "Never", "activeDeadlineSeconds": 3600, "serviceAccountName": ps.get("serviceAccountName"),
           "imagePullSecrets": ps.get("imagePullSecrets", []), "securityContext": ps.get("securityContext", {}),
           "containers": [{"name": "dho", "image": c["image"], "imagePullPolicy": "IfNotPresent", "args": args,
                           "env": env, "envFrom": c.get("envFrom", []), "securityContext": c.get("securityContext", {}),
                           "resources": c.get("resources", {})}]}}, sys.stdout)
EOF
```

Before `kubectl apply`, check that no selector in the namespace matches the Pod labels: every
Deployment, ReplicaSet, StatefulSet, DaemonSet and Job `spec.selector` (matchLabels and
matchExpressions), and every Service `spec.selector`. Any match = do not apply. Then:

```bash
kubectl -n dev-health apply -f pod.json
# wait for .status.phase Succeeded or Failed
kubectl -n dev-health logs r4-org1 > r4-org1.log   # keep the log as the record
kubectl -n dev-health delete pod r4-org1
```

Use the `dev-health-go-operator` image (the one prod pins for every dho service). Both the `operator`
and the `dho` targets stage `contracts/jobs/v1`, `contracts/sync-dispatch/v1` and
`deploy/go-workers/deployment.json` (`docker/go-worker.Dockerfile:62-98`); a target without them stops
the CLI: a missing job or sync-dispatch registry with `{"error":{"code":"contract_registry_invalid"}}` and a
missing `deploy/go-workers/deployment.json` with `{"error":{"code":"deployment_contract_invalid"}}`
(`internal/workersctl/main.go:298-313`). The runtime is distroless (no shell), so the Pod takes one verb: one Pod per verb, and
one org per Pod.

**Required**: `--review-evidence` is REQUIRED on trigger verbs **even with `--dry-run`** (unlike `finalize-redrive` where dry-run omits it). Never use `--daily-redrive` on already-succeeded days.

## (d) Workgraph rebuild (issue-PR links, operational edges, pr_commit)

| Command | Source | When to use |
|---|---|---|
| `dho workers workgraph trigger ...` | `trigger_workgraph.go:98-283` | Enqueue a FRESH `workgraph.build` request through the same coordinator path the automatic producers use, instead of a second, unguarded Python compute. |
No legacy `dev-hops` rows remain here: `dev-hops work-graph build` (`work_graph/runner.py`'s `run_work_graph_build`) does not exist (`WorkGraphBuilder.build()` is a 0-stats no-op). `dev-hops investment materialize` does not exist; it was a separate, direct-Python-compute entry point from the native `investment.materialize` River kind. Use `workgraph trigger` / `investment trigger` above.

See §(c) above for the full ordered recovery sequence these two commands participate in.

## (e) Sync / re-ingest from providers

Provider sync raw ingestion is essentially 100% NATIVE for every provider/dataset pair (github, gitlab,
jira, linear, launchdarkly, pagerduty -- see `docs/go-migration-matrix.md` SYNC's generated table; the one
exception is jira team-membership auto-import, still Python). `dho sync <git|prs|blame|
cicd|deployments|incidents|security|tests|teams>` runs the same native Go provider routes in-process,
in your terminal session, with no scheduler. `work-items` has NO CLI verb at all
-- it is synced automatically by the native provider-sync route and
by webhooks; use `dho backfill run --config-id <uuid>` to force a window.

Run `dho sync <target> --help` for the exact current flag syntax before using it in prod.

Incremental-window/backfill semantics (watermarks, heavy-dataset window ratchet, corrupt-watermark recovery)
are documented in [Ingestion and backfills](../run/ingestion-and-backfills.md), which describes planner
behavior rather than giving concrete invocations.

## (f) Full reset / recompute from scratch

**No single "wipe and re-sync" command exists.** Every command above is scoped to an (org, day-range[,
family]) tuple. **Not rehearsed, no timings** -- this is a composed sequence assembled from the commands
above, not a tested runbook. Dry-run it against a non-prod target first.

### Corrective-run sequence after a metric defect fix

After fixing a defect in daily metrics computation, run this sequence to backfill affected days:

1. Deploy the fix (native path, new River kind).
2. `metrics daily-redrive --org <uuid> --from <date> --to <date> --review-evidence "..." --reason <code> --correlation-id <id>` — repair runs stranded by River discard.
3. `metrics finalize-redrive --org <uuid> --from <date> --to <date> --review-evidence "..." --reason <code> --correlation-id <id>` — re-run finalize for already-completed days, backfilling new fields (e.g., new investment dimensions). **Pass `--include-succeeded=true` explicitly** (it is the default, but makes intent clear).
4. `workgraph trigger` then `investment trigger` per §(c) — re-derive work graph and investment tables against corrected metrics.
5. Verify via readback queries.

### Full reset (wipe + re-sync)

1. `migrate` (Alembic + ClickHouse) → `go-river-provision` (grants) → `go-river-migrate` (River schema) →
   `go-contractcheck` → workers/reconciler/scheduler/stream runners. This ordering is a dependency chain, not
   a convention -- see [Run workers and jobs § Deploy the Go fleet in order](../run/workers-and-jobs.md#deploy-the-go-fleet-in-order).
2. Re-run `dho sync <dataset>` (or the native sync-dispatch path directly) per provider, per org --
   raw ingestion, native.
3. `metrics daily-start` (or the automatic post-sync fanout) per org/day-range -- daily metrics, mostly
   native.
4. `workgraph trigger` then `investment trigger` -- per
   §(c)'s ordering, with the snapshot-first step from §(c) taken before step 2.
5. Team ownership/attribution falls out of steps 2-3 automatically (native `sync.team_repo_ownership_derivation`);
   admin overrides in `identities`/`teams.manual_members` are **not** re-derivable from providers and must
   be re-entered by hand.

### Note on ClickHouse ReplacingMergeTree

`work_item_team_attributions` uses `ReplacingMergeTree(computed_at)`. **Every query reading this table must include `FINAL`** to get the true latest row per key:

```sql
SELECT ... FROM work_item_team_attributions FINAL WHERE ...
```

Without `FINAL`, ClickHouse returns an arbitrary version of rows with the same `ORDER BY` key until background merges physically collapse them. A query that omits `FINAL` can show row-count mismatches. Go-side queries include it.

**Not re-derivable on a wipe** (found, not exhaustive -- back these up separately if a wipe is ever planned):

- **Admin-authored team-attribution overrides**: `identities.team_ids` and `teams.manual_members` (ClickHouse,
  not Postgres) -- written only through `/org/admin/identities` and the admin Identities screen /
  drift-approval flow, never by any sync/import path.
- **Minted service credentials** (`internal_service_credentials`) -- not sync-derived data. Nothing mints a row
  there any more (the `service-credentials` verbs are gone), and a migration has dropped the table (the restore floor is
  on the Backup and restore page).
- **Audit history / operator action log** (`joboperator.Service`'s Action/audit pipeline records) -- no
  provider re-sync recreates a record of past operator interventions.
- **Historical ledger state** (`daily_metrics_partitions`/`daily_metrics_runs`/`metric_compatibility_executions`)
  -- process bookkeeping, not reconstructible from providers; a fresh compute gets a different
  run/partition/execution id lineage.

Everything else (raw provider entities, computed daily/remaining metrics, team ownership derivation,
workgraph edges, investment quotes) is re-derivable, since sync/metrics/ownership/workgraph/investment are
all on native or bridge-triggerable recompute paths today.

## See also

- [Worker or queue failure](worker-or-queue-failure.md) -- symptom-driven triage and recovery.
- [Run workers and jobs](../run/workers-and-jobs.md) -- starting/rolling out the Go worker fleet itself.
- [Job recovery lifecycle](../run/job-recovery-lifecycle.md) -- when River rescues a stuck job on its own.
- [Team attribution architecture](../../contribute/architecture/team-attribution.md) -- precedence tiers and
  the full recovery narrative.
- [Backup and restore](../maintain/backup-and-restore.md) -- `scripts/backup-standing.sh` covers the
  local/dev standing stack only; it explicitly must never be run back onto the live standing stack, and a
  live-prod restore is not yet scripted.
