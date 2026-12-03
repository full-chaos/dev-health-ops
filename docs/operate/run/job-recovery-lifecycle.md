---
page_id: op-job-recovery
summary: How a job recovers after its worker dies, why recovery is not immediate, and how to tell a working job from a dead one.
content_type: reference
owner: platform-operations
source_of_truth:
  - contracts/jobs/v1/ (kind timeouts and attempt limits)
  - internal/workerservice/river_process.go (River client configuration)
  - internal/jobs/metrics/daily/postgres.go (domain lease behaviour)
  - internal/jobs/workgraph/coalesce.go (materialize coalescing and start bound)
applicability: current
lifecycle: active
---

# Job recovery lifecycle

When a worker dies mid-job — a crash, an OOM kill, a container recreate during
a deploy — the job it was running does not fail. It stays marked `running`,
and recovery happens later, on a schedule that is longer than most operators
expect.

This page explains how long that takes, why, and how to tell the difference
between a job that is working and a job whose worker is already gone.

Use it when work looks stuck but nothing has reported an error. For the
recovery sequence itself, see
[Worker or queue failure](../runbooks/worker-or-queue-failure.md).

For why the two lease layers exist, what identifies one delivery attempt, and
which repair loop covers which failure, see
[Go worker runtime architecture](../../contribute/architecture/go-worker-runtime.md).

## Recovery is gated twice, not once

River rescues jobs stranded in `running` through its maintenance loop, which
runs on the elected leader. Two conditions must **both** be satisfied before a
stuck job is touched:

1. The job has been running longer than `RescueStuckJobsAfter`. This is not
   configured in `internal/workerservice/river_process.go`, so River's default
   of **one hour** applies.
2. The job has been running longer than **its own declared timeout**. River
   ignores a stuck job whose timeout has not yet elapsed, because a job that is
   legitimately still working must never be rescued out from under itself.

So the effective wait is:

```
rescue horizon = max(RescueStuckJobsAfter, kind timeout)
```

The second gate is the one that surprises people. A kind with a two-hour
timeout is not eligible for rescue after one hour — it is eligible after two.

### Current kind timeouts

From `contracts/jobs/v1/`. Check there rather than trusting this table if the
numbers matter to a decision.

| Kind | Timeout | Attempts | Effective rescue horizon |
| --- | --- | --- | --- |
| `investment.materialize` | 7200s | 3 | 2 hours |
| `metrics.daily_partition` | 7200s | 5 | 2 hours |
| `workgraph.build` | 3600s | 4 | 1 hour |
| `metrics.daily_finalize` | 900s | 4 | 1 hour |
| `metrics.daily_dispatch` | 300s | 3 | 1 hour |

A worker killed while running `metrics.daily_partition` leaves that job
untouched for two hours. During that window the job row looks busy, no error is
recorded, and no metric moves.

## The faster signal: domain leases

The job runtime is not the only thing tracking liveness, and it is the slower
of the two.

A worker holding durable work also holds a **lease** on the domain row, and
renews it every `lease/3` while it is alive. For daily metrics the lease is ten
minutes, so renewal happens about every **3 minutes 20 seconds**.

That gives a much sharper death signal:

> A domain row still marked `running` whose `lease_expires_at` is in the past
> means its holder stopped renewing. The holder is dead.

An expired lease is knowable within roughly ten minutes. River's rescue horizon
for the same job may be two hours. **The lease is up to twelve times faster than
the job runtime at telling you a worker died.**

This signal is durable and already in the database. It is not currently surfaced
as a metric or alert.

## Two lease layers, not one

Recovery involves two independent leases, and they answer different questions.

`worker_job_runs` is the semantic execution record for a logical job, separate
from both River and `worker_job_outbox`: queue rows say whether work was
*transported*, while a run row owns the durable idempotency claim, its bounded
lease, the terminal result, and the safe error category. **A retry may reclaim
only an expired lease; a completed or terminal key never invokes the handler
again.**

Beneath it sits the domain lease described above — the partition, finalization,
or request lease that the running work renews.

So a retry can be stopped at either layer, and the two failure modes look
identical from outside:

| Layer | Lease | If it is held when a retry arrives |
| --- | --- | --- |
| Idempotency | `worker_job_runs.lease_expires_at` | The retry is reported as a duplicate success and the handler never runs |
| Domain | `daily_metrics_*`, `work_graph_execution_requests`, `remaining_metric_*` | The retry parks until the lease expires, then reclaims it |

The idempotency layer
still reports a live lease as duplicate success without running the handler, so
a worker killed hard enough to leave that lease behind can still lose its retry.

## The four liveness states

Work that has not completed is in one of four states. They look similar in a
job table and mean very different things.

| State | River job | Domain lease | Meaning | Action |
| --- | --- | --- | --- | --- |
| **Live** | `running` | not expired, renewing | Working normally | None — wait |
| **Stale** | `running` | expired | Worker is dead, rescue horizon not reached | None — River will rescue it |
| **Rescuable** | `running` past its horizon | expired | Eligible now; leader will retry or discard it | None — verify it advances |
| **Dead** | no live job | expired, or no lease at all | Nothing will ever run this | Needs a reclaim sweep |

**Stale and Dead are the pair that gets confused**, and confusing them is
expensive in both directions:

- Treating Stale as Dead and re-enqueuing it double-drives the work, because
  River is still going to rescue the original.
- Treating Dead as Stale means waiting forever for a rescue that will never
  come, because there is no job left to rescue.

The distinguishing question is not "is there a job row" but **"is there a job
that will still run"**.

A job can reach Dead by more than one route: its worker declared success while
another claimant's lease was live, its head terminalized
as a non-success state, or it exhausted its attempts and was discarded. All
three end the same way — a non-terminal row with no live job.

## Diagnosing stuck work

Work in order. Each step narrows which of the four states you are in.

### 1. Is anything actually queued?

```sql
SELECT state, count(*), min(scheduled_at) AS oldest
FROM river.river_job
WHERE state IN ('available', 'running', 'scheduled', 'retryable')
GROUP BY state ORDER BY count(*) DESC;
```

An empty result is an idle system, not a stalled one. Confirm work is expected
before investigating further.

### 2. Is a leader elected?

```sql
SELECT leader_id, elected_at, expires_at FROM river.river_leader;
```

Maintenance — including rescue — only runs on the leader. If `expires_at` is
not advancing, no rescue will happen at any horizon.

### 3. How long has the job been running, against its own timeout?

```sql
SELECT id, kind, state, attempt, max_attempts, attempted_at,
       now() - attempted_at AS running_for
FROM river.river_job
WHERE state = 'running' ORDER BY attempted_at;
```

Compare `running_for` against the kind's timeout in the table above. Below the
horizon, the correct action is to wait.

### 4. Has the holder stopped renewing its lease?

This is the question that actually tells you whether the worker is alive.
Daily metrics, for example:

```sql
SELECT id, run_id, status, lease_expires_at,
       (lease_expires_at < now()) AS lease_expired, updated_at
FROM daily_metrics_partitions
WHERE status = 'running' ORDER BY updated_at;
```

The equivalent lease columns exist on `daily_metrics_runs`
(`finalization_lease_expires_at`), `work_graph_execution_requests`, and
`remaining_metric_partitions`.

An expired lease with a live job is **Stale**. An expired lease with no job is
**Dead**.

### 5. Did the job already end without finishing its work?

```sql
SELECT id, kind, state, attempt, max_attempts, finalized_at,
       left(errors::text, 500) AS errors
FROM river.river_job
WHERE state IN ('discarded', 'cancelled')
  AND finalized_at > now() - INTERVAL '2 hours'
ORDER BY finalized_at DESC;
```

A `discarded` job that exhausted its attempts leaves its domain row
non-terminal forever. Read the `errors` array: attempts that all failed against
an unreachable dependency mean the retry budget was spent on an outage rather
than on real failures.

### 6. Is a downstream chain gated behind it?

A handoff waits on a completion fence, which is written only when its
prerequisite **succeeds**:

```sql
SELECT job_kind, prerequisite_completion_key, status, attempt_count, created_at
FROM worker_job_outbox
WHERE status = 'pending' AND prerequisite_completion_key IS NOT NULL
ORDER BY created_at;
```

`attempt_count = 0` on a fenced row is **not** a staleness signal. Blocked
successors consume no retry attempts by design, so a row blocked for fourteen
hours is indistinguishable from one enqueued a second ago. Judge it by `created_at` and
by the state of the head named in `prerequisite_completion_key`.

A fenced row no longer waits forever. The reconciler's undelivered sweep
terminalizes it once its head can never succeed, or once it has waited past
the ceiling — see
[undelivered outbox rows](#undelivered-outbox-rows) below.

## Superseded investment materializations

One kind is deliberately exempt from the "a fresh run does not supersede a
stuck one" rule below: `investment.materialize` requests written by the
external-ingest bounded recompute.

Each customer-push flush used to enqueue its own materialize request, so a busy
organization queued one request per flush for the same day and the same scope.
The requests were not duplicates in the idempotency sense — each carried its own
correlation and its own request id — but they named identical work, and the
outputs are ReplacingMergeTree rows versioned by `computed_at` that both read
planes `argMax` at query time, so the repeats wasted queue capacity without ever
changing an answer.

The enqueue now **coalesces per (organization, day range, scope)**:

- The key is the request's `org_id`, its `kind`, and its `scope` jsonb compared
  as a value — `from_date` and `to_date` live inside `scope`, so the day range
  is part of the key rather than alongside it.
- A later flush **supersedes** the queued one instead of queueing beside it. The
  older request moves to `state = 'canceled'` in the same transaction that
  writes the new one, which is terminal: alembic 0060's
  `work_graph_execution_terminal_immutable` trigger refuses any later change to
  it.
- Only `pending`, never-claimed requests are superseded. Work already `running`
  keeps its lease and runs to completion.
- Only the enqueuing producer's own requests are superseded, matched on the
  `correlation_id` prefix. A post-sync materialize request can be the
  prerequisite half of a completion fence, so no producer may cancel another's.
- A request whose scope names no `from_date` is **bounded at enqueue time**
  rather than left to inherit the executor's 30-day default at claim time: the
  writer fills in an explicit `from_date` when the scope names a `to_date` to
  compute one from, and pins `window_days` to the 30-day maximum lookback when
  it does not. An unbounded-start materialize request can no longer be enqueued.

What this means when you are diagnosing a queue:

```sql
SELECT state, count(*)
FROM work_graph_execution_requests
WHERE kind = 'investment.materialize'
GROUP BY state ORDER BY state;
```

A growing `canceled` count is coalescing working, not a failure — it is one
superseded request per avoided duplicate. The drain logs each one on its own
line (`external recompute superseded pending investment materialize requests`,
with the superseded ids), and logs a bounded start as a warning
(`external recompute bounded an unbounded investment materialize start`).

The stale River job belonging to a superseded request is left in place on
purpose and **no-ops** when it runs: the claim reports a canceled request the
same way it reports a succeeded one, so the job retires without executing. The
strand repair described above will not resurrect it either — its work-graph
sweep selects only `pending` requests and `running` ones past their lease, so a
`canceled` request is outside every re-arm path.

## Undelivered outbox rows

A handoff gated on a completion fence is invisible to the relay until the fence
exists: the claim query skips it on every tick, it consumes no attempt, and it
carries no error code. A fence is written only when its head **succeeds**, so a
head that fails, is canceled, or never finishes used to leave the whole chain
behind it `pending` with no River job and no trace. Production found 15
`investment.materialize` and 111 `workgraph.build` requests in that state, some
weeks old.

The reconciler now runs an **undelivered sweep** in the same pass as the strand
repair (`internal/joboutbox/undelivered_repair.go`). It selects two kinds of
row:

- a `pending` outbox row whose `prerequisite_completion_key` has no fence;
- a `dead` outbox row whose `work_graph_execution_requests` row is still
  `pending`.

Each row gets exactly one reason from a fixed vocabulary:

| Reason | When | What the sweep does |
| --- | --- | --- |
| `blocked` | The fence is absent, the head can still succeed, and the row has waited less than the ceiling. Also any row whose request is `running` or `ambiguous` — a lease or the ambiguous-repair contract owns those. | Nothing. Counted in the `worker_outbox_reconciler_undelivered_blocked` gauge. |
| `prerequisite_failed` | The head is a work-graph request or daily-metrics run in `failed` or `canceled`. Its fence can never be written. | Cancels the work-graph request, then marks the outbox row `dead`. |
| `prerequisite_expired` | The fence did not arrive within the ceiling, whatever the head's state (still running, `ambiguous`, missing, or a domain the sweep does not read). | Cancels the work-graph request, then marks the outbox row `dead`. |
| `request_terminal` | The work-graph request is already terminal — usually `canceled` by [coalescing](#superseded-investment-materializations) — while its gated row is still pending. | Marks the outbox row `dead`. |
| `delivery_dead` | The outbox row is already `dead` (relay attempts spent, or contract/policy rejected) while its request stayed `pending`. | Cancels the request. The outbox row keeps its own `last_error_code`. |

The **ceiling is 72 hours**, measured from the later of the row's `created_at`
and `scheduled_at`. A post-sync chain finishes in hours, and every later sync
writes its own chain over the same days, so a chain past the ceiling covers
nothing a newer one does not.

The order is the same one coalescing uses: the request goes `canceled`
**first**, then the outbox row goes `dead`. A River cancel without a terminal
request row is re-armed by strand repair; a `canceled` request is outside every
re-arm path and immutable under alembic 0060's trigger. Both writes re-check
that the fence is still absent, so a head that succeeds between the survey and
the write wins. A crash between the two writes leaves a canceled request with a
pending row, which the next pass resolves as `request_terminal`. A canceled
request writes no fence, so the next link of its chain resolves as
`prerequisite_failed` on the following pass.

Only work-graph requests are canceled. A gated row of any other kind
(`metrics.remaining.*`, `metrics.daily_*`) has its outbox row marked `dead`
with the reason, and its domain row is left alone.

A `dead` row is kept by retention as a `worker_job_delivery_abandonments` fact
with the same `last_error_code`.

### Signals

Every resolution logs one line:

```text
msg="outbox undelivered row terminalized" outbox_id=… job_kind=… request_id=… reason=prerequisite_failed request_canceled=true outbox_dead=true
```

Every row the relay itself moves to `dead` also logs one line
(`msg="outbox delivery dead"` with `reason` = `contract_rejected`,
`policy_rejected`, or `river_insert_failed` and the attempt count).

| Metric | Meaning |
| --- | --- |
| `worker_outbox_reconciler_undelivered_outbox_dead_total` | Outbox rows the sweep moved to `dead`. |
| `worker_outbox_reconciler_undelivered_requests_canceled_total` | Work-graph requests the sweep canceled. |
| `worker_outbox_reconciler_undelivered_race_lost_total` | Candidates whose writes both refused because the fence or request changed after the survey. |
| `worker_outbox_reconciler_undelivered_blocked` | Gauge: gated rows still inside the ceiling at the last successful pass. |
| `worker_outbox_reconciler_strand_passes_skipped_idle_total` | Strand-repair passes (the undelivered sweep included) that did not run because the passes before them found nothing. |

The strand repair and this sweep do not run on every reconciler tick. After a
pass that finds nothing the next one waits 2, 4, 8, 16, then at most 30
seconds; any finding, refusal or error puts it back on every tick. A standing
`blocked` level does not count as a finding. While a pass is held back the
gauge above keeps its last value and the counter in the last row rises, so a
flat set of strand counters with that counter moving is an idle repair, not a
stopped one.

### Strand repair counters

The strand repair rearms a delivered outbox row whose domain row is still
unfinished after its River job ended. A candidate it refuses to rearm is
counted, not dropped, so a refusal that climbs while nothing is rearmed is
visible.

| Metric | Meaning |
| --- | --- |
| `worker_outbox_reconciler_strands_rearmed_total` | Stranded daily-metrics and work-graph deliveries the repair rearmed. |
| `worker_outbox_reconciler_provider_unit_strands_rearmed_total` | Provider-unit deliveries rearmed after their River job went terminal while the unit was still dispatching. Kept apart from the line above on purpose. |
| `worker_outbox_reconciler_strand_jobs_skipped_live_total` | Candidates left alone because their River delivery was not terminal. A count that climbs while nothing is rearmed points at a River rescuer that has stopped. |
| `worker_outbox_reconciler_strand_claims_live_total` | Candidates left alone because their idempotency claim was still live. |
| `worker_outbox_reconciler_strand_claims_settled_total` | Candidates left alone because their idempotency claim had already settled. Rearming cannot help here (a fresh delivery is acknowledged as a duplicate), so a non-zero value needs another remedy. |
| `worker_outbox_reconciler_strand_race_lost_total` | Candidates that no longer matched under the phase-3 lock, for example when two replicas contend. |
| `worker_outbox_reconciler_strand_job_identity_total` | Delivered outbox rows whose River job args do not name the row's domain row. |

`strand_job_identity_total` is read-only: the repair cannot rearm such a row,
because the job it points at belongs to something else. The code names an id
reused after a partial restore and a job edited by hand as causes. The strand
surveys bind the job to the domain row, so they never select these rows, and
this counter and its log line are the only trace. One WARN line per row reads
`delivered outbox row points at a river job that does not name its domain row`
with `outbox_id`, `river_job_id` and `job_kind`; it holds ids only, nothing
from the job args. The survey runs at most once every 10 minutes, so the
counter moves in steps. When it is non-zero, take the ids from the log line and
inspect that outbox row and River job by hand. Nothing repairs it for you.

### Relay and loop signals

Help text from the registration, verbatim.

| Metric | Meaning |
| --- | --- |
| `worker_outbox_reconciler_claimed_total` | Outbox rows claimed by the reconciler. |
| `worker_outbox_reconciler_delivered_total` | Outbox rows delivered to River by the reconciler. |
| `worker_outbox_reconciler_retried_total` | Outbox rows scheduled for relay retry by the reconciler. |
| `worker_outbox_reconciler_dead_total` | Outbox rows terminalized by the reconciler. |
| `worker_outbox_reconciler_lease_lost_total` | Outbox claims lost before reconciliation completed. |
| `worker_outbox_reconciler_paused_kinds_skipped_total` | Route kinds a relay step left unclaimed because their route is paused, once per kind per step. |
| `worker_outbox_reconciler_post_repair_contract_rejections_recovered_total` | Post-repair provider contract rejections recovered by the reconciler. |
| `worker_outbox_reconciler_step_failures_total` | Relay.Step failures absorbed by the reconciler loop, including ones that never crossed the readiness degrade threshold. |
| `worker_outbox_reconciler_degraded` | Gauge: whether the reconciler loop has failed its last consecutive Relay.Step calls past the readiness threshold. One success clears it. |
| `worker_outbox_reconciler_up` | Gauge: whether the reconciler loop is currently healthy. |
| `worker_outbox_reconciler_last_success_age_seconds` | Gauge: age of the last successful reconciler step. |

### Counting the class

```sh
dho workers workgraph list-undelivered [--ceiling-hours 72]
```

The command is read-only and uses the sweep's own classification SQL on the
domain pool. It prints one row per `(job_kind, reason)` with its count and the
age of its oldest row, plus `actionable` (everything except `blocked`) and
`blocked` totals. A non-zero `actionable` that does not fall to zero after the
next sweep pass — at most 30 seconds later when the repair is idle — means the
sweep is not running or its writes are refused — read
`worker_outbox_reconciler_undelivered_race_lost_total` and the reconciler log.

## What recovery does not cover

Rescue re-runs a job that still exists. It cannot help when the job itself is
gone. If a domain row is non-terminal, its lease is expired, and no live job
references it, no amount of waiting will recover it — that work needs a reclaim
sweep, not patience.

Equally, a fresh run does not supersede a stuck one. Completion fences are keyed
by run id, and run ids are derived from the organization, day, and generation.
A new run writes a fence that nothing is waiting on, so replaying work does not
release a chain blocked on an older run. The one exception is the coalescing
described under
[superseded investment materializations](#superseded-investment-materializations)
above, and it is deliberately narrow: it supersedes only requests that are still
`pending`, only within one producer, and so only work that nothing is waiting
on.

**Daily metrics has a targeted reclaim sweep**: once
every `daily_partition` River job for a run has failed and been discarded,
nothing re-enqueues work for that run on its own — a fresh
`metrics.daily_dispatch` run of `Dispatcher.Work` still calls the SAME
`PublishPartition` with the SAME `metrics.daily_partition:<id>` outbox dedupe
key, so it silently no-ops. `dho workers metrics daily-redrive --org
<uuid> --from <YYYY-MM-DD> --to <YYYY-MM-DD> --review-evidence "<what you
verified>" --reason <code> --correlation-id <id>` closes this for one org+day window in two ordered steps (
`--review-evidence` is required, with no default — see
[cli-reference](../../reference/cli/index.md#dho-workers-metrics)
for why). It FIRST runs the bulk ledger repair (a Go-native Postgres
transaction on the coordinator role, `internal/jobs/repair`) for every
`running` run in scope, authorizing retry for any `ambiguous`/stuck-`executing`
`metric_compatibility_executions` row; only THEN does it reset any
`failed_permanent` partition back to `failed` and publish a fresh
`metrics.daily_partition` job for every `pending`/`failed` partition in
scope, under a redrive-scoped dedupe key
(`metrics.daily_partition:redrive:<partition_id>:<nonce>`) so the outbox
treats it as new work instead of replaying the original's permanent record.
The order matters: publishing a partition job before the ledger repair lands
just reproduces `ambiguous_refused` on the redriven attempt and re-
terminalizes the partition `failed_permanent`, undoing the reset (see
[cli-reference](../../reference/cli/index.md#dho-workers-metrics)
for the exact env vars and required-order rationale).

**The redrive above does not cover a run stranded one step LATER, after every
partition already succeeded.** `CompletePartition` enqueues the
run's single `metrics.daily_finalize` job exactly once, the instant the last
partition transitions to `succeeded`, under the fixed key
`metrics.daily_finalize:<run id>` — permanently deduped by the outbox like
every other kind here. If THAT job is discarded by River before
`CompleteFinalize` ever runs (e.g. the `Finalize` call
hitting the same memory-bound class that affects partitions), the run
sits `status='running'` forever despite 100% partition success, and
`daily-redrive`'s own stranded-partition predicate never matches it (it
requires at least one non-succeeded partition). `dho workers metrics
daily-finalize --run <uuid>|--all-complete --review-evidence "<what you
verified>" --reason <code> --correlation-id <id>` closes this the same way: a fresh, nonce-scoped
`metrics.daily_finalize:redrive:<run id>:<nonce>` job, published only after
re-verifying under a row lock that the run is still `running`, every
partition is still `succeeded`, and finalization has not already settled.

**The reconciler runs the same redrive by itself once the finalize is lost.**
A run whose finalization stays `pending` for more than 24 hours, with every
partition `succeeded` and nothing written to the run or its partitions in that
time, is redriven by the reconciler's stale-finalize stage when no finalize
job can run for it any more. That means no live River job, no undelivered
outbox row, no delivered row whose River job still exists (the strand repair
owns that one), and no finalize row or job younger than 24 hours. The stage
surveys at most once every 10 minutes, as the queue role, and calls the same
redrive with one run per call, as the domain role. It redrives a never-attempted
finalize only, at most once per run per 24 hours. A `failed` or expired
`running` finalization stays with `daily-finalize`. Its failures never fail the
reconciler step: they are counted in
`worker_outbox_reconciler_stale_finalize_errors_total` and logged at WARN.

A run with **no partition** is never redriven by the stage. After outbox
retention, a run that was materialized empty and then lost its finalize looks
exactly like a run whose dispatch died before it materialized, and a finalize
with no partition ends the run as `no_repositories`. Such runs are counted in
`worker_outbox_reconciler_stale_finalize_standing_no_partitions` and need an
operator.

| Signal | Meaning |
| --- | --- |
| `worker_outbox_reconciler_stale_finalize_redriven_total` | Runs the stage redrove (one INFO line per run). |
| `worker_outbox_reconciler_stale_finalize_errors_total` | Failed survey, level read or per-run redrive (one WARN line each, with its step and class). |
| `worker_outbox_reconciler_stale_finalize_deferred_total` | Candidates left for a later pass because the pass budget ended or two redrives hit their deadline. |
| `worker_outbox_reconciler_stale_finalize_standing_{live,strand_shape,recent,no_partitions}` | Gauges: standing refusals by class at the last pass that read them. A change of `no_partitions` or `strand_shape` is also one WARN line. |
| `worker_outbox_reconciler_stale_finalize_standing_truncated` | 1 when the level read hit its cap of 1000 runs, so the gauges are a floor. |
| `worker_outbox_reconciler_river_job_args_index_ok` | One check at reconciler start: 1 when River's `river_job_args_index` exists and is valid, 0 when it is missing or invalid (one WARN line; the strand surveys then scan). Absent when the check could not run. |

**A stuck finalize LEDGER row defeats a bare republish the same way it
defeats a partition redrive.** The finalize ledger row (`metric_compatibility_executions`,
`operation='finalize'`) can be left `ambiguous`/stuck-`executing` from the
original stranding — the owning process died mid-`Finalize`, or a
progress-having finalize failure never got a human `/repair` call.
Publishing a fresh `metrics.daily_finalize` job into that state is a
guaranteed `JobCancelError ambiguous_refused`, forever, no matter how many
times it's retried: `_reserve_execution` refuses the identical execution
identity regardless of the Go-side run state. `daily-finalize` now repairs
this ledger row for every candidate BEFORE publishing anything, calling the
same bulk-repair endpoint `daily-redrive` already calls for partition rows
(extended to also select `operation='finalize'`) — and aborts the whole
invocation, publishing nothing, if any row's original claim still reads as
live (retry once that claim settles). In this stranded shape the finalize ledger
row, not the Go-side run state, is what blocks the run. See
[cli-reference](../../reference/cli/index.md#dho-workers-metrics)
for the exact command shape, `--all-complete`'s cross-organization sweep,
the ledger-repair ordering, and its telemetry counters.

**Neither of the above covers re-running finalize for a day that already
completed.** `run_daily_metrics_finalize` now also writes
`compounding_risk_daily`(scope='team') and `team_cognitive_load_daily`
exactly once per org/day — a day finalized before that
landed has zero rows in either table, even though its run is a perfectly
healthy `status='succeeded'`. Neither `daily-redrive` (partitions only) nor
`daily-finalize` (only ever touches a run still stuck non-terminal) can
re-execute an already-completed day. `dho workers metrics
finalize-redrive --org <uuid> --from <YYYY-MM-DD> --to <YYYY-MM-DD>
--review-evidence "<why>" --reason <code> --correlation-id <id>` closes this: it transactionally resets an
eligible `'succeeded'` run back to a claimable state (in the same
transaction as the fresh publish) so it can reach `FinalizeHandler.Work`
again at all — `ClaimFinalize` and the ledger claim-row query both hard-require `status='running'`, so a bare republish against
an already-terminal run is a guaranteed no-op — the reset ALSO assigns a
fresh `generation`, or the redriven attempt would reuse the identical
ledger execution identity that already reached `'succeeded'` and get
silently skipped instead of actually recomputing anything. Always start with
`--dry-run` (lists days + current run state, zero writes) before authorizing
the real pass. Every reset writes a provenance row to
`daily_metrics_finalize_redrive_events` (prior state, actor, reason) in the
same transaction as the reset and the publish, and steps `daily-finalize
--all-complete`'s own sweep back from that run WHILE the redrive's own claim
is plausibly still in flight — not permanently: the moment that specific
claim resolves (success or failure), the same completion path that settles
the run also closes this row, and a **failed** redriven finalize reappears
in the sweep immediately, exactly like any other ordinary
discard. A redriven job that never reaches a claim AT ALL — discarded/
cancelled by River, or never delivered into River at all — has no
completion path to close this row either, so `daily-finalize --all-complete`
also runs `ReconcileOrphanedFinalizeRedriveRuns` right before its own sweep,
closing any such row `'closed_orphaned'` once it confirms (via the
queue-control pool) the job is really gone, not merely still in flight. See
[cli-reference](../../reference/cli/index.md#dho-workers-metrics)
for the full command shape, the `--include-succeeded` gate, and why
re-running finalize twice for the same day is safe (argMax dedup).

**Neither of the above covers a day that was never dispatched at all.**
`jobs retry` and `metrics daily-redrive` both recover a run/partition that
was dispatched and then stranded or discarded — they need a row to already
exist. A day sync never ran for, or one whose row aged out of River's
retention, has no row to recover. `dho workers metrics remaining
start --family <family> --day <YYYY-MM-DD> [--to <YYYY-MM-DD>] --org <uuid>
--review-evidence "<why>" --reason <code> --correlation-id <id>` closes this gap for the day-scoped
remaining-metrics families (`complexity`, `dora`, `release_impact`):
`remaining.PostgresStore.StartManualBackfillRun` inserts through the same
`insertRun` path every automatic producer's `StartRunTx` shares, under a
generation derived deterministically from the request's own flags (never
wall-clock time, so a retried invocation is idempotent rather than a
duplicate). This is also the recovery path for a dora day frozen at 0 rows,
since such a day already has a "succeeded" partition — recomputing it needs a
rule the automatic dora trigger deliberately does not apply: an UNAMBIGUOUS
single-day (`backfill_days == 1`) 0-row partition is backfillable regardless
of whether the day has closed, while a non-zero-row day, an in-progress
automatic run, or an AMBIGUOUS multi-day partition whose aggregate can't
prove any one day's own row count are all refused. See
[cli-reference](../../reference/cli/index.md#dho-workers-metrics)
for the full command shape and coverage rule.
