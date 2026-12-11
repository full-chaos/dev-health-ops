---
page_id: con-go-worker-runtime
summary: How the Go worker fleet is partitioned into database roles, leases, deliveries, and repair seams, and which of those boundaries fail silently when they are crossed.
content_type: architecture
owner: engineering
source_of_truth:
  - deploy/go-workers/deployment.json (process, queue, and connection manifest)
  - contracts/jobs/v1/ (job kinds, timeouts, attempts)
  - internal/storage/river/migrate.go (authoritative grants)
  - internal/storage/postgres/domain_authorization.go (role postures)
  - internal/platform/config/config.go (WorkerGroup contract)
  - contracts/jobs/v1/migration-state.json (per-kind rollout state/route/rollback_route)
  - internal/syncdispatchruntime/ (native dispatch_sync_run/finalize_sync_run/reference_discovery)
  - internal/scheduler/sync/materializer.go (native scheduled-sync materialization)
applicability: current
lifecycle: active
---

# Go worker runtime architecture

The Go fleet executes bounded jobs on [River](https://riverqueue.com/) over the
same PostgreSQL database that holds product state. River owns job availability
and attempt execution. Domain tables own product state and idempotency. That
division is the single decision most of this page follows from.
{: .fc-page-lede }

This page describes the boundaries an implementer has to respect: which
database role may touch which table, which of the two lease layers a claim is
held under, what identifies one delivery attempt, and which loop repairs what.
Each boundary here has already been crossed at least once in production, and
every one of them failed quietly rather than loudly.

For what to do when work looks stuck, read
[Job recovery lifecycle](../../operate/run/job-recovery-lifecycle.md) — it owns
the rescue horizon, the four liveness states, and the diagnosis queries, and
this page does not restate them. For starting and configuring a worker, read
[Run workers and jobs](../../operate/run/workers-and-jobs.md).

## Process roles

Nine long-running processes across four binaries, plus three run-once steps and
an operator CLI. `deploy/go-workers/deployment.json` is the manifest; the table
below is derived from it.

| Process | Binary | Runtime | Queues | Shutdown grace |
| --- | --- | --- | --- | --- |
| `heavy` | `dho worker` | River | `investment`, `metrics`, `reports`, `workgraph` | 7260s |
| `ops` | `dho worker` | River | `coverage`, `heartbeat`, `retention`, `webhooks` | 960s |
| `sync` | `dho worker` | River | `sync` | 960s |
| `sync-provider` | `dho worker` | River | `sync_provider` | 960s |
| `reconciler` | `dho reconciler` | control loop | none | 60s |
| `scheduler` | `dho scheduler` | control loop | none | 60s |
| `stream-ingest` | `dho stream-runner` | Valkey streams | none | 60s |
| `stream-external` | `dho stream-runner` | Valkey streams | none | 60s |
| `stream-pagerduty` | `dho stream-runner` | Valkey streams | none | 60s |

The run-once steps are `go-river-provision`, `go-river-migrate`, and
`go-contractcheck`; the operator CLI is `dho workers`. Their ordering
is a hard dependency chain — see [Deployment couplings](#deployment-couplings).

A worker consumes exactly the queues it is given and constructs exactly the
handlers for the kinds on those queues. Startup validation requires the
**selected** queue set to equal the **constructed** handler set, so naming a
queue the binary cannot serve fails readiness rather than starting a process
that silently consumes nothing.

## Three database roles, and pool-per-query

Every Go process connects as one or more of three PostgreSQL login roles. They
are not tiers of the same privilege; they are disjoint jurisdictions.

| Role | Owns | Declared in |
| --- | --- | --- |
| `devhealth_domain` | Product state: sync runs and units, metrics runs and partitions, work-graph requests, provider credentials, retention targets | `domainPosture()`, `internal/storage/postgres/domain_authorization.go:555` |
| `devhealth_queue` | The River schema, `worker_job_outbox`, completion fences, and read-only `sync_runs`/`sync_run_units` for bounding repair | `queueAuthorizationQuery`, `internal/storage/postgres/queue_authorization.go:15` |
| `devhealth_coordinator` | Planning and operator state: `worker_job_routes`, schedule occurrences, operator credentials and audits | `coordinatorPosture()`, `internal/storage/postgres/domain_authorization.go:763` |

### The posture assertion is exact-match, in both directions

`CheckRolePosture`
(`internal/storage/postgres/domain_authorization.go:895`) is a startup
readiness check proving the active login holds *exactly* the declared
posture — "no more, no less, by any route". Two consequences that catch people
in opposite directions:

* A **missing** grant fails readiness, which is the expected direction.
* An **extra** grant also fails readiness. Fixing a permission error with a bare
  `GRANT` and nothing else makes the role's own startup check refuse. A grant
  and its posture declaration must ship in the same changeset.

A table declared by two roles is not a leak, as long as each role's manifest
states its own flags accurately. Six tables are legitimately dual-role, among
them `organizations`, `sync_run_units`, `sync_dispatch_outbox`, and
`worker_job_runs`.

Privileges are checked at table *and* column granularity.
`worker_job_completion_fences` is deliberately column-scoped for the domain
role rather than table-scoped: `completed_at` is server-owned, and a table-wide
privilege would let the domain role forge a fence that retention never reaps.

### The grants authority chain

Two files grant privileges, and they run in an order that makes only one of
them authoritative.

1. `dho migrate roles` (the Go leg that replaced the psql script
   `scripts/worker/provision_river_roles.sql` in Compose) creates the
   roles and bootstraps them (CONNECT, USAGE on `public`, no TEMPORARY/CREATE).
   It runs as the `go-river-provision` step, on the Go operator image.
2. `internal/storage/river/migrate.go` then **REVOKEs ALL** privileges on the
   public schema from the domain role
   (`internal/storage/river/migrate.go:381-382`) and re-grants an explicit list
   (`:384` onward). It runs as `go-river-migrate`, **after** provisioning.

**A grant that exists only in the provisioning script is erased before any
worker starts.** Tables that need to survive appear in both files —
`sync_runs` and `sync_run_units` are in both for exactly this reason. When you
add a grant, add it to the migration; the migration is the authority.

### Pool-per-query, and the wrong-pool failure class

A component that spans jurisdictions holds more than one pool and runs each
statement on the pool whose role owns that statement's tables. The reconciler's
mutation pipeline documents its own split at
`internal/reconcilerservice/dependencies.go:217-223`: the Materializer takes the
coordinator pool because it reads coordinator-exclusive tables, while lease
repair, the kernel's observe side, and the observer stay on the domain pool.

Getting this wrong produces SQLSTATE **42501**, and it produces it *only* under
the production role split:

* The unreclaimable sweep was constructed on the domain pool but
  read `worker_job_routes`, which is coordinator-exclusive. Every pass returned
  42501 from the moment it deployed, at the reconciler's one-second poll
  cadence — roughly 86,400 aborted transactions a day.
* It shipped because its tests ran as a superuser. A superuser connection holds
  every privilege, so a wrong-pool statement succeeds in the test and fails in
  production. **Integration tests for a pool-sensitive path must use real,
  separately granted roles.**

When one pool cannot serve the whole component, the pattern is to move the
foreign read *out of* the other pool's transaction rather than to widen a role.
That costs the same-snapshot read of both tables, which is an acceptable
trade — Python resolves `worker_job_routes` separately and has the same
property — but it is a deliberate exception and belongs in a comment at the
split.

### Which pool every component is constructed on

Check this table before wiring anything new. It is grouped by binary, and each
row names the construction site so the claim can be re-derived rather than
trusted.

**`dev-health-worker`** — a domain process that reaches the queue only through
River and the outbox.

| Component | Constructed at | Pool |
| --- | --- | --- |
| River client | `river_process.go:63` | queue-control |
| Queue telemetry sampler | `worker_metrics.go` (`buildQueueTelemetry`) | queue-control |
| Queue authorization check | `dependencies.go:157` | queue-control |
| River schema check | `dependencies.go:164` | queue-control |
| Outbox repository | `operational.go:78` | queue-control |
| Domain authorization check | `dependencies.go:126` | domain |
| Worker presence | `dependencies.go:92` | domain |
| Idempotency store | `daily.go:80`, `operational.go:109`, `reports.go:75`, `workgraph.go:64` | domain |
| Concurrency budget | `daily.go:86`, `operational.go:115`, `reports.go:86`, `workgraph.go:68` (helper at `operational.go:214`) | domain |
| Daily store + publisher | `daily.go:98-99`, `sync_dispatch.go:284-285` | domain |
| Remaining store + publisher | `daily.go:175`, `sync_dispatch.go:286-287` | domain |
| Work-graph store | `workgraph.go:49` | domain |
| Sync-coverage projector | `operational.go:169` | domain |
| Outbox **producer** | `sync_dispatch.go:288` | domain |
| Provider sync routes | `provider_sync.go:730,765,777-778` | domain |

The producer and the repository are the pair worth reading twice: producing an
outbox row is a **domain** write in the same transaction as the domain change,
while consuming one is a **queue-control** operation. The queue role holds no
INSERT on `worker_job_outbox` at all.

**`dho reconciler`** (service identity `dev-health-reconciler`) — `internal/reconcilerservice/dependencies.go`. All
three pools, which is why its composition comment at `:217-223` exists.

| Component | Constructed at | Pool |
| --- | --- | --- |
| Lease repair | `:232` | domain |
| Observer | `:273` | domain |
| Unreclaimable sweep | `:848` | domain — **see below** |
| Materializer | `:244` | coordinator |
| Route controller | `:382` | coordinator |
| River client (sync-dispatch inserts) | `:248` | queue-control |
| Terminal delivery repair (sync) | `:240` | queue-control |
| Terminal delivery repair (outbox) | `:386` | queue-control |
| Outbox repository | `:370` | queue-control |
| River inserter | `:374` | queue-control |
| River quiescer | `:378` | queue-control |

The sweep is the row that has already gone wrong: it is built on the domain
pool while its first statement reads coordinator-exclusive
`worker_job_routes`. Until that is fixed, this row is a known
defect rather than a pattern to copy.

**`dho scheduler`** (service identity `dev-health-scheduler`) — the contrast with the worker is the point.

| Component | Constructed at | Pool |
| --- | --- | --- |
| Domain readiness | `dependencies.go:73` | domain |
| Native materializer | `dependencies.go:278` | domain |
| Queue readiness | `dependencies.go:85` | queue-control |
| Coordinator readiness | `dependencies.go:101` | coordinator |
| Occurrence reconciler | `dependencies.go:282` | coordinator |
| Fixed-schedule daily store + publisher | `fixed.go:61-65` | coordinator |
| Fixed-schedule remaining store + publisher | `fixed.go:53-57` | coordinator |

`daily.NewPostgresStore` and `remaining.NewPostgresStore` appear in **both**
this table and the worker's, on **different pools** — coordinator here, domain
there. The constructor does not decide the pool; the caller's role does. A
constructor being "already used somewhere" is therefore no evidence at all
about which pool it belongs on in a new caller.

**`dho workers`** — `internal/workersctl/main.go`.

| Component | Constructed at | Pool |
| --- | --- | --- |
| Operator authenticator | `:354` | coordinator |
| Route controller | `:415` | coordinator |
| Operator auditor | `:444` | coordinator |
| Direct Postgres backend | `:438` | queue-control |
| River quiescer | `:513` | queue-control |
| Domain guard | `:450` | domain |
| Celery quiescer | `:517` | domain |
| Worker presence read | `:472` | domain |

Three readiness checks, not one: each role's posture can only be proven by a
connection authenticated **as that role**, so a binary using all three pools
runs all three checks (`internal/schedulerservice/dependencies.go:91-94` explains
why cross-role attribution makes this non-optional).

#### Components that hold more than one pool

| Component | Coordinator | Domain | Queue-control |
| --- | --- | --- | --- |
| Route controller (`workerctl/main.go:496-506`) | drives the controller: reads and updates the route rows | Celery quiescer: reads `sync_run_units` | River quiescer: River schema only |
| Reconciler mutation pipeline (`dependencies.go:217-223`) | Materializer; the finalize-backstop readiness read inside terminal delivery repair | lease repair, kernel observe, observer, the orphaned-unit repair's `worker_job_outbox` INSERT | terminal delivery repair, River client, the orphaned-unit repair's `river_job` liveness read |

**The rule this table enforces: a component's first statement determines the
pool it must be constructed on. Check this table before wiring any new
stepper.** If the component's statements span two jurisdictions, it takes two
pools and the foreign read moves out of the other pool's transaction — it does
not get a widened role.

## Two lease layers

A claim is held under two independent leases that answer different questions.
[Job recovery lifecycle](../../operate/run/job-recovery-lifecycle.md#two-lease-layers-not-one)
covers what an operator sees. What an implementer needs is that **the two do
not expire together**.

| Layer | Row | Lease | Renewed by |
| --- | --- | --- | --- |
| Idempotency | `worker_job_runs` | `lease_expires_at`, 10 minutes | `internal/jobruntime/idempotency_postgres.go:185` |
| Domain | `daily_metrics_*`, `work_graph_execution_requests`, `remaining_metric_*` | per-table lease column, 10 minutes | e.g. `internal/jobs/metrics/daily/daily.go:334` |

Both renew every `lease/3`. Both are ten minutes. Both are driven by the same
worker process. Those four facts once supported an inference that turned out to
be false.

### A renewer that gives up says so

Neither renewer surrenders on a single failed tick -- cancelling a handler on
the first database blip terminalized two-hour jobs. But when
renewal does stop for good, it must be loud, because a handler still working
under a lapsed lease is exactly the window in which `Begin`'s
running-with-expired-lease branch hands the same job to a duplicate.

Both lease layers therefore close a `lost` channel when renewal retires, and
the adapter cancels the handler context from it
(`withBudgetLeaseLoss` and `withIdempotencyClaimLoss`, `internal/jobruntime/adapter.go`).
Idempotency retirement is counted by `worker_idempotency_renewal_retired_total{reason}`:

| `reason` | Means | Operator response |
| --- | --- | --- |
| `fenced` | The renewal UPDATE matched zero rows: another claimant owns the run. | Expected during takeover. Investigate only if the rate is unusual. |
| `transient_exhausted` | Renewal failed for longer than a whole lease. | The domain database was unreachable for minutes. A handler was stopped mid-flight; check worker and database health. |

Both series are pre-seeded to zero, so an alert can bind to them before the
first retirement rather than after the incident starts.

### An expired domain lease does not imply an expired idempotency lease

The two renewers have different cancellation semantics:

* The idempotency renewer runs its `UPDATE` on `context.Background()`
  (`internal/jobruntime/idempotency_postgres.go:200`). It keeps renewing for as
  long as the row is `running` with its token, and stops only at `Finish()` or
  process death.
* The domain renewer cancels the work context and returns when a renewal fails
  (`internal/jobs/metrics/daily/daily.go:356-362`), letting the domain lease
  lapse.

So two reachable states break the proxy:

1. A domain-renewal failure, plus a handler that does not promptly return on
   context cancellation, leaves the domain lease **expired** while the
   idempotency lease is **live and still renewing**.
2. A worker that stalls between `idempotency.Begin` and the domain claim inside
   the handler has a live idempotency lease and **no domain lease at all**.
   River's rescuer then discards the still-running job and stamps
   `finalized_at`, so "the job is terminal" does not bound the idempotency lease
   either.

Any repair that infers execution state from a domain lease will, in both cases,
re-arm work that is then ACKed as a duplicate — manufacturing a fresh strand
instead of clearing one. **Read `worker_job_runs`; do not infer it.** The read
needs no new privilege: the domain role already holds SELECT on that table
through the migration.

### Duplicate success is reported before the handler runs

`Begin` returns `ClaimAlreadyComplete` when the row is `running` with a lease
still in the future (`internal/jobruntime/idempotency_postgres.go:121,132`),
and the adapter turns that into a duplicate success with no error
(`internal/jobruntime/adapter.go:403`) — **before** the handler is invoked. If
the previous attempt died without releasing the lease, the next retry is ACKed
as already-done and the job is deleted.

That is why re-arming an outbox row alone is not enough: the re-armed job hits
this short-circuit unless the `worker_job_runs` row is reconciled in the same
work. The settled constraint is one sentence: **success may
never be recorded on a claim conflict.**

## Chunked provider walks: continuations and resume cursors

A provider unit too large for one attempt is walked in chunks. Each committed
chunk advances a durable checkpoint (`sync_run_unit_chunk_checkpoints`), and
the walk yields a **continuation** — `ChunkContinuationError`
(`internal/providersync/chunked_persistence.go`), translated to River's snooze
path so it is **attempt-neutral**: the domain row compensates with
`attempts = GREATEST(attempts - 1, 0)`
(`internal/providersync/repository_postgres.go`). A unit may continue any number
of times without spending its bounded failure budget.

That budget is the thing to protect. Attempts are counted **per unit**, while
anything that consumes one is encountered **per chunk**, so a unit's exposure
grows with the number of chunks — which is to say with the size of the
repository. A defect that costs one attempt per resume is therefore invisible on
small sources and fatal on large ones.

### A resume cursor is a position, and positions move

A resume cursor stores an **ordinal index into a provider-ordered page**,
identified by that page's URL. On resume the page is re-fetched and the index is
applied to whatever came back.

Providers do not guarantee stable pagination. GitHub serves Actions runs
newest-first, so every new run shifts the contents of every page. After any gap —
and a deploy is a gap — the page a cursor named can come back holding fewer items
than the index recorded against it.

**A positional mismatch is a RE-ANCHOR, never corruption.** The unit's durable
state is intact and every prepared chunk is still committed; only the provider
moved. The walk restarts at the top of that page, attempt-neutral, and records
`dev_health_provider_resume_reanchor_total{provider,dataset,phase}`.

Re-walking is safe **for row identity**: every cicd destination is a
`ReplacingMergeTree` whose final sort key is org, repository and run
(the deleted Python migration `027_add_org_id_to_sorting_keys.py`
and `042_rmt_org_id_dedup_keys.py` — the keys the initial DDL declares are not
the ones in force), so
re-processing an item replaces its row rather than duplicating it under
`FINAL`. Note the sort keys do **not** include the provider, so two
same-slug repositories on different providers in one tenant can collide —
a pre-existing latent defect, tracked with the accounting one below.

Re-walking is **not** accounting-safe. A **fresh re-walk** — one that collects
from the provider again and so prepares NEW chunks, which is what a re-anchor
does — increments the recovery layer's totals again: `committed_rows`,
`Evidence.Records`, the shadow-comparison counts and the effect-ledger
cardinality are all increment-only, and a freshly prepared chunk is written
without passing the readback guard.

This is narrower than "any replay". Recovery from an ALREADY-PREPARED chunk
does not inflate: committed effects are skipped and a `writing` effect is
inspected by readback first (`internal/providersync/effect_committer.go`). The
exposure is specific to re-collection, which re-anchoring makes more frequent.
Pre-existing either way.

Two alternatives are ruled out. **Clamping** the index to the end of the page
silently drops whatever moved off it — data loss reported as progress.
**Failing** costs the unit one of its five attempts, which is what made busy
repositories terminalize after a deploy while quiet ones completed.

`ErrChunkCheckpointConflict` stays, and is reserved for state that really is
corrupt or impossible: a cursor that does not decode, a checkpoint that fails
its own validation, an inventory marked complete with no chunks. A provider
whose pages moved is none of those.

### Partial degradation is tolerated; total degradation is not

The same judgement governs unreadable provider payloads. **Partial**
unreadability — one artifact whose archive will not open, whose bytes could
never be downloaded at all (the artifact-download redirect carried no
Location header), or whose body exceeds the download size bound
(`artifact_oversized`) — is skipped and recorded; the rest of the
walk is real data and nothing is lost. The size-bound case stays a
**chunked-route-only** skip: the non-chunked oracle route (production-dead
for cicd/tests, kept only as the comparison implementation) still treats a
size-bound breach as terminal, the same as the in-archive `archive_bounds` /
`report_cap` bounds below; only the chunked production path changed.

Whether that skip also **withholds the watermark** was reclassified twice.
It was first split on a DETERMINISTIC vs TRANSIENT theory — the same
rule used for the per-run item cap (see "Two alternatives
are ruled out" above), reapplied one level down at artifact granularity:
`artifact_oversized` advances (the same bytes are the same size on every
future re-walk, so withholding recovers nothing and only pins the window
forever); `artifact_unavailable` (no Location header) and `unreadable_archive`
(bytes obtained, container would not open) were left withholding, on the
theory that each is a property of ONE download ATTEMPT — a redirect, a
connection, the bytes actually received THIS time — so a later re-walk might
genuinely observe the same artifact differently.

**Production evidence (2026-08-28) showed that theory does not survive.** Nine days after it shipped, `sync_watermarks` for
ops/acr/web was STILL pinned at 2026-08-19 — the SAME artifacts recurring as
`artifact_unavailable` and `unreadable_archive` on every hourly attempt,
identically, not intermittently. Whatever theoretical transience the
redirect/connection mechanism has, these particular failures behave exactly
like the oversized case in practice: the provider answers the same way every
time. All three whole-artifact `report_member` skip causes now advance the
watermark alike: skip the one artifact, keep walking, record a durable marker,
advance. `reports_complete` still reports `false` regardless — coverage
honesty is unaffected; only the permanent-stall consequence of withholding is
removed. A genuine I/O failure reading the artifact body (a dropped
connection) is a different case and stays fully terminal rather than even a
withholding skip: unlike a fixed artifact size or a provider-answered
redirect/parse outcome, silently skipping it would risk losing data a retry
would have recovered in full.

Because a watermark-advancing window still permanently loses that one
artifact's reports, every `report_member` skip (all three causes, extended
from `artifact_oversized`-only) gets a durable per-artifact
marker (`GitHubTestsSkippedArtifact`: run id, artifact id, cause, and —
for `artifact_oversized` only — observed size and cap) alongside the
closed-vocabulary count — bounded at `githubTestsMaxSkippedArtifactRecords`
per unit, with an overflow counter past the cap, so a source with heavy skip
volume cannot push the resumable chunk cursor over its own byte budget. Run id
and artifact id are provider-supplied and unbounded, which is why they live on
this separate bounded record rather than on `GitHubTestsIncomplete` itself. An
operator can find the run/artifact behind a recurring skip from this marker
and retry it with a bounded backfill (`POST
/api/v1/admin/sync-configs/{config_id}/backfill` — never touches
`sync_watermarks`, see [ingestion-and-backfills](../../operate/run/ingestion-and-backfills.md))
scoped to the affected repo and the marker's run window.

The GitLab chunked tests route keeps the same kind of marker for its two size skips (a test report over 2 MiB, `report_too_large`;
an artifact over 100 MiB, `artifact_oversized`): the unit result carries `skipped_items` (pipeline id, component,
the cap that was exceeded; the observed size is not known because the read stops at the cap) and `skipped_items_overflow`,
bounded at `gitLabTestsMaxSkippedItems` (5) with one marker per pipeline and component.
`skipped_items_overflow` counts skip observations past that bound, not distinct pipelines: a replayed walk can count one skip again. A unit that began on a binary without
this marker has none for the pipelines it skipped before the roll (the log line still names them), and a unit that finished on
the old binary and published after the roll lacks both keys (absent, not `[]` / `0`).

Two in-archive member skips are recorded the same way: `compression_ratio`
(a report member over the compression-ratio guard) and `archive_entry_cap`
(report members past the per-archive entry cap). Both are non-blocking
`report_member` causes that advance the watermark, so the run reads
`reports_complete=false` instead of complete.

**Skip counts are counts of skipped looks, not of distinct artifacts.** The sample holds one marker per (run, artifact,
cause); a second member of the same artifact with the same cause, or a second read of the same artifact, adds to the count
but not to the sample. A walk that reads a run again inside one unit (a re-anchored page, or the inclusive boundary second
of a peeled range) does not count a deterministic skip again while its marker is still in the sample: `artifact_expired`,
`artifact_oversized`, `unreadable_archive`, `per_run_cap` of an artifact refused by the run's artifact cap or report bounds, the aggregate markers (`aggregate_of_parts`, `aggregate_mismatch`), and the member
causes (`malformed`, `unreadable`, `unsafe_doctype`, `compression_ratio`, `archive_entry_cap`). The run's completeness
row still carries the loss. These cases still count
again, by design:

- `artifact_unavailable` is counted per failed look: a later look can read the artifact, so a replay is new information.
- A replay after the sample is full cannot be told apart from a new artifact and counts again (an over-count, never an
  under-count).
- A forward unit looks at a run in its own window and in the next one, and the route counts each attempt, so
  `dev_health_provider_artifact_skipped_total` reads higher than the number of distinct artifacts. Only its rise above
  zero is meaningful (the `ProviderArtifactSkipsSustained` alert reads only that).
- Run-level observations (`per_run_cap`, `per_run_page_budget`, `aggregate_of_parts`, `aggregate_mismatch`) count each
  read of the run, and `reports_skipped` sums them with the rest. `per_run_page_budget` for `run_artifacts` is the fixed
  one-page artifact listing of a run: the same page comes back on every walk, so it does not hold the watermark;
  for `run_jobs` it does.

None of these change the watermark, `reports_complete`, the run's verdict or the partial-success reason.

The GitLab route shares that archive parse but fails on any other member skip, so it takes these two out and records them
as its own chunked truncation component `report_member_dropped` (coverage_complete is false; the component advances the
watermark). The same string is a `dev_health_provider_artifact_skipped_total{reason}` label value. The GitLab direct route
does not record them.

`dev_health_provider_artifact_reads_total{provider,dataset}` counts every artifact read attempt, healthy or skipped,
at the same places that can record a skip: the GitHub chunked and direct tests routes (one per listed artifact, plus one per
committed expired artifact in providerunit), and the GitLab chunked tests route (one per test_report fetch and one per job
artifact). It is the denominator of the `ProviderArtifactSkipsSustained` ratio. The GitLab direct route records neither series.

`dev_health_cicd_partial_success_total{reason}` counts, at
unit-completion time, every cicd/tests unit that advanced its watermark while
still carrying incomplete evidence — the UNIT-level view of "success, but with
a durable, recorded gap", distinct from the per-artifact
`dev_health_provider_artifact_skipped_total` and the per-run
`dev_health_provider_per_run_truncation_total`. `repo` is deliberately NOT a
label (codex review round 1 caught the cardinality risk: a long-lived worker
would accumulate one series per repository ever added or renamed, never
evicted) — it is logged in the structured `slog.Info` line
`internal/jobs/providerunit.Handler.observeCicdPartialSuccess` emits
alongside the counter, the same run-id/artifact-id-in-logs-not-labels
precedent this file already follows elsewhere.
The `reason` label names the unit's sole cause, including `page_budget_exhausted`
or `listing_saturated` from a late-rerun range, and uses `mixed` for several distinct causes.

**Total** unreadability — every artifact the walk observed failing to read —
is a systematic route condition, such as a proxy or auth edge answering every
request with an error document. It cannot improve by being retried, so it
fails the unit with its own durable cause rather than report a success that
ingested nothing.

The gate has three deliberate guards against turning it into a new false
failure, closing the three defects an earlier, reverted attempt
shipped:

- **A sample floor.** Totality only fires once the walk has observed at
  least two archives (`githubTestsAllArtifactsUnreadableFloor`). One
  workflow run with one corrupt archive is ordinary item noise, not evidence
  of a systematic condition, and satisfies `unreadable == seen` trivially at
  1/1.
- **Absent counters mean UNKNOWN, never zero.** The two counters
  (`ArchivesSeen`/`ArchivesUnreadable`) are cursor pointer fields, so a
  cursor written before they existed decodes them as `nil`, and the gate
  skips whenever either is unknown. A walk spanning the deploy that reads
  several good archives on the old binary and then resumes on the new one
  is therefore bounded and self-healing rather than failed on the strength
  of only the post-deploy tail.
- **Terminal on the first attempt.** `ErrGitHubTestsAllArtifactsUnreadable`
  maps to its own `deterministicTerminalCategory` entry
  (`all_artifacts_unreadable`), so the unit fails once rather than burning
  its retry budget re-observing the identical total failure and then
  recording the generic `provider_unit_exhausted` category over the real
  cause.

Partial degradation's existing signals
(`dev_health_provider_artifact_skipped_total`, `dev_health_cicd_partial_success_total`,
the per-skip warning log, and a watermark that advances on all three
`report_member` skip causes — see above) are unchanged and still fire
underneath total unreadability up to the point it terminalizes;
`dev_health_provider_all_artifacts_unreadable_total` is the new, separate
signal for the terminal condition itself.

The general rule this expresses: degrade quietly where the data still worth
having outweighs what was lost, and fail loudly where it does not. A condition
that cannot improve by being retried should never be reported as success.

### How the GitHub run listing stays complete and fresh

The GitHub tests and CI unit lists workflow runs by their `created` time. Three
properties of that listing shape the walk:

- GitHub returns at most 1,000 results for one `created` search: the listing
  simply ends, with no next link, long before the route's own page budget.
  The runs phase and the artifacts phase therefore peel the range. A listing
  that consumed 1,000 runs may hide older ones, so the next range ends at the
  oldest `created` time seen (to the second, inclusive; runs that share that
  second are listed again and kept once). More than 1,000 runs in one second
  cannot be walked past: the unit records `run_inventory_saturated` or
  `artifact_inventory_saturated`, withholds its watermark and ends. The page
  budget per phase (100 pages) still bounds a unit; a window over about 10,000
  runs records `page_budget_exhausted` and withholds its watermark.
- A run is kept when it was created inside the window, whatever the start of
  its latest attempt: a rerun that starts after the window end and a run
  queued across it are not dropped. A run created before the window, within
  the refresh lookback (6 hours), is refreshed only when it changed since the
  window start or is still open.
- GitHub has no updated-time filter on that listing, so an open run (stored
  `running` or `queued`) older than the lookback is re-read by id in a third
  phase, `open`: the oldest stored open rows of the repository first, up to 100
  a unit, or 300 while more than 1,000 such rows wait. A run GitHub no longer
  has keeps its stored row with the status `deleted`; every reader that counts
  pipeline rows leaves `deleted` out (one exported helper). The phase reads the
  rate-limit headers of the unit's own responses and stops, with the marker
  `open_phase_rate_floor`, when fewer than the larger of 500 and a fifth of the
  limit remain, or when no header was seen. On every answer the client
  retries (a 5xx, a 429, or a 403 it classes as a rate limit by its headers
  or its body) it also reads that answer's own rate headers with the same
  parser (the `X-RateLimit-*` names and their `RateLimit-*` aliases), not an
  earlier reading. To that parser an empty or malformed header value counts
  as absent: a 5xx with empty rate headers keeps the usual path, and a 429
  with empty ones stops the requests (headroom unknown). The answer stops the phase's requests when it shows fewer
  remaining than the floor (strictly under, as the check before each run), or
  when it does not carry a usable remaining count and limit. A 5xx with
  neither a remaining count nor a limit is the exception: it keeps the usual
  path (retried, then a transient skip of the run, or an unknown branch
  policy). A 403 the client does not class as a rate limit (a permission
  denial) never stops it. After such a stop the client sends no further
  request of the phase, and a refused request ends the phase with the same
  marker (the low reading, or -1 when the headroom is unknown).
  When the stopping answer ends its request on its own error (a 5xx or a rate
  limit on the last attempt), that error takes its usual
  path first (a skip of the run, or a unit failure). The phase then stops
  before the next run: at the check before that run when the last usable
  reading is under the floor, or else when that run's first request is
  refused (marker -1). A success answer under the floor still lets the next
  request of that run go; the check before the next run stops the phase.
  A re-read that fails with an error of that run alone (410, 422, 409, another
  4xx, a payload that does not decode, a 404 on its jobs pages, or a transient
  error) skips the run: nothing is written for it, the walk moves past it, and
  the next unit reads it again. A skip uses no cap slot; the skips of a unit
  stop at the cap (marker `open_runs_skip_limit`). Each skip is one WARN line
  with the run id and the reason, and one step of
  `dev_health_provider_open_run_skipped_total{provider,dataset,reason}`; the
  unit result carries `open_runs_skipped`. Three transient skips in a row with
  no run re-read between them, a rate limit, an auth error or a cancel still
  fail the unit.
  The 6-hour lookback and the 100 / 300 re-read caps are fixed defaults, not
  configurable.

- A run that was final at its last read and is rerun later, after it left the
  lookback and the open set, is found by a daily deep range of the runs phase.
  The incremental unit whose window holds a UTC midnight (since < midnight <=
  before) lists once more the runs created from 7 days before its window to
  one second before the runs range. It keeps a run only when the run last
  changed at or after the window start minus the window width (at least one
  day) and at least the lookback after its creation; the kept run is written
  like a listed run; a run with no creation time is not read there. The deep
  range has its own budget of 1,000 pages (a page is charged when the walk
  enters it; a resume inside a page re-fetches it for free). A deep range
  stopped by that budget, by the walk record bound (its records do not count
  toward the bound of the later phases) or by a saturated second records
  `late_rerun_runs` (`page_budget_exhausted` or `listing_saturated`): the unit
  reads `reports_complete=false`, and the watermark still advances, because
  the window itself was walked. Backfill and full resync units list no deep
  range.

- The artifacts phase (test reports) lists runs created from the UTC date of
  the window start minus the larger of one day and the window width. A run
  re-run after it left that floor is listed by no claim that holds the re-run.
  So the incremental unit whose window holds a UTC midnight also lists a
  deeper artifacts range: from the same date minus 7 days to one second before
  the floor. It reads a run of that range when the run is completed, started
  by the window end, and changed since the window start minus the larger of
  one day and the window width; a run with no creation time or no last-change
  time is not read there. Each midnight has one owning unit, so this costs one
  extra listing a day per repository, and a late re-run's reports land up to
  one day plus a window width after it changed. The deeper range has its own
  budget of 1,000 pages, charged like the runs phase's deep range. When it
  runs out, or a second cannot be peeled past, the unit records
  `late_rerun_reports` (`page_budget_exhausted` or `listing_saturated`):
  `reports_complete` stays false and the watermark still advances.
  For either late-rerun component, `dev_health_cicd_partial_success_total`
  counts the unit under that cause when it is the only one, or under `mixed`
  when the unit has several distinct causes.

One case stays unseen: a run rerun more than 7 days after its creation (GitHub
allows a rerun for 30 days) is not re-read, because no listing key reaches it.
A rerun inside the 7 days lands at the next midnight unit, up to one day plus
one window width after it ends.

### What a re-anchor cannot see

The gate fires when the stored index no longer **addresses** an item — the page
came back shorter than the index, so walking from there would process nothing.
A page RESHUFFLED to the same length still satisfies the index and is walked
from it: an ordinal cursor cannot distinguish "same items, moved" from
"different items, same count". That case is silent and undetectable here, and
is closed only by anchoring on item identity.

The re-anchor counter is therefore a **lower bound** on page movement, not a
measure of it.

The residue is bounded by the direction pages move. GitHub inserts newest-first,
so an item displaced off the page the cursor named moves to a LATER page — one
the walk has not reached yet — and is still collected as the walk continues.
What is genuinely lost is an item displaced EARLIER, which requires deletion or
expiry rather than insertion. (The watermark does not close this: the next
incremental window subtracts only the configured overlap,
`internal/scheduler/sync/planner.go:383-385`, whose default is zero,
`internal/scheduler/sync/materializer.go:88`.)

### Deploys must not cost units attempts

This is the standing requirement the rule above serves. A deploy stops workers
mid-walk and restarts them against checkpoints written by the previous binary.
Every resume that follows is a normal, expected operation. Any behaviour that
turns "the world moved while we were away" into a failure will burn attempts in
proportion to how long the deploy took and how busy the source is, and will look
like an ingestion fault rather than a deploy artifact.

The end-state is a cursor anchored on the provider's own stable identity for an
item — a workflow run id rather than its position — so a resume is exact whenever
the anchor is still on the page, and degrades to the re-anchor above when it is
not.

## Outbox rows and delivery generations

`worker_job_outbox` is the transactional handoff between a domain write and a
River job: the producer writes the domain row and the outbox row in one
transaction, and the relay later mints the River job and marks the row
delivered.

### `dedupe_key` is identity, not an attempt counter

The producer inserts `ON CONFLICT (dedupe_key) DO NOTHING`
(`internal/joboutbox/producer.go:146`) and treats an existing delivered row as
success. The dedupe key is also the envelope's idempotency key, which is what
`worker_job_runs` is unique on together with the job kind.

The consequence is sharp: **re-publishing a stranded row is a silent no-op.** It
reports success and creates nothing executable. Recovery has to reset the
existing row rather than insert a new one.

### The delivery generation is the pair

One outbox row can carry several delivery attempts over its life. What
identifies *one* of them is the pair **(outbox id, `river_job_id`)**, not the
outbox id alone.

Any repair that surveys candidates and then acts on them under a lock must
match on the pair. Matching on the id alone is an ABA hole: between the survey
and the lock, another replica can re-arm the row and the relay can mint a
replacement delivery in the same pass, so an id-only match would delete a
delivery that was never surveyed. Requiring the pair makes the locked phase a
true compare-and-swap.

The same reasoning applies to the domain side. Healthy work renews every
`lease/3`, so selection and re-arm must be one transaction keyed on the current
status, claim token, and expired lease. A read-then-act pass can otherwise
re-arm a row whose owner successfully renewed a moment earlier.

`internal/joboutbox/strand_repair.go` implements this re-arm — see the strand
repair row under [Rescue and repair seams](#rescue-and-repair-seams).

## Rescue and repair seams

Seven independent mechanisms recover work, and each covers a different failure.
None covers another's ground.

| Seam | Where | Recovers |
| --- | --- | --- |
| River rescuer | River maintenance, on the elected leader | A job still present in `running` past `max(RescueStuckJobsAfter, kind timeout)` |
| Lease repair | `internal/syncreconciler/lease_repair.go` | A sync unit `running` with an expired lease |
| Terminal delivery repair | `internal/joboutbox/terminal_delivery_repair.go` | A `sync.provider_unit` delivery that ended terminal with work unfinished |
| Unreclaimable sweep | `internal/syncreconciler/unreclaimable_sweep.go` | A sync unit stuck in `dispatching` with no lease and no recent worker heartbeat, whose pair the capability matrix declines (no outbox row, no attempts) **or** whose River delivery is provably dead *and* whose outbox delivery budget is spent, whether or not a handler ran it before |
| Strand repair | `internal/joboutbox/strand_repair.go` | A daily-metrics or work-graph outbox row whose delivery ended terminal while the domain row proves the work never finished, **or** a `sync.provider_unit` row whose delivery died in transport while the unit holds no lease, whether or not a handler ran it before |
| Ready-finalizer backstop | `internal/syncreconciler/ready_finalize_repair.go` | A `finalize_sync_run` outbox row stuck `dispatched` because River's delivery ended **completed** (or its row was reaped) while the run itself never reached a terminal status and every unit is finished |
| Orphaned-unit repair | `internal/syncreconciler/orphaned_unit_repair.go` | A `sync.provider_unit` unit stuck `dispatching` whose `worker_job_outbox` row is terminal (`delivered`) and whose River job **completed** or was reaped — recovered by minting a NEW outbox row under a reclaim key, never by re-arming the terminal one |

Four of those seven can select the same provider unit, so their predicates are
disjoint **by construction** rather than by ordering — they run in different
reconcile loops, and a timing argument is exactly what stops being true during
an incident.

The first split is by River state and River's own attempt budget. The outbox
terminal-delivery repair takes a `discarded` job with `attempt < max_attempts`
and River's unhandled-kind rescue sentinel as its last error; the unreclaimable
sweep and the strand repair's provider-unit shape take `cancelled` at any
attempt count, or `discarded` only once `attempt >= max_attempts`. A discarded
job with attempts remaining therefore belongs to the terminal-delivery repair,
which can still mint a replacement delivery, and neither other seam may
terminalize or rearm it out from under that recovery.

The second split separates the two seams that share those states, and it is
**not** by River state — they select the same ones deliberately. It is
`worker_job_outbox.attempt_count` against that row's own `max_attempts`. While a
delivery budget remains the row belongs to the strand repair, which rearms it to
`pending` so the relay mints a fresh delivery; once the budget is spent the
sweep may terminalize the unit. `attempt_count` is the right clock because it is
the only one that survives a rearm — neither rearm path resets it — whereas
`sync_run_units.attempts` is `0` for every candidate either seam selects at all
and so separates nothing. This also bounds recovery: a permanently broken
transport costs at most a handful of rearms before the sweep takes the row,
rather than an unbounded rearm loop the sweep could never break into.

The provider-unit shape exists because of the restore-window strand measured on
sync run `115e6246`: a Postgres restore burned all five River attempts for 17
units inside a 77-second window, leaving `delivered` outbox rows pointing at
discarded jobs and units `dispatching` with no lease (`attempts = 0` there; the shape is no longer gated on it, see below). Lease
repair cannot see them (there is no lease to expire), the dispatcher's
republishes are silent no-ops, and before this shape existed the sweep's
terminalization was the only outcome available — turning a transport blip into
lost coverage. A restore blip must cost a retry, not an hour.

The general rule when adding an eighth seam: state its population as a predicate
that is provably disjoint from the other seven, not as a claim about which loop
runs first.

The sixth seam, the ready-finalizer backstop, is disjoint by River state in the
opposite direction from all of the above: every other seam selects a delivery
River *failed* (discarded, cancelled, or out of attempts), while this one
selects a delivery River **completed** — or whose row its cleaner already
removed. A completed delivery is normally proof the domain effect ran, so the
completed state alone can never license a re-arm. What licenses it is a second,
independent fact read on the coordinator pool while the queue transaction holds
the outbox row: `sync_runs` is still non-terminal, every unit is `success` or
`failed`, no reference discovery is active, and a scheduled run has its
occurrence linked. That is the same readiness predicate the materializer uses
to mint a finalize row in the first place — shared as one constant
(`finalizeReadyRunPredicate`), not restated — so the backstop can never re-arm
a run the materializer would not have armed.

Why it is needed at all: `materializeFinalizeSQL`'s final `ON CONFLICT` guard
deliberately refuses to replace a row that is already `dispatched` on River,
because from the coordinator's side it cannot tell a live delivery from a dead
one. When the delivery completed without the run terminalizing, that refusal is
permanent and silent — the materializer selects the run every pass, writes
nothing, and reports success. Run `115e6246` sat in that state for over a day.
The fix is on the queue side, where River's own state IS readable, and its
write is bounded by the coordinator's readiness verdict; it does not weaken the
materializer's guard. Replacing that guard with
an `EXISTS` re-check of the readiness predicate, mirroring the discovery fix, was considered; that half was dispositioned as superseded with an executed
proof, because readiness is true for the whole life of a healthy finalize
delivery, so a coordinator-side re-arm double-delivers — and, deleting the
clause on a live fixture, re-arms `aedd0504`'s generation-4 row that the fence
below exists to keep out. The guard is now pinned by
`TestMaterializerRedispatchesStaleUnitsExactlyOnce`'s "a River-dispatched
finalize row is never re-armed by the materializer" subtest so it cannot be
removed as dead weight. The OTHER half — the `dispatch_sync_run`
guard's missing `planned` disjunct — was a real gap and is fixed. Every pass emits
`syncreconciler.ready_finalize_pass` with its counters spelled out **including
the zeros**, which is what makes "this backstop ran and found nothing"
distinguishable from "this backstop was never reached" — the exact
indistinguishability that made it expensive to find.

One run stays deliberately outside this seam. `aedd0504`'s outbox row carries
dispatched generation 4 against a current generation of 2, so the route fence
excludes it and its audited recovery is not yet implemented. `1410329c` — the
provider-unit strand with a reaped River row — is the seventh seam's ground,
below.

### The seventh seam: a provider unit behind a SETTLED delivery

The seventh seam, orphaned-unit repair, splits from the three provider-unit
seams above on River state alone, and it needs no attempt-count tie-break to do
it. It
admits exactly two River verdicts, and neither is reachable by any of them:

| River verdict | Why no other seam sees it |
| --- | --- |
| the `river_job` row is **absent** | every other provider-unit path INNER JOINs `river_job`, so a delivery whose row the cleaner removed produces no candidate at all |
| the job is **`completed`** | no other provider-unit path admits `completed`: the strand repair and the sweep take `discarded`/`cancelled`, and the terminal-delivery repair takes `discarded` |

`discarded` and `cancelled` are refused outright here and counted as
`skipped_other_repair`. They belong to the strand repair and the sweep, which
are already separated between themselves by `attempt_count`; a third claimant
layered on top of that split is how the overlap documented above arose in the
first place. The strand repair and the sweep used to require
`sync_run_units.attempts = 0` ("no handler ever claimed it"); that guard was removed
from both. Prod unit `22488b42` had attempts 4,
a worker heartbeat 33 hours old and no lease, and its `delivered` row's River job
was `discarded` 5/5 (budget-contention deferrals burn River attempts without
bumping the unit's own counter): every path refused it, the dispatcher reclaimed
it every stale window into `ErrDeliveryAlreadyTerminal`, and it held a bucket slot
and its run open for 33 hours. What licenses the recovery is the dead delivery,
the outbox budget and the absence of a lease (strand repair) or of a recent worker
heartbeat (sweep, which additionally requires the outbox budget spent); the
never-published branch of the sweep still requires `attempts = 0`.

**Why this one mints a NEW outbox row instead of re-arming the terminal one.**
Every other repair here returns a terminal row to `pending`. This one must not,
for two independent reasons:

1. *Correctness.* The relay inserts provider units with
   `UniqueOpts{ByArgs: true, ByState: UniqueOptsByStateDefault()}`
   (`inserter.go`'s `uniqueStatesForKind`), and that state set **includes
   `completed`**. A row re-armed in place keeps its idempotency key, so it keeps
   its River unique key; while the completed job's row is still present River
   dedupes the replacement into it and the relay reports a delivery that never
   happened. The sibling repairs are safe from this only because they accept
   `discarded`/`cancelled` — the two states that set deliberately excludes.
2. *Truthfulness.* The unit asked for a **continuation**. Delivery 1 really did
   happen and really did complete; re-arming its row would destroy the only
   durable record of that and present a fresh delivery as a retry of a finished
   one.

`worker_job_outbox.dedupe_key` is UNIQUE, so those two decisions are the same
decision: a second live row for a unit requires a second key. Provenance is
carried in the key itself — `sync.provider_unit:<unit id>/reclaim/<n>` — and the
terminal row is left byte for byte as it was. `/` is chosen because
`jobcontract`'s `safeIDPattern` admits it, so a reclaim key is a legal envelope
idempotency key and the replacement round-trips through `jobcontract.Decode` and
the relay's `prepareRow` exactly as an original does.

**The bound.** `attempt_count` cannot bound this seam the way it bounds the
other two: a new row starts at 0, so the clock that separates them resets by
construction. The reclaim **generation** is the durable counter instead, it
lives in the key, and it survives every restart and every replica. Three
replacements is the cap. Past it the repair stops and counts
`skipped_reclaim_budget`, which turns a deterministically broken transport into
a bounded, legible stall rather than a self-renewing one.

**Two pools, decided by grant.** The queue role holds `SELECT, UPDATE, DELETE`
on `worker_job_outbox` and no `INSERT`; the domain role holds `SELECT, INSERT`
and no access to the River schema at all. So the replacement row can only be
inserted through the domain pool and the `river_job` liveness read can only run
through the queue pool — the same two-jurisdiction shape the multi-pool table
above prescribes, and the reason widening either role is not an option. The
residual window between the two is closed the way the strand repair closes its
own: the domain transaction re-proves every domain fact under a row lock on the
unit, against the surveyed `(outbox id, dedupe key, river_job_id)` **triple**
rather than the id alone. River's verdict itself needs no re-proof — a completed
or deleted job never becomes live again.

**The idle gate is not `updated_at`.** It is
`COALESCE(last_heartbeat_at, created_at)`. The dispatcher's stale reclaim
re-stamps `updated_at` on every redispatch pass, and for this population every
one of those passes is a no-op that put no delivery in front of the unit — run
`1410329c` reached 1,344 of them. An `updated_at` gate would be held open
forever by the very loop this seam exists to break. A
durable `last_progress_at` column is the real fix; this is the interim,
and it needs no migration.

**A residual this seam creates.** Both sibling provider-unit queries bind the
key with equality (`outbox.dedupe_key = 'sync.provider_unit:' || unit.id::text`),
so neither can see a row under a reclaim key. A replacement delivery that River
later *discards* or *cancels* is refused here (`skipped_other_repair`) and
invisible there, so that generation stalls until someone looks. It cannot cost
data — the sweep, the only destroy path, reads the base key alone and requires a
cancelled or budget-spent discarded job there, which this seam's population never
has — and the refusal is counted on every pass line rather than filtered away.
The fix is to widen both sibling bindings from `=` to a key prefix, which belongs
with widening the sweep's `attempts = 0` guard: the same
family of query, changed once, with its own guard matrix.

**The delivery must be provably THIS row's own.** A `river_job_id` is refused
when non-positive (`ck_worker_job_outbox_delivery_state` requires it NOT NULL
when delivered, and nothing requires it positive — a `0` would otherwise read as
"the row was reaped"), and a present job is refused unless its relay metadata's
`worker_outbox_id` names this exact outbox row, mirroring the sibling seam. A
row whose own envelope disagrees with itself — `payload.unit_id` is not
`domain.id` — is refused too: `jobcontract` does not enforce that equality, but
`internal/jobs/providerunit`'s handler does and answers `DomainMismatch`, so a
replacement minted from such a row would be refused on arrival. All three are
counted (`skipped_job_identity`, `skipped_envelope_identity`), never filtered.

Every pass emits `syncreconciler.orphaned_unit_pass` with all thirteen counters
spelled out **including the zeros**, and every failure carries the driver
SQLSTATE — this seam's INSERT is the first domain-role write to
`worker_job_outbox` anywhere in the reconciler, so a missing grant is a live
deployment risk rather than a theoretical one, and a collapsed error would read
identically to a database outage.

The strand repair performs the pair-matched CAS described above, reads
`worker_job_runs` on the domain pool rather than inferring the claim from a
lease, and counts every refusal in a `SkippedClaim*` counter family. It is why
the queue role's posture includes read-only access to the daily-metrics and
work-graph tables, granted through the migration authority. One schema fact its
predicates rest on: `daily_metrics_partitions` carries **no** `org_id` column —
a partition's organization is reachable only through its `run_id` foreign key,
so the partition shape binds the envelope's organization against `run.org_id`
on the run join. The first cut invented that column in its test DDL and shipped
a query production could not parse.

**How the surveys reach the outbox.** The outbox is bound to its
domain row through `args #>> '{domain,id}'`, and `worker_job_outbox` has no
index on that expression. On that binding alone every candidate domain row cost
one sequential scan of the whole outbox: a stack with 34 runs awaiting
finalization read a 37,000-row outbox 34 times per pass, once a second, for a
survey that returned nothing. The partition, finalize and work-graph shapes
therefore **also** bind the River job to the domain row —
`job.args @> {"domain": {"id": <domain id>}}` — so the planner walks
domain row → River job → outbox row through two indexes: River's GIN index on
`river_job.args` (`river_job_args_index`), then the outbox's unique index on
`river_job_id`. The added predicate is redundant by construction — the relay
builds a job's args from the outbox envelope and refuses the insert unless they
agree — so every earlier predicate stays and the result can only be equal or
smaller. Two rules follow:

- **Do not replace it with a `dedupe_key` lookup.** The canonical key is derived
  from the domain id, but the redrive publishers write
  `<kind>:redrive:<domain id>:<nonce>` for the same domain row and a work-graph
  key is caller-supplied, so an equality on the canonical key drops deliveries
  from the repair without a trace. The provider-unit shape is the exception: it
  has always bound the exact key and reaches the outbox through
  `uq_worker_job_outbox_dedupe_key`.
- **The GIN index is River's, not ours.** Its presence after the pinned River
  migrations is asserted in the integration suite, with the plan itself: on an
  outbox several times the size of `river_job`, each survey must find the River
  job through `river_job_args_index` and then probe the outbox on
  `river_job_id` — not scan either table — and the same survey without the
  River binding must scan the outbox, which is the control that keeps the
  first assertion honest. The fixture is vacuumed first: a GIN index keeps new
  entries in a pending list that every search reads in full, so a freshly
  bulk-loaded index is priced above a table scan until `VACUUM` (autovacuum, on
  a running stack) folds the list in. The same pending list bounds the real
  cost of one probe: at most `gin_pending_list_limit` (4 MB by default) is read
  per search.

**The strand repair backs off while it finds nothing.** The reconciler loop
ticks once a second because the relay needs to. The strand repair rides that
tick with no such need — a row becomes a candidate only after a lease has
expired and River has made its delivery terminal — so
`joboutbox.IdleBackoffStrandRepair` wraps it: after a pass that saw nothing the
next pass waits 2, 4, 8, 16, then 30 seconds (the ceiling,
`DefaultStrandRepairIdleCeiling`). Any finding resets it to every tick: a
rearm, a refusal of any kind, a retired-kind observation, an undelivered
resolution, or an error. Refusals reset it on purpose, because the refusal
counters are read as rates. A standing `undelivered_blocked` level is not a
finding. A held-back pass runs no statement, reports itself in
`worker_outbox_reconciler_strand_passes_skipped_idle_total`, and repeats the
last blocked level so the gauge does not fall to zero between surveys. The
relay's own claim is not behind the wrapper and keeps its cadence; the
same-pass guarantee (a row rearmed in a pass is claimed in that pass) is
unchanged, because a pass that runs still runs before the claim.

The horizon and the liveness taxonomy live in
[Job recovery lifecycle](../../operate/run/job-recovery-lifecycle.md#recovery-is-gated-twice-not-once).
Three seam-level nuances belong here instead.

### Rescue coverage is a property of the leader's registry

River elects **one** maintenance leader across every client sharing a schema,
and its rescuer consults only *that* leader's worker registry. Because the Go
fleet deliberately consumes disjoint queues, a leader elected inside the `ops`
worker holds no registration for a `heavy` kind — and an unregistered kind is
discarded as unhandled rather than rescued.

`jobrescue.RegisterMissingWorkers`
(`internal/jobrescue/registry.go:48`) closes that by registering a type-only
worker for every kind this client does *not* execute, so the elected leader can
apply the real kind's timeout and retry policy. Those placeholder workers
cancel rather than execute if a kind ever lands on the wrong queue
(`internal/jobrescue/registry.go:40-46`), so a mis-routed job is refused instead
of producing a domain effect in the wrong worker family.

**Adding a job kind therefore changes the rescue behaviour of every worker
group, not only the one that executes it.**

### A safety net has an off state, and the off state is invisible

The unreclaimable sweep runs in one of three modes — `off`, `shadow`, or
`active` — set by `--unreclaimable-sweep` with `SYNC_UNRECLAIMABLE_SWEEP` as the
environment fallback. An unrecognised value is rejected rather than defaulted,
because `active` is an assertion about the deployment and a typo must not
quietly become one.

**`active` is the shipped value, and `shadow` is only the compiled fallback.**
Every deploy shape in this repo sets it for `dev-health-reconciler`: the Helm
values and the root `.env.example` carry `SYNC_UNRECLAIMABLE_SWEEP=active`,
while `compose.yml` carries
`--unreclaimable-sweep=${SYNC_UNRECLAIMABLE_SWEEP:-active}` in `command:` —
The contract for that surface is that only credentials render
through `environment:`, so the flag is where a reader (and `docker compose
config`) can see it (the other Compose, Swarm and raw
Kubernetes shapes). The interpolated default keeps the operator override
either form would give. `ParseSweepMode("")` still answers `shadow` so a binary
run with no configuration at all cannot destroy work, but nothing ships in that
state any more.

That changed because the original justification for shadow-by-default — "every
deployment gets would-terminalize observability at zero write risk" — was only
half true in practice. No deploy shape ever set a value, so every deployment was
in shadow *by accident*, and the observability half had nothing acting on it:
sync run `115e6246`'s 17 stranded units were selected and reported every second
for thirteen hours and never terminalized. The assertion `active` encodes ("no
Celery consumer serves provider units for this deployment") is also now
unconditionally true — that compute was deleted outright — so there is no
deployment for which it could be false.

The reconciler logs the resolved mode once at startup
(`syncreconciler.unreclaimable_sweep_mode_resolved`, with `mode` and a `source`
of `configured` or `default`). Before that line, the only way to learn a
deployment's mode was to read the body of a WARN the sweep emits solely when it
has candidates — so an unconfigured deployment and a deliberately-shadowed one
were indistinguishable.

`off` returns a nil sweep, so the pipeline never calls it. That is the correct
mitigation for a broken sweep and it is also a trap: a merged fix looks deployed
while the override is still in place. **Reactivating is a deploy step, not a
merge step** — remove the override and confirm the sweep reports its
would-terminalize selection before considering `active`.

### One deadline per stage, not one deadline for the whole pipeline

The reconciler mutation pipeline (`internal/syncreconciler.MutationPipeline.Step`,
composed at `dependencies.go:250-323`) runs six stages every tick — lease
repair, the unreclaimable sweep, terminal delivery repair, the materializer,
the kernel (which also runs the publish closure inline), and the observer.
Previously all six shared **one** flat `context.WithTimeout` applied to
the whole `Step` call (`syncreconciler.Loop.step`'s `ObservationTimeout`,
2s by default) — so any one stage running long starved its siblings of
whatever time it left, and `Loop`'s `Errors()` channel treated the resulting
deadline as fatal to the **whole process**: `internal/platform/lifecycle`'s
component model tears every other running component down with it. A slow
terminal-delivery-repair join or cold-start latency in any other
stage reliably crash-looped the reconciler and, worse, re-relayed outbox work
on every restart cycle.

The fix is structural, not a bigger number:

* Each stage now runs under its **own** bounded sub-context, sized from what
  that stage actually does (`syncreconciler.DefaultStageBudgets`,
  `stage_budget.go`) — not a shared guess. The outer `Loop.step` envelope
  (`dependencies.go`'s `syncLoopConfig.ObservationTimeout`) is computed as the
  **sum** of those budgets plus a fixed scheduling margin, so the two cannot
  drift the way the flat-2s comment already had; it is a pure last-resort
  backstop now, not the primary bound.
* A stage classification decides what a failure does to the rest of the tick.
  Lease repair and the kernel abort the tick's remaining mutation work on
  failure (matching the pre-fix ordering exactly — a repair failure already
  skipped everything after it); the sweep, terminal delivery repair, and the
  materializer are continue-safe, since they operate on largely disjoint
  tables and a stall in one buys nothing by blocking the others. The observer
  always runs last regardless, because it is read-only and independent.
* Every stage's own failure is logged (`syncreconciler.stage_failed`) and
  counted (`sync_reconciler_stage_failures_total{stage}`,
  `sync_reconciler_stage_duration_seconds{stage}`) — visible on its own,
  whether or not it changes the tick's overall outcome.
* The materializer emits `syncreconciler.materializer_pass` on **every** pass
, carrying `dispatch` / `finalize` / `discovery` /
  `discovery_rearmed` / `post_sync` with the zeros included, plus `ran`,
  `failed_step` and `sqlstate`. Same contract, and the same reason, as
  `ready_finalize_pass` and `orphaned_unit_pass`: a stage that ran and found
  nothing has to be distinguishable in the log from one that never ran. It had
  none of this before — the four affected-row counts were computed, returned on
  `MaterializerResult`, and dropped by the pipeline, so a dispatch wakeup being
  re-armed (or silently not being re-armed) was invisible at every level, which
  is how a `planned` gap once stranded five runs unobserved for eleven
  days. The counts are published after `Materializer.Step` commits its own
  transaction, so none of them can describe rolled-back work. `dispatch` is an
  affected-row total including fresh inserts, **not** a re-arm count;
  `discovery_rearmed` is the only narrow recovery count today and the dispatch equivalent is a follow-up.
* The runaway report (`syncreconciler.dispatch_wakeup_attempts_exceeded`,
  ERROR) is emitted on **transition** into the over-threshold set and then on a
  growing interval — not once per tick. It is a pure read of a
  durable column, so a permanently stuck row used to produce one ERROR per
  second forever; `sync_run 1410329c` ran that way at `attempts=1344` for days,
  and a signal that never stops is the same as no signal. The line now carries
  `reason` (`first_seen` / `attempts_advanced` / `interval_elapsed` /
  `untracked`) and `state` — only `retrying` is reachable today, since nothing
  quarantines a dispatch wakeup yet. **The count did not get quieter**:
  `syncreconciler.runaway_dispatch_pass` states `total` / `sampled` /
  `truncated` / `emitted` / `suppressed` / `tracked` on every pass, zeros
  included, so every withheld ERROR is accounted for. Both bars — the interval
  and the attempts step — double on every re-emission and **saturate at a
  ceiling rather than wrapping**; growing only the interval leaves the storm
  intact through the attempts branch, which never consults it, and an
  UNCAPPED step wraps int64 to zero after ~57 doublings, which turns the
  anti-storm bar into a guarantee of the storm (a zero bar is cleared by every
  row on every tick, including a static one). The at-cap condition — the
  tracking map full while a truncated sample rotates new ids through it — is
  reported as ONE condition on its own growing interval, never once per row,
  and its `untracked` count is on the per-pass line every pass so rate-limiting
  the ERROR cannot make an untracked row silent. A row is forgotten only when a report actually **delivered** and
  was not truncated (an aborted tick, a faulted statement or a truncated sample
  are not evidence a row cleared), with a six-hour TTL as the backstop and a
  hard tracking cap past which a row is emitted rather than swallowed. No write
  changed: `runawayDispatchAttempts` still decides nothing, and backoff plus a
  terminal quarantine state remain open work.
* Critically, **the process no longer dies for this**. `Loop.run` only tears
  the process down for an error class it cannot self-heal from; a stage
  degrading (wrapped in `syncreconciler.ErrDegradedStage`, produced only when
  the observer itself fails — see the doc comment on that sentinel for why
  the observer is the one stage whose own failure still has to be reported as
  a `Step` error) logs, keeps the loop ticking, and self-heals on the next
  successful tick instead.

Pathway note: this changed error/deadline handling only. It did not change
which pool any stage runs on, which tables it reads or writes, or the lock
ordering the kernel mermaid diagram later in this document describes — that
diagram and the "Components that hold more than one pool" table above remain
accurate as-is.

### Repair failures must name themselves

`internal/syncreconciler` returns one package-wide sentinel, `ErrUnavailable`,
from 61 lines across 8 files, with the text "sync dispatch observer database
unavailable" (`internal/syncreconciler/observer.go:41`). The observer is often
uninvolved; the message names it because every stepper shares the error.

That collapse hid the 42501 above for the whole window between deploy and
diagnosis, and root-causing it required correlating Go logs against the
PostgreSQL server log by hand. The same shape exists one layer
down, where `errIdempotencyUnavailable`
(`internal/jobruntime/idempotency_postgres.go:30`) covers at least nine
distinct conditions and surfaces as `dev-health job failed [idempotency]`
.

Keeping connection material out of an error is correct. Discarding the SQLSTATE
and the statement identity is not: a 42501 is a provisioning defect an operator
can fix, and a connection refusal is a wait. Collapsed into one string, they are
indistinguishable, and they demand opposite responses.
`internal/storage/postgres/posture_diagnostics.go` is the precedent for naming a
privilege gap without leaking a DSN.

### What no seam covers

A unit that was never published has no lease to expire, no delivery to repair,
and no job to rescue. Nothing reaches it. That is the class of failure
named — units claimed, flipped to `dispatching`, and then never published
because the runtime had the dataset disabled — and it is why the unreclaimable
sweep exists as a distinct seam rather than an extension of lease repair.

The general rule: **a recovery loop can only reach work that left a durable
trace it knows how to read.** When adding a state transition, check which seam
would find a process that died immediately after it.

## Worker-group semantics: identity only, never routing

`WorkerGroup` (`internal/platform/config/config.go:112-114`) is the whole
contract, verbatim: "WorkerGroup is an observability identity only. It never
selects queues or changes handler construction." A worker's `--worker-group`
flag is a label. A worker's `--queues`/`-Q` flags are what it executes.
Nothing else reads `--worker-group` to decide behavior — routing is queues,
full stop.

That distinction has exactly four consumers, and none of them route:

| Consumer | What it does with the group label |
| --- | --- |
| `worker_instances` presence / `EXPECTED_WORKER_GROUPS` health | the chart's `goWorkers.expectedWorkerGroups` value (rendered as `EXPECTED_WORKER_GROUPS`) (`heavy,ops,sync,sync-provider`) tells `/health/workers` which presence rows to expect before it flips from Celery-authoritative to Go-authoritative. It deliberately excludes `reconciler`/`scheduler`/`stream-*`: those run a separate role with their own `/healthz` and never register `worker_instances` presence. An earlier reconciler cut misread this variable as a *rollback-safety* declaration (`internal/reconcilerservice/dependencies.go`, the `buildUnreclaimableSweep` doc comment) — wrong, because the variable's own contract excludes the reconciler and because rollback safety already rests on the durable `worker_job_routes` row, not on an env list. |
| `workerctl workers status` grouping | `internal/workersctl/queue_status.go`'s `manifestQueueStatusSource.Status` keys live presence rows by `WorkerPresenceSummary.WorkerGroup` and cross-checks each group's queue set against the deployment manifest (`slices.Equal(summary.Queues, queues)`) — a display and consistency check, not a dispatch decision. |
| `joboperator` drain-and-mutation targeting | `internal/joboperator/service.go`'s `Queues`, `Drain`, and `Undrain` all take a `group string` and validate it with `isValidWorkerGroup` before acting. An operator drains *a group* (a named, deployed set of replicas) — the group answers "which replicas do I signal," never "which queue does this job kind go to." |
| Log labels | `Config.LogAttrs` (`internal/platform/config/config.go:764-767`) emits `worker_group` as a `slog` attribute alongside `queue_workers`, purely so a log line can be filtered to one deployed group. |

A worker-group name (`heavy`, `ops`, `sync`, `sync-provider`, and the
non-queued `reconciler`/`scheduler`/`stream-*` roles) is therefore a
deployment-chosen label with no effect on what code runs. The compose
invariant this rests on is stated once and enforced at startup: **the
selected queue set must equal the constructed handler set**
(`Registry.ValidateStartup`, also stated above under
[Process roles](#process-roles)) — naming a queue the binary cannot serve
fails readiness rather than starting a process that silently consumes
nothing, and the reverse (a binary that could serve a kind but wasn't given
its queue) simply never sees that work. Group names could be renamed,
merged, or split without touching a single handler; only a `--queues` change
does that.

This is the exact confusion this section exists to close: a worker-group name
carries no routing information whatsoever, in either direction. If you need
to know what a group *runs*, read its `--queues`/`--queue-concurrency` flags
(`deploy/go-workers/deployment.json`, or the rendered `args:` in
`compose.yml` / the Helm template), never its name.

## Two planes, not a route-flag plane: what runs vs. where it's served

**RATIFIED 2026-08-21** (decision record): there are exactly two planes, and a route env-var plane
is not one of them.

| Plane | Answers | Authority |
| --- | --- | --- |
| Intent ("what should run") | Did the user turn this dataset on? | `IntegrationDataset.is_enabled` — the sync config, and nothing else |
| Serving ("where/whether it can run") | Does any deployed worker consume this queue? | `-Q`/`--queues` topology in tracked service definitions (compose/k8s/Helm) |

**Capability is always-on.** A route that shipped — code merged, reviewed,
registered — is executable; there is no third, invisible plane that hides
shipped functionality behind an environment flag. The ~40
`WORKER_*_ENABLED` provider-route switches are **deleted** — not migrated to
a database table, not kept as a break-glass switch. They no longer exist on
any surface: not in the Go binary's config, not in the Python producer, not
in `compose.yml`, `.env.example`, the go-workers overlay, or Helm. (Root
`compose.yml` no longer defines any Celery service at all -- the celery-legacy fleet was
deleted outright.) Two Go
tests enforce that and will fail CI if any of it comes back:
`TestNoRouteEnablementVariableIsReadAnywhere` walks `internal/`, `cmd/` and
`src/dev_health_ops/` for a `WORKER_*_ENABLED` read, and
`TestNoRouteEnablementSurfaceExists` proves the names are inert.

**The durable lever is `-Q`, and it is the only one.** A route that is not
running has exactly two visible explanations — the user disabled the dataset
in their own sync config, or no deployed worker consumes that route's queue
in a tracked service file. Do not document any third.

## Queue topology

The Go fleet serves **10** River queues, listed in the process table above.
The Celery fleet declared **23** — Redis lists, not PostgreSQL rows, a
different transport entirely. **Every Python celery worker service has been
stopped in production since 2026-08-19**, and the
service definitions were deleted outright from every compose surface (Celery
transport is not a rollback target; the
production Compose file and the Swarm stack altogether). The table below is now a purely
curated historical record (see the next section), kept for the
`route`/`rollback_route` values still recorded per kind in
`contracts/jobs/v1/migration-state.json`. Nothing in this section describes a
currently-running Celery consumer. The Go/River plane is the live system.

**One exception, stated explicitly rather than glossed over:**
`sync.provider_unit` is not yet promoted — `migration-state.json` records it
as `state: canary`, `route: river_canary`, `rollback_route: celery`, and
[`deploy/go-workers/CUTOVER-RUNBOOK.md`](https://github.com/full-chaos/dev-health-ops/blob/main/deploy/go-workers/CUTOVER-RUNBOOK.md)
says so in its own words: "`sync.provider_unit`. Migration `0066` deliberately
leaves it on the `river_canary` route seeded by `0061`. Promoting it is its
own reviewed change." Every other registered kind shows `state: go_default`
in the same file (`system.sync_coverage_refresh` shows `celery_removed`,
meaning it never had a Celery queue to roll back to at all). The generated
table below carries this per-kind state for every row, flagged with ⚠ where
it isn't `go_default`, so a reader does not have to infer canary-ness from
the fleet-wide retirement date.

**A second known gap, not fixed by this page:** `deploy/go-workers/README.md`'s
"deployment runbook" section and `deploy/go-workers/deployment.json`'s
checked-in `deployment_state: coexistence_disabled` / zero-`desired_replicas`
defaults describe the pre-migration additive coexistence procedure (the state
before `CUTOVER-RUNBOOK.md`'s Phase 1 runs) and have not been updated to
reflect the completed 2026-08-19 retirement of Celery. A reader who opens that README
first will see "Go-only is not production-authorized" and "both queues and
all provider routes remain Celery-owned," which reads as a flat contradiction
of this page. It is a documentation-currency gap in that file, not a
disagreement about what actually happened — this page and `AGENTS.md`'s CLI
quickref both already treat the 2026-08-21 Celery retirement as settled. Fixing that
README/manifest staleness is follow-up work.

The two vocabularies share only four names — `metrics`, `reports`, `sync`,
`webhooks` — and the overlap is coincidental, not a contract. `-Q` on a Go
binary names **Go River queue names only**; passing a Celery-only name such
as `backfill` fails startup validation, because the selected queue set must
equal the constructed handler set.

Queue names are validated as a character set, not as a shape, so dotted
subpath names such as `sync.github.heavy` already parse. That is deliberate
forward-compatibility; a future tightening to flat names would break it.

Queue selection and concurrency are per-process flags. What a worker
*executes* follows from the queues it consumes, and nothing else. There is no
longer a second, environment-only surface alongside it: the 40
`WORKER_*_ENABLED` provider route switches — which the Python planner also
read, so that producer and consumer could disagree about what to plan versus
what to serve — are deleted. Two hand-maintained copies of that
mapping is what stranded 54 units in production; the replacement is not a
better-shared mapping but the removal of the second plane entirely. What a
pair is *capable* of is the checked-in capability matrix
(`contracts/provider-matrix/v1/matrix.json`, `route_ready` and `plannable`);
what *should* run is `IntegrationDataset.is_enabled`; where it *can* run is
`-Q`.

### The Celery-to-River queue mapping (generated)

**Source of truth:** `deploy/go-workers/deployment.json` (Go process/queue
manifest), `contracts/jobs/v1/registry.json` (kind → queue, timeout,
attempts), and `contracts/jobs/v1/migration-state.json` (per-kind rollout
`state`/`route`/`rollback_route` — the actual authority on whether a given
*kind*, not just its queue, has cleared canary) are the live producers. The
Celery side of the table is now a purely hand-curated historical record
(`CELERY_CORRESPONDENCE`, cited inline): the Celery `-Q`
service definitions were deleted outright from every compose surface, so there is no
longer a producer file to derive or cross-check it against. The table below
is rendered by `cigate docs gen-queue-mapping`; the generator still
asserts every Go process and every registered kind is accounted for, and
fails the build rather than silently dropping or mislabeling a row when a
producer changes. `docs:check-fast` /
`cigate docs check-queue-mapping-drift` fail if this block is stale — run
`make docs:generate-queue-map` and commit the result after
changing any of the source files.

<!-- BEGIN GENERATED QUEUE MAP -->
| Go process (binary) | Go queue | Job kind(s) | Timeout(s) | Max attempts | Historical Celery queue(s) | Historical Celery consumer(s) | Plane / route status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `heavy` (`dho`) | `investment` | `investment.materialize` | 7200 | 3 | — | — | Go-native -- no Celery predecessor<br>`investment.materialize`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `heavy` (`dho`) | `metrics` | `metrics.daily_dispatch`<br>`metrics.daily_finalize`<br>`metrics.daily_partition`<br>`metrics.remaining.capacity`<br>`metrics.remaining.complexity`<br>`metrics.remaining.dora`<br>`metrics.remaining.membership_backfill`<br>`metrics.remaining.recommendations`<br>`metrics.remaining.release_impact`<br>`metrics.remaining.work_item_attribution` | 300-7200 | 3-5 | `metrics`, `backfill` | `worker-heavy` | Celery dormant since 2026-08-19; Go/River live<br>backfill's family (metrics.remaining.membership_backfill) rides this queue, not a dedicated Go 'backfill' queue.<br>`metrics.daily_dispatch`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.daily_finalize`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.daily_partition`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.capacity`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.complexity`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.dora`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.membership_backfill`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.recommendations`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.release_impact`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`metrics.remaining.work_item_attribution`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `heavy` (`dho`) | `reports` | `report.execute_on_demand`<br>`report.execute_scheduled` | 900 | 3 | `reports` | `worker` | Celery dormant since 2026-08-19; Go/River live<br>`report.execute_on_demand`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`report.execute_scheduled`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `heavy` (`dho`) | `workgraph` | `workgraph.build` | 3600 | 4 | `default` | `worker` | Celery dormant since 2026-08-19; Go/River live<br>work_graph_tasks.py routed through the shared 'default' catch-all, not a dedicated queue.<br>`workgraph.build`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `ops` (`dho`) | `coverage` | `system.sync_coverage_refresh` | 900 | 3 | — | — | Go-native -- no Celery predecessor<br>`system.sync_coverage_refresh`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `ops` (`dho`) | `heartbeat` | `system.heartbeat` | 30 | 1 | `default` | `worker` | Celery dormant since 2026-08-19; Go/River live<br>system_ops.phone_home_heartbeat routed through 'default', not a dedicated queue.<br>`system.heartbeat`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `ops` (`dho`) | `retention` | `system.llm_budget_stale_reservations`<br>`system.retention_cleanup` | 60-300 | 2-3 | — | `beat` | Go-native consolidated sweep; historical retention work was several discrete Beat-scheduled tasks (retired, e.g. ask-dev-retention-sweep)<br>`system.llm_budget_stale_reservations`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`system.retention_cleanup`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `ops` (`dho`) | `webhooks` | `operational.billing_notification`<br>`operational.webhook_delivery` | 120-900 | 4 | `webhooks` | `worker` | Celery dormant since 2026-08-19; Go/River live<br>`operational.billing_notification`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`operational.webhook_delivery`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `reconciler` (`dho`) | `—` | — | — | — | — | — | Go-native -- no Celery predecessor<br>Control loop, not a River queue -- no -Q for this process. |
| `scheduler` (`dho`) | `—` | — | — | — | `scheduler` | `beat` | Celery Beat retired 2026-08-21; Go scheduler is sole production owner<br>Control loop, not a River queue -- no -Q for this process. |
| `stream-external` (`dho`) | `—` | — | — | — | `external-ingest` | `worker-external-ingest` | Celery dormant since 2026-08-19; Go stream runner live<br>Valkey stream consumer, not a River queue -- no -Q for this process. |
| `stream-ingest` (`dho`) | `—` | — | — | — | `ingest` | `worker-ingest` | Celery dormant since 2026-08-19; Go stream runner live<br>Valkey stream consumer, not a River queue -- no -Q for this process. |
| `stream-pagerduty` (`dho`) | `—` | — | — | — | — | — | Go-native -- no Celery predecessor<br>Valkey stream consumer, not a River queue -- no -Q for this process. |
| `sync` (`dho`) | `sync` | `sync.external_push_expiry_sweep`<br>`sync.provider_oauth_revocations`<br>`sync.team_autoimport`<br>`sync.team_repo_ownership_derivation` | 300-900 | 2-3 | `sync` | `worker` | Celery dormant since 2026-08-19; Go/River live. Historically also the shared fallback queue for all providers with PROVIDER_SYNC_QUEUES_ENABLED off.<br>`sync.external_push_expiry_sweep`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`sync.provider_oauth_revocations`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`sync.team_autoimport`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`sync.team_repo_ownership_derivation`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |
| `sync-provider` (`dho`) | `sync_provider` | `sync.provider_unit`<br>`system.dimension_fold` | 120-900 | 2-5 | `sync.github`, `sync.gitlab`, `sync.linear`, `sync.jira`, `sync.launchdarkly`, `sync.github.light`, `sync.github.medium`, `sync.github.heavy`, `sync.gitlab.light`, `sync.gitlab.medium`, `sync.gitlab.heavy`, `sync.jira.medium`, `sync.linear.medium` | `worker`, `worker-heavy` | Celery fleet-wide dormant since 2026-08-19; Go/River live. This queue's one kind (`sync.provider_unit`) was still `canary` per-kind for a time after the fleet-wide Celery retirement -- its own migration has since completed too (see below). Enablement is -Q topology plus the user's own sync config: the route-flag removal deleted the provider/dataset WORKER_*_ENABLED switch plane outright, so a shipped route is always executable and nothing hides it behind an environment flag.<br>The per-provider cost-class split (light/medium/heavy) has no Go equivalent yet -- parked. All cost classes collapse onto the single sync_provider queue in Go.<br>`sync.provider_unit`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json)<br>`system.dimension_fold`: state=`celery_removed` ⚠, route=`river`, rollback_route=`none` (migration-state.json) |

Celery queues carrying no work reachable through a Go queue at all (telemetry, not routed work):

| Celery queue | Why it has no Go queue |
| --- | --- |
| `monitoring` | queue-depth telemetry; superseded by native worker_jobs_available / worker_job_oldest_age_seconds / worker_execution_saturation_ratio metrics, not a queue |
<!-- END GENERATED QUEUE MAP -->

### `metrics.daily_partition`'s native-family dispatch: pre_bridge vs post_bridge phases

`metrics.daily_partition` (`internal/jobs/metrics/daily/daily.go` `PartitionHandler.Work`) fans out ~24 per-repo/day metric families, cutting them over from the Python compatibility bridge one at a time (`families.json`'s `"port": "go"`). The dispatch order per partition was: run every registered native Go family (`SetNativeFamilies`, `PartitionHandler.computeNativeFamilies`) → call the Python compatibility bridge with a skip-list naming whichever natives just succeeded.

A SECOND phase exists for `work_item_state`, because it broke that assumption: its native executor reads `work_item_team_attributions`, a table the STILL-PYTHON `work_item_attribution` family writes fresh inside the SAME partition's bridge call. Running `work_item_state` in the original (now `pre_bridge`) phase meant its Go read happened BEFORE that write -- a codex review round caught this as a same-partition staleness bug, not merely the already-disclosed "coverage caveat" of the read-not-recompute design.

The fix is additive, not a rewrite of the existing dispatch: `families.json` gained an optional `"phase"` field (`"pre_bridge"`, the default when omitted -- every existing family needs no edit; `"post_bridge"` -- new). `PartitionHandler` gained `SetPostBridgeNativeFamilies` (`internal/workerservice/daily.go` registers `work_item_state` there, not in the `SetNativeFamilies` map) and `computePostBridgeNativeFamilies`. `Work`'s dispatch is now: pre_bridge natives run → their names, PLUS every registered post_bridge family name UNCONDITIONALLY, are excluded from the bridge call (`skipFamiliesForBridge`) → the bridge runs (computing `work_item_attribution` among whatever else was not skipped) → post_bridge natives run, now against fresh data.

**Fail-open asymmetry, by design:** a `pre_bridge` family's runtime failure still has the bridge as a fallback (it was never told to skip that family). A `post_bridge` family's runtime failure does NOT -- the bridge was already told to skip it (skipFamiliesForBridge cannot know in advance that the later post_bridge run will fail), so a `post_bridge` failure means zero rows for that family this partition, surfaced only via the same `DailyMetricsNativeFamilyOutcomeRefused` telemetry every native-family refusal already uses.

**This phase is temporary per family it's declared for**, not a permanent second tier: `families.json`'s `"phase_note"` on `work_item_state` says so explicitly -- once a later change ports `work_item_attribution` to a native Go executor, that executor can simply run BEFORE `work_item_state` within the ordinary `pre_bridge` phase (in-process sequencing, no cross-phase call needed), and `work_item_state` moves back to `pre_bridge` (or drops the field).

### `metrics.remaining.extra_metrics` / `metrics.remaining.team_metrics`: retired, not fixed

Both kinds were registered handlers (`internal/workerservice/daily.go`) with
zero producer anywhere — the fixed-schedule fanout (`internal/scheduler/fixed
/producers.go`'s `RemainingMetricsFanoutProducer.byScheduleID`) and the
post-sync scope switch (`internal/workerservice/sync_dispatch.go`'s
`postSyncRemainingScope`) both skipped them, so no partition was ever
enqueued in either environment.

Wiring a fixed-schedule entry for each (matching
`complexity_daily_fanout`/`release_impact_daily_fanout`/
`recommendations_daily_fanout`/`membership_backfill_daily_fanout`'s pattern)
and rejected it: `daily_metrics_fanout`'s then-existing Python compatibility
bridge (deleted 2026-09-07; this paragraph records the state
at the time of the decision, not today's)
(`daily.HTTPCompatibilityExecutor` →
`/internal/worker/daily-metrics/v1/execute` → `_run_daily_direct` →
`run_daily_metrics_job`,
`ops/src/dev_health_ops/metrics/job_daily.py:729-1446`, removed with the Python api) already computes and
writes every table both families targeted — `compute_team_wellbeing_metrics_daily`
(team_metrics_daily; this function has since been deleted and its call
site outright, team_metrics_daily is now written exclusively by the native
Go executor, TeamWellbeingExecutor -- this historical analysis is unaffected
since the bridge covered every table listed here at the TIME of this ruling),
`_write_compounding_risk_for_day` (compounding_risk_daily),
`compute_release_confidence`/`quality_drag`/`pipeline_stability`, and
`run_benchmarking_for_day` (benchmarking_rollups) unconditionally on every
partition call, plus `compute_ic_metrics_daily`/`compute_ic_landscape_rolling`
on the paired finalize call. Wiring a second schedule that called
`metrics.remaining.extra_metrics`/`team_metrics` (whose own handlers called
the SAME `run_daily_metrics_job` a second time,
`worker_metrics.py`'s now-deleted `_run_extra_metrics`/`_run_team_metrics`)
would have double-computed and double-written against the same ClickHouse
tables every night rather than closed a coverage gap.

**These inline call sites in `job_daily.py`, driven by
`daily_metrics_fanout`, were the producer of record at the time of this
ruling for every table either retired family would have written** —
`_write_compounding_risk_for_day` (compounding_risk_daily),
`compute_release_confidence`/`quality_drag`/`pipeline_stability`,
`run_benchmarking_for_day` (benchmarking_rollups), and, on the finalize call,
`compute_ic_metrics_daily`/`compute_ic_landscape_rolling` still are. Team
metrics is the one exception: `compute_team_wellbeing_
metrics_daily` was deleted outright, so `team_metrics_daily` is now written exclusively
by the native Go `TeamWellbeingExecutor`, not by this fanout at all.

Leaving the two kinds registered-but-unreachable was judged itself the
broken state the audit exists to catch, so the orchestrator ruled retirement
must mean full removal, not a dormant registration: the `Kind*` constants,
their contract definitions, their `RemainingMetricsPartitionPayload`-typed
Go args, the `internal/workerservice/daily.go` handler bindings, the
`contracts/jobs/v1/registry.json`/`migration-state.json` rows, the
`internal/jobs/metrics/remaining/families.json` family entries, the
`worker_metrics.py` HTTP-bridge handlers and their scope-contract classes,
and the `deploy/go-workers/deployment.json` kind list were all deleted in
the same change. This means there is no new pathway to diagram: nothing
changed in how `daily_metrics_fanout` reaches those tables — the two
`metrics.remaining.*` kinds simply no longer exist, guarded by
`TestExtraMetricsAndTeamMetricsWereFullyRetired` in
`internal/scheduler/fixed/producers_test.go`.

## The native sync-dispatch coordinator pathway

The last of three sync-dispatch families
(`finalize_sync_run`, `run_sync_reference_discovery`, `dispatch_sync_run`) runs
native Go, off the HTTP compatibility bridge. This is the full pathway a
scheduled sync now runs end to end, one hop per process/pool boundary. Every
node is tagged with the database role it actually executes as — **domain**,
**queue** (queue-control), or **coordinator** — using the same three-role
vocabulary as [Three database roles, and pool-per-query](#three-database-roles-and-pool-per-query).
A hop with no Postgres role at all (an HTTP call, a cache read) is tagged
**external**.

```mermaid
flowchart TD
  subgraph SCHED["dev-health-scheduler — OccurrenceReconciler.Materialize, one call, three sub-steps"]
    MATREAD["Loads the plan, resolves the credential stamp<br/>(reads feature_flags/org_feature_overrides FOR UPDATE)<br/>[coordinator — coordinatorTx]"]
    MATDOMAIN["Writes sync_runs / sync_run_units<br/>(its own transaction, commits first)<br/>[domain — materializer.domainPool.Begin]"]
    MATOUTBOX["Inserts sync_dispatch_outbox(kind=dispatch)<br/>(same coordinatorTx as the read above)<br/>[coordinator]"]
  end

  subgraph RECON1["dev-health-reconciler — dispatch wakeup drain"]
    KDISP["MutationPipeline kernel claims the outbox row<br/>[queue — queueControlPool.Begin]"]
    PUBDISP["Resolves the domain reference, then publisher.Publish<br/>inserts the River dispatch_sync_run job<br/>[domain read + queue write]"]
  end

  subgraph WDISPATCH["dev-health-worker — NativeDispatchSyncRunService.Dispatch"]
    GATE["Gate chain: stale-reference / missing-run / feature gate<br/>(CanonicalIncidentDecision, non-locking) / reference-discovery /<br/>DispatchGuard total-cap (tier_limits + organizations + org_licenses)<br/>[domain]"]
    BUDGET["BudgetGuard: observe / enforce / cooldowns,<br/>chunked estimate-bridge call to the Python HTTP bridge<br/>[domain, plus external HTTP to Python]"]
    CLAIM["Atomic claim + ValidateClaim +<br/>providersync route-ready/plannable check<br/>[domain]"]
    PUB["producer.Publish inserts worker_job_outbox<br/>[domain]"]
  end

  subgraph RECON2["dev-health-reconciler — joboutbox.Relay.Step"]
    RESOLVE["routes.Resolve(kind) per claim<br/>(jobroute.Controller on coordinatorPool)<br/>[coordinator]"]
    HOLD["celery / paused route: releaseClaim, hold — no River insert<br/>[queue]"]
    INSERTUNIT["river-routed: RiverInserter inserts the provider-unit job<br/>[queue]"]
  end

  subgraph WUNIT["dev-health-worker — provider-unit job execution"]
    JIRA["Jira incidents: PostgresIncidentEntitlement.Require re-check<br/>before fetch + at the ClickHouse write boundary<br/>[domain]"]
    PD["PagerDuty (every dataset): the SAME PostgresIncidentEntitlement.Require<br/>re-check at the same two seams<br/>[domain]"]
    ARMFIN["Unit terminal path arms the finalize wakeup:<br/>sync_dispatch_outbox(kind=finalize_sync_run)<br/>[domain]"]
  end

  subgraph RECON3["dev-health-reconciler — finalize wakeup drain"]
    KFIN["kernel claims the outbox row [queue]"]
    PUBFIN["resolves the domain reference, then publisher.Publish<br/>inserts the River finalize_sync_run job [domain read + queue write]"]
  end

  subgraph WFIN["dev-health-worker — NativeFinalizeSyncRunService"]
    TERM["Terminalize sync_runs / sync_run_units;<br/>observeTerminalSyncRun updates backfill_jobs / job_runs<br/>[domain]"]
    COV["invalidateSyncCoverageForIntegration: advisory xact lock,<br/>then UPDATE sync_coverage_projections SET invalidated_at,<br/>updated_at (both now(), as the Python ORM update does)<br/>(once-only branch, inside the finalizing tx)<br/>[domain]"]
    COMMIT["tx.Commit"]
    EPOCH["invalidateCoverageCache: INCR + EXPIRE<br/>cache_epoch:org:{org_id} via VALKEY_URI (DB 1), 5s bound,<br/>AFTER commit, once-only branch only; failure is logged +<br/>counted, never fails the committed finalize<br/>[external — Valkey, no Postgres role]"]
    CNT["emitted_total{provider}++ always;<br/>consumed_total{provider}++ only on Valkey ACK<br/>(devhealth_sync_coverage_cache_invalidations_*)"]
  end

  subgraph CACHEHOP["Former Python API (removed) — home / explain read path"]
    EPOCHREAD["epoch_cache_key: ONE GET of cache_epoch:org:{org_id}<br/>via REDIS_URL (same Valkey, DB 1); absent / memory fallback = 0<br/>[external — Valkey, no Postgres role]"]
    VALKEY["TTLCache entry home:{filters, _org_id, _cache_epoch}.<br/>Epoch changed ⇒ miss ⇒ recompute from ClickHouse +<br/>sync_coverage_projections; old entries age out by TTL (60s/120s)<br/>[external — Valkey; recompute reads ClickHouse + domain]"]
  end

  MATREAD --> MATDOMAIN --> MATOUTBOX --> KDISP --> PUBDISP --> GATE --> BUDGET --> CLAIM --> PUB --> RESOLVE
  RESOLVE -->|route ready| INSERTUNIT
  RESOLVE -->|celery or paused| HOLD
  HOLD -.->|route resumes, next Step| RESOLVE
  INSERTUNIT --> JIRA
  INSERTUNIT --> PD
  JIRA --> ARMFIN
  PD --> ARMFIN
  ARMFIN --> KFIN --> PUBFIN --> TERM --> COV --> COMMIT --> EPOCH --> CNT
  EPOCH -.->|"INCR lands in the shared keyspace"| EPOCHREAD --> VALKEY
```

**Reading the pathway by role, not by process:** the same three-role split
this page documents everywhere else holds here too, and it is more layered
than a single label per hop. `Materialize` is not coordinator-only: it reads
and locks on the caller's `coordinatorTx` (`OccurrenceReconciler`'s own pool,
`internal/schedulerservice/dependencies.go`'s `NewOccurrenceReconciler(
coordinatorPool, ...)`), but the domain-owned write
(`sync_runs`/`sync_run_units`) runs in a SEPARATE transaction the
materializer opens on its own `domainPool` and commits BEFORE the
coordinator side writes the `sync_dispatch_outbox` wakeup in the original
`coordinatorTx` — this is the one place Option B deliberately widens the
coordinator role to also read/lock feature entitlement in the same pass as
its own domain-shaped work (see the `daily_metrics_runs`/`organizations`
dual-role reasoning in `internal/storage/postgres/domain_authorization.go`'s
`coordinatorPosture()` doc comment — Celery Beat, which this replaces,
already spanned both table sets under one identity).

Every outbox **drain** (`MutationPipeline`'s kernel) claims the row on the
**queue-control** pool (`internal/syncreconciler/kernel.go`'s
`NewKernel` doc comment: "mutation begins only on the least-privilege
queue-control pool") — not domain, despite the SAME-named
`worker_job_outbox`/`joboutbox.Producer` pattern elsewhere on this page
putting the claim on domain; the two outbox implementations disagree on this
by design (`sync_dispatch_outbox` is coordinator-owned control-plane data,
`worker_job_outbox` is domain-owned). The claim step also resolves the
domain reference (a domain-pool read) before the queue-pool `River` insert.

Route resolution in the relay (`routes.Resolve(kind)`, `joboutbox.Relay.Step`)
runs on the **coordinator** pool too:
`internal/reconcilerservice/dependencies.go`'s `jobroute.NewController(
coordinatorPool, ...)` is the exact controller instance threaded into
`joboutbox.NewRelayWithRoutesRecoveryAndStrandRepair`. An earlier draft of
this page (and of this PR's own doc comments) stated this ran "under the
queue role" — wrong, caught by codex round 3, corrected here and at its
other two sites in `internal/syncdispatchruntime/native_dispatch_sync_run_service.go`.

`NativeDispatchSyncRunService` and `NativeFinalizeSyncRunService` DO run
entirely on the **domain** pool — `dev-health-worker` never opens a
coordinator pool at all, which is exactly why `DispatchGuard`'s `tier_limits`
read had to be dual-granted rather than left coordinator-only (see the dual-grant table list in `domainPosture()`'s doc comment).

**Two former gaps this diagram once stated explicitly rather than glossing
over, both kept here as their closure records, matching
this page's own convention of naming a known gap in place rather than
smoothing it into the happy path (see, elsewhere on this page, the
`worker_job_routes`/sweep defect under [Which pool every component is
constructed on](#which-pool-every-component-is-constructed-on) and the
documentation-currency gap under [Queue
topology](#queue-topology)):**

- **PagerDuty execution-time canonical-incident re-check (closed).**
  Jira's unit execution re-verifies entitlement at two points before trusting
  the feature gate Dispatch read earlier in the same pass; PagerDuty units
  formerly had no equivalent call, an asymmetry that mattered once
  the Dispatch gate became non-locking. Both providers now share ONE
  implementation, `internal/providersync/incident_entitlement.go`
  (`PostgresIncidentEntitlement.Require`, non-locking, called through
  `requireIncidentEntitlement`), at the same two seams: every PagerDuty route
  handler's `Collect` before the first provider request, and every PagerDuty
  ClickHouse sink's `WriteEffect` before the connection is touched. A refusal
  is counted on the single shared series
  `dev_health_provider_incident_entitlement_refused_total{provider,dataset,seam}`
  and terminalizes the unit as `feature_disabled`
  (`internal/jobs/providerunit/providerunit.go`, `FeatureDisabledCategory`),
  the category Python's `_classify_error` stamps for the same refusal. The
  worker refuses to construct any PagerDuty executor without the entitlement
  (`internal/workerservice/provider_sync.go`, `errWorkerDependencyUnavailable`),
  the same fail-closed posture Jira incidents already had.
- **Estimate against actual.** The dispatch pass writes the estimates a
  unit is admitted on to `result.observations.budget_estimate`. The execution of a
  complete route counts every wire request of every client the unit uses in a
  `providerfoundation.RequestLedger` carried in its context, per (route family,
  dimension); a route labels its requests only where one dimension carries several
  families of the unit's estimate (`budgetAccount`). The success finish puts the
  estimates back on the result it stores (that write replaces the unit's result) and
  adds `observations.budget_comparison` with the rows Python's calibration join
  reported: unlabelled requests take the one estimated family of their dimension
  that has no labelled requests, several open families become one joined `a+b` row
  with `family_resolved=false`, requests no estimate covers are `unbudgeted_actual`,
  and a row with an estimate is assessable only on `rest_core` and `search` (request-count dimensions), while a row with no estimate is assessable on any dimension (a zero baseline) and warns as `unbudgeted_actual`, as Python did. The actuals cover
  the finishing attempt (`budget_comparison_attempt_scope`), like Python's one run of
  a unit; the rows are `incomplete` when earlier attempts or chunks exist or when the
  ledger dropped requests past its 50 keys. The finish logs
  `sync_provider_unit.budget_comparison` at Info, and for each underestimated row
  `sync_provider_unit.budget_underestimated` at Warn and
  `dev_health_provider_budget_underestimate_total{provider,dataset,dimension}`.
- **The finalize → cache hop (closed).** Previously the
  native finalize's only invalidation was the Postgres one
  (`invalidateSyncCoverageForIntegration`, `native_finalize_sync_run.go`),
  so the home dashboard's Valkey-backed `TTLCache` served pre-finalize
  coverage until TTL; the hop cost three investigation rounds on
  2026-08-22. Worse than the ticket recorded: the wrappers that looked
  like the cache's invalidation path (`invalidate_on_sync_complete` from
  `workers/system_webhooks.py`, `invalidate_on_metrics_update` from
  `workers/metrics_daily.py`) invalidate by `gql_tag:` index, and
  `GraphQLCacheManager.set_query_result` — the only writer of that index —
  has no caller in `src/`, so both had always invalidated zero keys.
  The fix is a per-org **cache epoch**: the home/explain keys embed the
  full filter payload and cannot be enumerated, so instead every org has
  one key `cache_epoch:org:{org_id}` (contract:
  `contracts/cache-invalidation/v1/org_cache_epoch_key.json`, regenerated
  from the Python producer `core.cache.org_cache_epoch_key` and asserted by
  `internal/cacheinvalidation/contract_test.go`). Readers folded its value
  into the key (`api/services/filtering.py::epoch_cache_key` in the Python api, removed with it; the Go api caches no home or explain response. One GET per
  request; absent = 0, UNREADABLE = bypass the cache for that request rather
  than guess 0); the Go finalize INCR+EXPIREs it **after**
  `tx.Commit` on the once-only branch (the `already_dispatched` re-finalize
  skips it, exactly like the Postgres invalidation), bounded to 5s, and a
  failure is logged (`finalize_sync_run.coverage_cache_invalidation_failed`
  with `sync_run_id`/`org_id`/`integration_id`/`provider`) and counted but
  never fails the committed finalize. Telemetry pair:
  `devhealth_sync_coverage_cache_invalidations_emitted_total{provider}` and
  `..._consumed_total{provider}`; `emitted - consumed > 0` is the alert.
  `invalidate_cache_for_event` now bumps the same epoch, so the webhook
  producer clears the home cache too. The metrics_daily finalize
  (`daily.FinalizeHandler`) bumps the same epoch after `CompleteFinalize`
  commits, because the post-sync daily metrics land after the sync-run bump
  (5s bound; failure logs
  `daily finalize: coverage cache epoch bump failed after commit` with
  `dependency=valkey`, counts
  `daily_finalize_coverage_cache_bump_failed_total`, and never fails the
  committed finalize). With `VALKEY_URI` set, the daily family opens Valkey on
  the first finalize, not at boot: the bump is optional, so an
  unreachable Valkey costs the bump only and never stops the worker group
  that serves `metrics` (and with it its other queues). A failed open is tried
  again on the next finalize. With `VALKEY_URI` unset, the family builds
  without the bump and logs a warning.
  **Deployment coupling:** the Python
  API reads `REDIS_URL`, the Go worker reads `VALKEY_URI`; both must name
  the SAME Valkey and DB — every checked-in deployment uses
  `redis://valkey:6379/1`, and `internal/storage/valkey/factory.go`'s
  `Validate` refuses any DB but 1 (pinned by
  `TestValkeyFactoryPinsTheSharedKeyspace`). `buildSyncCoordinatorWorker`
  refuses to build without `VALKEY_URI`, the same way it refuses without
  ClickHouse. The epoch key's expiry (30 days, refreshed on every bump)
  exceeds the longest epoch-scoped entry TTL Python allows (3600s) by a
  factor of 100 so an expired epoch can never resurrect live entries.
  **Scope:** only the epoch-scoped caches (`HOME_CACHE`, `EXPLAIN_CACHE`)
  react; the GraphQL `CachedDataLoader` entries
  (`api/graphql/loaders/base.py`, `make_cache_key` + `mget`, 300 s TTL) are
  not epoch-aware and stay TTL-only — a follow-up, not part of this change.

### The post_sync fan-out: outbox states and its durable outcome

Finalize writes the run's once-only ledger row in `sync_run_post_dispatches`
(kind `post_sync`) and arms the `post_sync` row of `sync_dispatch_outbox` as
`pending`, in one transaction. The kernel claims that row and moves it to
`dispatched` when it inserts the River `post_sync` job. Nothing closes a
`post_sync` row after that: `dispatched` is its last state, for a fan-out that
did its work and for one that never ran.

The River job row does not last either. River's job cleaner deletes a finished
job row once its state's retention has passed: by default 24 hours for a
`completed` row and 7 days for a `discarded` one (`RIVER_COMPLETED_JOB_RETENTION`,
`RIVER_DISCARDED_JOB_RETENTION`; see
[Workers and jobs](../../operate/run/workers-and-jobs.md)).

So the durable record of a fan-out is the ledger row. The fan-out
(`NativePostSyncService.Fanout`, `internal/syncdispatchruntime/native_post_sync.go`)
stamps two columns on it inside its own transaction, after every stage and just
before the commit-time check:

| Column | Value |
| --- | --- |
| `post_sync_outcome` | The fan-out outcome token: `published` (a daily run was started) or `no_repositories` (no plan, or a plan with no daily work). |
| `post_sync_committed_at` | When the first committed fan-out wrote the outcome: the clock time of its last write, right before its commit. |

The stamp commits with the work or rolls back with it, and the first committed
outcome is kept: a later delivery of the same run changes nothing. So, after the
River job row is gone:

| Ledger row | Meaning |
| --- | --- |
| `published` | The fan-out committed and started daily work (its products are keyed `post-sync:<run id>`). |
| `no_repositories` | The fan-out committed with no daily work: a no-op plan, or work other than daily metrics. |
| both NULL | No committed fan-out is on record: it never ran, never committed, or ran before the columns existed (no row is backfilled). |

The domain role, which runs the fan-out, holds UPDATE on these two columns
only; every other ledger column stays insert-once. A delivery that is not
current writes nothing. A run with no ledger row is not an error: the fan-out
commits and logs one `post_sync_fanout.outcome_ledger_absent` warning with the
run id.

## Deployment couplings

### Ordering is a dependency chain, not a convention

```text
migrate                (Alembic + ClickHouse, Python image)
  └─ go-river-provision   (creates roles, first grants)
      └─ go-river-migrate     (River bundle; REVOKE + authoritative re-grant)
          └─ go-contractcheck     (validates registry + deployment manifest)
              └─ workers / reconciler / scheduler / stream runners
```

Each step is gated on the previous completing successfully
(`compose.yml`). Role provisioning runs
*after* the Python migration so that guarded grants see every current semantic
table, including on an already-initialised volume.

### Two images have to move together

Provisioning (`go-river-provision`, `dho migrate roles`) and the River migration
run from the **Go operator image** (`DEV_HEALTH_GO_OPERATOR_IMAGE`; the chart's
provision-roles Job runs `dho migrate roles` on it). The posture assertions that check those grants ship in
the **Go worker image**, the dho image (`DEV_HEALTH_GO_DHO_IMAGE`).

**A posture change requires both images to be bumped in the same deploy.** Bump
only the worker image and the new assertion checks grants the old provisioning
never made; bump only the ops image and the new grants fail an old assertion
that does not declare them. Either way the fleet refuses to start, which is the
safe direction — but it is a deploy-time cause with a startup-time symptom, and
the two look unrelated.

### A posture-manifest change is a lockstep migrate + worker deploy

A change to any runtime role's declared posture manifest (`domainPosture` /
`queuePosture` / `coordinatorPosture` in
`internal/storage/postgres/domain_authorization.go`) is a stricter version of
"two images have to move together" above: it is not enough for the *right*
images to eventually run, they have to be *lockstep with the migrate that
last ran*. On 2026-09-07, commit `165eed2e91` widened a grant and its
matching manifest entry in one commit. `go-worker-migrate`
(`cmd/dev-health-worker-migrate`, the `go-river-migrate` Compose service) ran
from a current image and applied the wider grant; `go-worker-heavy`,
`go-worker-ops`, `go-scheduler`, `go-reconciler`, and three stream runners
were still running images built *before* that commit. Their compiled-in
manifest declared the narrower grant, so `CheckRolePosture`'s excess-privilege
catch-all refused every one of them — two crash-looped, five sat `not_ready`
for hours (one, 9h) with **no crash loop and no alert**, because nothing
asserted image freshness against the migrate that last ran.

The fix has three parts:

* `go-worker-migrate` stamps a sha256 digest of the manifest it just applied
  (`postgres.PostureManifestDigest()`) into `worker_posture_manifest_applied`
  on every run, keyed by digest so re-running with the same manifest just
  bumps `applied_at`.
* Every `go-*` binary recomputes the identical digest from its own
  compiled-in posture at startup and gates readiness on
  `posture_manifest_lockstep` (`internal/platform/postureguard`): if a
  *different* digest is now the most recently applied one **and** this
  binary's own digest was applied at an earlier time, it refuses with an
  ERROR naming both digests and "rebuild/redeploy this image" instead of the
  opaque `PostgreSQL readiness check failed` the incident produced — plus a
  `dev_health_worker_posture_manifest_mismatch{service}` gauge. A binary whose
  digest was never recorded as applied (it may simply be ahead of the last
  migrate run) is not refused here; the existing `domain_postgres` missing-grant
  check already covers that direction.
* `deploy/go-workers/check_go_containers.sh` is the operator-facing check for
  an already-running Compose project: it compares every `go-*` service
  container's image ID (never a tag — see the "compare binaries, not tags"
  lesson from the incident) and names the odd ones out.

### An `.env` edit can move a pool out from under a running worker

Compose derives a config hash from the environment. Editing `.env` therefore
recreates dependent containers, and a recreated `postgres` or pooler comes back
on a **new IP**. Workers that already started hold pools and cached DNS against
the old one.

Both 2026-08-20 production incidents ran through this path. In one, a pooler
recreate seventeen seconds after the last successful claim left every worker
unable to claim for two hours. In the other, two pgbouncers served
a cached negative lookup for about three minutes, which was long enough to burn
a `max_attempts = 3` job's entire retry budget and discard it permanently
.

Two structural facts follow, and both are open:

* **Readiness is evaluated at startup only.** `preclaim-readiness`
  (`internal/workerservice/preclaim_readiness.go#preclaimReadinessComponent.Start`) correctly refuses to start a
  worker whose pools are unreachable, and it fails closed. But it is never
  re-evaluated, so a dependency that leaves *after* admission is invisible: the
  containers stayed `Up (healthy)` with no restarts through the whole two-hour
  window.
* **Queue depth reads as idle, not stalled**, when jobs are minted and
  discarded at the same rate. Depth stays at zero either way.

Plan an environment edit as a fleet event: restart the workers after the pooler
settles rather than trusting them to reconnect.

### Runtime containers are distroless

Worker containers run as `65532:65532`, read-only, with all capabilities
dropped and no shell. `docker exec … sh` does not work on them. Diagnostics
have to come from logs, metrics, or a separate container on the same network.
Note also that compose stacks on a shared host may attach to more than one
network; a lookup that works from one stack can fail from another.

## Operator surface

`dho workers` requires domain, queue-control, and coordinator database connections.
Startup checks each role's posture with its own pool. The command uses a fixed
operator principal and no bearer token. Access to execute it with these database
credentials is the operator boundary.

Enforced by: `TestStartupPairsEachRolePostureWithItsOwnPool` in
`internal/workersctl/operator_authority_inventory_test.go` and
`internal/joboperator/auth_test.go`.

`jobs retry` and `jobs cancel` are advertised and **cannot succeed in Phase 1**.
`PostgresDomainGuard.Check`
(`internal/joboperator/domain_guard.go:27-43`) returns
`ErrDomainPreconditionUnsupported` from every branch, including `default`, and
ignores the requested action entirely. It is the only implementation of the
`DomainGuard` interface in the repository — there is no richer guard sitting
unwired.

The refusal is deliberate and correct: the frozen contracts name
`schedule_occurrence` and `maintenance_run` domain links, neither has an
authoritative semantic table yet, and treating the envelope UUID as domain truth
would make retry unsafe. What is not correct is that an operator learns it only
after configuring database connections and getting the flag order right.

**There is currently no supported path to re-drive a stranded job**, which is
why a repair loop cannot delegate to the operator retry path and has to own its
re-arm.

The required environment and the flags-before-positional rule are in the
[CLI reference](../../reference/cli/index.md#worker-operator-cli).

## Contract and registry

`contracts/jobs/v1/registry.json` declares each kind's queue, timeout, attempt
limit, delivery semantics, idempotency policy, and domain link. It is validated
by `go-contractcheck` before any long-running process starts, and it is the
source for startup validation, Python enqueue options, deployment queue-coverage
tests, and operator redaction.

Job arguments carry a versioned envelope
(`contracts/jobs/v1/envelope.schema.json`). Credentials, source records, SQL,
report text, and raw webhook bodies are referenced by identifier, never copied
into the queue. Removing, renaming, or changing the meaning of a field requires
a new contract version; adding an optional field does not.
