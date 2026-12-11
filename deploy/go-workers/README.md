# Go worker deployment

> **Running the cutover?** Use
> [`CUTOVER-RUNBOOK.md`](./CUTOVER-RUNBOOK.md). It is the single end-to-end
> procedure for cutover day: preconditions, Celery drain order, the `0066`
> authorization (set, run, verify, **unset**), per-kind verification, and
> rollback. This file remains the deployment and coexistence reference it
> depends on.

`deployment.json` is the deployment manifest shared by the job contract,
connection-budget checks, and stack renderers. Its River entries are deployment
groups. They select registered queues; they are not application worker types
and do not change the canonical job-kind-to-queue mapping.

Each `dev-health-worker` process receives its explicit, static queue set,
per-queue concurrency, group label, and shutdown budget as command arguments.
The set is normalized and checked against the registry before readiness. Empty,
unknown, duplicate, malformed, or conflicting selections fail closed. Runtime
queue reconfiguration is not supported. Environment equivalents remain
fallbacks for existing supervisors and conflict with the matching argument.

The deployment owns the group name, queue concurrency, replica count, resource
limits, autoscaling policy, and shutdown budget. A worker process constructs one
River client for all of its selected queues. If a separate process boundary is
needed, deploy another group; do not hide another client inside the process.

Groups can be disjoint or intentionally overlap:

```text
sync-workers      -> sync, sync_provider
analytics-workers -> investment, metrics, reports, workgraph
metrics-overflow  -> metrics, webhooks   (overlaps metrics intentionally)
```

River distributes claims safely among all consumers of an overlapping queue.
There is no global unique-queue-owner requirement.

The manifest also budgets one concurrent `dho workers` invocation
with two domain and two queue-control session connections. The operator is a
one-shot authenticated CLI, not a replica-bearing process, and its dedicated
image target receives the operator token only when an operator invokes it.
`runtime_role_env` is the shared non-secret identity contract for every future
Go workload renderer: runtime DSN usernames must match both declared role names
before a process can become ready.

(Historical: the Compose, Swarm and Kubernetes stacks and the Go workload
overlays this paragraph described are deleted, CHAOS-6950; the Helm chart and
`compose.yml` render the Go topology.) Static deployment-contract tests bind
the chart, the shared PgBouncer budget, and the one-shot migration wiring to
the real manifests.

The contract gate validates that:

- every registered River job kind keeps its canonical queue mapping;
- every deployment group selects only registered queues;
- every selected queue has explicit deployment-owned `queue_workers` capacity,
  and queue telemetry uses that same denominator;
- disjoint and overlapping queue groups both validate;
- each worker process has exactly one River client;
- every started River client registers type-only rescue workers for every
  bounded job kind it does not execute. River elects one maintenance leader
  per schema, not per queue, so a partial registry can otherwise discard
  another queue's stuck job as unhandled;
- `MIGRATION_DATABASE_URI` is available only to the one-shot migration job;
- the one-shot operator has an exact token/DSN/config surface and is included
  in both direct and PgBouncer client connection budgets;
- every River/control process receives separate domain and queue-control DSNs;
- maximum River session-pool connections plus the transaction PgBouncer server pool and
  server reserve stay below PostgreSQL `max_connections`; the PgBouncer term
  multiplies `default_pool_size` by the declared `(database,user)` pool count;
  and
- maximum domain client connections stay below the PgBouncer client budget.

`postgres_budget.server_max_connections` in `deployment.json` must equal the
real, configured `max_connections` of the shared PostgreSQL server — it is not
a Go-stack-only figure, because the transaction pool it counts is the same
endpoint Python/Celery domain traffic uses too (CHAOS-3945). It was raised
100 -> 200 to match a measured production value; the prior 100 predates that
measurement and was already stale, independent of any pooler resize.
`server_reserved_connections` is a flat, deliberately approximate buffer for
everything this budget does not enumerate by name (operator psql sessions,
managed-Postgres incidentals); it is not a per-consumer reconciliation.

The budget is calculated from each group's `max_replicas`, including groups
disabled by default, and one client per process. Enabling the complete declared
topology cannot silently exceed the checked-in ceiling. Groups may remain at
zero replicas until their readiness dependencies, ownership route, and canary
evidence are approved.

`desired_replicas` is the reviewed replica request for each deployment group.
Validation rejects a desired count outside `min_replicas..max_replicas`, and
the deployment tests require the Helm chart to render that same value. Change the manifest and all renderer outputs in one review.

River groups also declare `shutdown_grace_seconds`. It must cover the longest
registered job timeout for that group plus 60 seconds for terminal claim
finalization. Set it per group; do not inherit it from a fixed application
topology.

### River maintenance and premature terminal delivery recovery

Queue separation controls execution only. River's maintenance election is
schema-wide, so every started worker client carries type-only rescue coverage
for the job kinds owned by the other queues. These workers cannot perform
domain effects: an incorrectly queued job is cancelled fail-closed. Their
purpose is to give JobRescuer the real kind, timeout, and retry shape even when
the elected maintenance client consumes a different queue.

The sync reconciler also repairs the historical failure produced by a partial
maintenance registry. It re-arms a dispatched sync outbox row only when the
linked River row is finalized as `discarded`, still has attempts remaining,
and its latest error is exactly River's unhandled JobRescuer error. The current
unpaused River route generation must still match. Ordinary provider failures,
explicit cancellation, and exhausted jobs remain terminal. The replacement is
published through the existing outbox attempt and route-generation fences; do
not reset these rows manually or broaden the recovery predicate.

## CHAOS-3052 deployment runbook

`deployment_state` (CHAOS-5541) is now `go_default`: `deployment.json`'s nine
Go processes all declare `enabled_by_default: true` with
`desired_replicas: 1`, matching the production topology `compose.yml` (root)
already runs unconditionally. This is a **declaration of intent** in the
checked-in manifest, not by itself a live scale.

The Helm renderer now defaults to `replicas: 1` for every group too, matching
`desired_replicas` (the Swarm, raw Kubernetes and production Compose renderers
this paragraph also named are deleted, CHAOS-6950). Rendering or scaling a Go
workload does **not** transfer a job, queue, or scheduler marker to Go on its
own either -- that is governed separately (`contracts/jobs/v1/migration-state.json`'s
per-kind route, and `internal/scheduler/sync/ownership.go`'s own, unrelated
`coexistence_disabled` scheduler-owner mode).

### Images and topology

Every Go service runs from one image, `dev-health-go-dho` (the
`docker/go-worker.Dockerfile` `dho` target): `dho worker` runs the
deployment-selected queue groups, `dho reconciler` and `dho scheduler` run the
control loops, and `dho stream-runner` runs the stream profiles (external,
ingest, pagerduty). All workload definitions
run as UID/GID `65532`, deny privilege escalation, use a read-only root
filesystem, and expose only the operator HTTP surface on port 8080:
`/healthz`, `/readyz`, and `/metrics`.

The separately deployable `sync-workers` group can consume `sync`,
`sync_provider`, or both, as selected by deployment. A group that consumes both
queues uses one River client and must have handlers for every selected queue.
Two groups may instead select disjoint queues, or may intentionally overlap a
queue when River claim sharing and the combined capacity budget are reviewed.
Both queues and all provider routes remain Celery-owned unless a reviewed route
release says otherwise.

### `OPERATIONAL_ORDERING_CONTRACT` rollout: export it for the migrate job AND every worker, in the same deploy pass (CHAOS-4587)

**Incident this closes:** `go-worker-heavy` crash-looped locally (RestartCount
6, observed 2026-08-30 08:31Z) after ClickHouse migration 067 flipped
`operational_incidents` to ordering-contract 2 while no deploy artifact in
this tree set `OPERATIONAL_ORDERING_CONTRACT` for any Go runtime process. The
migrate step ran with `OPERATIONAL_ORDERING_CONTRACT=2` exported by hand
(applying 067), but no worker service *referenced* that variable at all —
Compose only forwards a shell/`.env` variable into a container when a service
explicitly names it, so every worker fell back to the binary's own omitted
default (contract 1) and refused to start against the now-contract-2 table.
Two Go call sites enforce this refusal
(`internal/jobs/metrics/remaining/dora_native_clickhouse.go`,
`internal/providersync/pagerduty_services_effects_clickhouse.go`); there is no
ClickHouse-side downgrade path once the shadow-exchange in 067 has run.

Every deploy artifact in this directory tree now *references*
`OPERATIONAL_ORDERING_CONTRACT` for every long-running Go process that can
read a canonical operational table (`heavy`, `ops`, `sync`, `sync-provider`,
`reconciler`, `scheduler`, and all three stream-runner profiles — the full
`processes` list in `deployment.json`), so an explicit export now actually
reaches them. **The default is `2`**, production's contract: the migrate Job
now runs `dho migrate upgrade`, which applies the contract-2 ClickHouse head and
refuses any other value, so every topology defaults the migrate Job and every
worker to contract 2 together. Concretely:

1. **Never restart a contract-1 binary against a contract-2 (post-067)
   table**, and never restart a contract-2 binary against a contract-1
   table — either direction fails a canonical-table read/write with
   `operational_old_writer_rejected` or an ordering-contract stale-state
   error, and there is no automatic recovery.
2. **Ordering contract 1 is unsupported (D3635).** An environment whose
   ClickHouse is still contract 1 (067 not applied) is below the head: `dho
   migrate clickhouse upgrade` refuses it with the `below_head` error and
   there is no upgrade path (the 067 rebuild exists only in the Python chain,
   which is being deleted). Re-create the database from the head before
   deploying. `dho migrate clickhouse status` reports where a database stands
   without changing it. One resolver reads the variable in every Go binary but the backfill verb
   (`operationalordering.ResolveValue`, CHAOS-7421; `dho backfill operational`
   keeps its Python-parity parser until CHAOS-7308 deletes the Python): unset or `2` is contract 2
   and any other value, `1` included, is refused; the chart's own fallback is
   `"2"` too. Where the contract is set by hand:
   - **Compose**: every `migrate`/worker service in `compose.yml` references
     `${OPERATIONAL_ORDERING_CONTRACT:-2}`.
   - **Helm**: `goWorkers.operationalOrderingContract` (default `"2"`) feeds
     the migrate Job and every worker group.
3. The Python `api` and `metrics-api` services no longer exist in
   `compose.yml`, so there is nothing to wire for them.
   `src/dev_health_ops/storage/operational_current.py` still reads the same
   env var for its own reader-shape selection.

### Health is a work-receipt, not process liveness (CHAOS-4029)

**Incident this closes:** on 2026-08-20 every Go worker answered `/readyz`
`200 OK` for two hours while discarding every job it claimed. `pgbouncer-1`
was recreated 17 seconds after the workers passed their one-time,
startup-only `preclaim-readiness` gate; nothing re-observed the domain pool
afterward, so admission (checked once, at boot) and execution capability
(never re-checked) silently diverged. The queue read as **idle**, not
**stalled** — jobs were minted and discarded at the same rate, so depth
stayed at zero and nothing alerted.

**What changed:** every required readiness check registered by
`internal/platform/health.Registry` already runs fresh on **every**
`/readyz` poll and `/metrics` scrape, not only at startup (`Registry.Readiness`
→ `CheckRequired`) — that part of the fix predates this ticket. What was
missing is two check FAMILIES no existing dependency probe reproduced:

1. **`domain_transaction`** (`dev-health-worker`, `dev-health-reconciler`,
   `dev-health-scheduler`; CHAOS-6800 for the last two, CHAOS-6818 for the worker;
   replaces the worker's `idempotency_backend`) — a bounded BEGIN/rollback on the
   process's dedicated one-connection READINESS pool (`RuntimePools.DomainProbe`,
   the same pool `domain_postgres` and `posture_manifest_lockstep` use), run
   synchronously and fresh on every readiness poll. `domain_postgres` is a
   role-POSTURE introspection query and does not prove a transaction can be
   opened; this does. It never touches the shared WORK pool.
2. **`execution_liveness`** (`dev-health-worker` ONLY) — claim evidence only
   (`claim_liveness.go`): a queue with available jobs and no handler invocation
   inside the staleness window (60s) turns it red; an empty queue is healthy,
   and so is a full queue whose every running slot is inside a handler (long
   jobs). A full queue with a slot stuck BEFORE its handler (River counts it as
   running) is not healthy: `HandlerReturned` pairs `HandlerInvoked` so the
   check can tell. The same holds with NO backlog (the only claimed job stalls at
   its `Begin`): a slot seen stuck before its handler on every poll for longer
   than the window, with no handler activity on the queue for that window, turns
   it red; a job merely between claim and handler, or a busy queue whose handlers
   keep running, never does. A slot waiting on a full concurrency budget (the
   Postgres organization lease, or the remaining-metrics in-process organization
   and ClickHouse read/write semaphores) counts as accounted for, like a slot
   inside a handler, but only up to the lease TTL plus the window (16 minutes); a
   longer wait still reads as `slot_stuck_before_handler`. `HandlerInvoked` fires only after every pre-handler gate,
   including the idempotency claim's `Begin` on the WORK pool, so **a job that
   fails at `Begin` produces no evidence: failing jobs are how a stale or
   recreated pooler (CHAOS-4029) turns readiness red**. This replaced the
   worker's ticking work-pool self-probe (removed in CHAOS-6818): with no way to
   tell "the work pool is busy" from "the transaction path is broken" except a
   heuristic over shared-pool contention, every such heuristic found a new hole
   in review. The stale-pooler scenario is pinned by
   `TestARecreatedPoolerFlipsReadinessThroughFailingJobsWithinTheWindow`.

**Class rule (D2588):** readiness = "can this replica run its own checks on its
own probe pool". It is never a heuristic over shared work-pool contention.
Work-pool saturation is an operator signal only:
`<service>_database_pool_saturation_ratio{pool="domain"}` (plus `_acquired_conns`
and `_max_conns`) and a rate-limited warning log; it never decides ready/not-ready.
`dev-health-reconciler`/`dev-health-scheduler` do not run `execution_liveness`:
their own poll loops already self-register staleness checks
(`reconciler_loop`/`sync_dispatch_observer`/`scheduler_loop`) tied to real step
success. The `*_execution_liveness` self-probe gauges/counters
(`dev_health_execution_liveness_seconds_since_success{probe=...}`,
`dev_health_execution_liveness_probe_failures_total{probe=...}`), the
`self-probe-*` lifecycle components and `worker_readiness_busy_total` no longer
exist for any of the three services.

**Idle-safety without a startup deadlock:** the claim clock is seeded to
"now" at construction, not the zero value. `claimLivenessReady` is one of
the checks `preclaimReadinessComponent` evaluates BEFORE the River client
ever starts, so a zero-seeded clock would require evidence (a real claim)
that cannot yet exist on every restart. Seeding to "now" treats admission as
the starting gun and gives the real consumer a full staleness window to make
its first claim — see `newClaimLiveness`'s doc comment.

`domain_transaction` is synchronous (no first-sample gap) and self-heals the
moment the dependency recovers; no restart is needed. `dev-health-scheduler` additionally keeps its
`executed_proof_evidence` check (CHAOS-4124) unchanged.

**Telemetry:** every registered check gets a per-name gauge
(`dev_health_runtime_check_failed{check="execution_liveness"}`,
`{check="domain_transaction"}` etc, `internal/platform/health/server.go`).

**Operator troubleshooting:** `/readyz` reporting `execution_liveness` failed
with `domain_transaction` green on `dev-health-worker` means no job is reaching
its handler while work is waiting: either the consumer is wedged (deadlock,
stuck goroutine) or every job fails at its idempotency `Begin` on the WORK pool
(stale pooled connections after a pooler recreate — check the worker log for the
Begin error and `worker_database_pool_saturation_ratio`). `domain_transaction`
failing means the readiness pool cannot open a transaction RIGHT NOW: check the
pooler (`pgbouncer`) first, not the role's grants (that is `domain_postgres`).

**Queue saturation log (`queue_saturation`):** the worker's queue-health loop
logs one line per queue whose per-process ratio (running jobs over that
process's `MaxWorkers`) is above 0.9. It is WARN only when due `available`
jobs wait on that queue; a full replica with nothing waiting logs at DEBUG
(CHAOS-14869), because a queue with one slot is "saturated" by a single running
job. This is not the KEDA signal: the KEDA trigger counts `available`, due
`scheduled` and `retryable` jobs and excludes `running`, so a saturated
replica scales out only once the backlog passes `queueDepthPerReplica`.

### Stream-runner profiles remain separate

`dho stream-runner` (the `dev-health-go-dho` image) keeps the stream runner's runtime profiles. The
`external`, `ingest`, and `pagerduty` stream profiles are separate process
roles, use stream-specific configuration, and are not queue groups. Do not use
their profile setting to configure `dev-health-worker`.

Porting a provider/dataset pair to a `route_ready` Go complete-route handler
(the `CompleteRouteHandler`/`EffectSink` pattern `launchdarkly/feature-flags`,
`github/repo-metadata`, `github/commits`, `github/prs`,
`gitlab/repo-metadata`, `gitlab/commits`, `gitlab/commit-stats`, and the
mutually exclusive `gitlab/cicd` + `gitlab/tests` aliases already ship)
is a separate,
code-level recipe, not a deployment-manifest concern — see
[`provider-sync-porting-recipe.md`](./provider-sync-porting-recipe.md) and
`contracts/provider-matrix/v1/README.md`'s per-pair "Activation status"
sections.

### Coexistence canary

1. Compose runs a fail-closed bootstrap chain before any Go workload:
   canonical `migrate` (Alembic and ClickHouse), `go-river-provision`
   (idempotent post-Alembic runtime-role grants), `go-river-migrate` (`dho migrate
   river --apply-and-check`: the pinned River migration, then a schema check),
   then `go-contractcheck` (the embedded job registry and deployment groups).
   Every edge requires `service_completed_successfully`; a failed
   one-shot leaves the Go services unstarted. The elevated DSN is confined to
   `go-river-migrate` as `GO_WORKER_MIGRATION_DATABASE_URI`; a Go workload
   receives `POSTGRES_URI` and `WORKER_DATABASE_URI`, never
   `MIGRATION_DATABASE_URI`.
2. Verify the deployed immutable image contains the matching deployment
   manifest and `contracts/jobs/v1/registry.json`; then deploy the
   coexistence topology (the Compose and Swarm overlays that used to do this
   are deleted, CHAOS-6950; locally `docker compose up -d` brings up
   `compose.yml`):

   **Helm/Kubernetes (CHAOS-4195):** the Celery `worker`/`beat` templates and
   manifests, and the `values-go-workers-coexistence.yaml` overlay that
   staged the Go path beside them, are deleted -- there is no Celery fleet
   left to coexist with. `helm upgrade --install dev-health
   deploy/helm/dev-health` renders
   the Go topology (CHAOS-5541: every group at `replicas: 1`, matching
   `deployment.json`'s go_default posture) with no extra values file or
   separate `apply`; scale groups per step 3 below.

   This bootstrap validates schema and contracts only. It does not invoke
   `dho workers`, mutate a worker route, or transfer Celery/Beat
   ownership. For an existing local Postgres volume, the post-Alembic
   provision step is what grants access to tables that did not exist when
   `/docker-entrypoint-initdb.d` originally ran.

3. Scale each reviewed group independently, never above its declared maximum.
   Wait for `/readyz` and confirm its selected queue set, per-queue
   concurrency, worker identity, one-client count, and connection budgets
   before allowing an autoscaler or adding a second replica.
4. Run `dho workers workers queues status`. Confirm each group's
   `queues`, `desired_replicas`, expiring `live_replicas`, `queue_backlog`,
   `active_jobs`, `drain_state`, and connection-budget headroom.
5. Scrape `/metrics` and alert on all three capacity signals before proceeding:
   `worker_jobs_available` (depth), `worker_job_oldest_age_seconds` (oldest
   age), and `worker_execution_saturation_ratio` (configured worker capacity).
   These stay dashboard/alerting-only signals (Grafana, `alerts/rules.yml`) --
   they do NOT drive autoscaling; see below. Also watch
   `worker_database_pool_saturation_ratio` and the checked-in Go-worker
   Grafana dashboard.

## Autoscaling (KEDA, CHAOS-5594)

The Helm chart's per-group `autoscaling.enabled` renders a KEDA
`ScaledObject` + a shared `TriggerAuthentication`
(`deploy/helm/dev-health/templates/go-worker-keda.yaml`), gated on
`goWorkers.enabled` and each group's own `autoscaling.enabled`. Disabled
(the default) renders nothing -- same as before this ticket.

**Signal:** river_job backlog (`available` + due `scheduled` + `retryable`,
`running` excluded -- it is in-flight, not waiting) for the group's own
queues, read through the existing transaction pooler with a dedicated
read-only role (`devhealth_keda_readonly`) registered as one more
`goWorkers.pgbouncer.transaction.extraUsers` entry (`go-pgbouncer.yaml`,
CHAOS-5616's mechanism) -- never a new pooler, never an inline credential:
the ScaledObject's trigger metadata carries host/port/userName/dbName
(non-secret), TriggerAuthentication carries only the password. The trigger
`host` is the pooler's namespace-qualified FQDN, not the bare Service name,
because keda-operator evaluates the trigger from its own standalone `keda`
namespace, where a bare name does not resolve.

**Why not the old HPA:** the previous `autoscaling/v2` HorizontalPodAutoscaler
here scaled on External metrics `worker_jobs_available` /
`worker_job_oldest_age_seconds` / `worker_execution_saturation_ratio` (still
emitted at step 5 above, for dashboards/alerting), which required a
Prometheus Adapter mapping those exact names into the External Metrics API.
That adapter was never built, so those HPAs sat at `<unknown>` and never
scaled anything -- this is the CHAOS-5594 footnote Chris asked about
("why aren't the workers autoscaling?"). KEDA's `postgresql` scaler queries
river_job directly and needs no adapter.

**Never autoscaled:** `reconciler` and `scheduler` are coordinator singletons
per the umbrella's Autoscaling contract (`deploy/docs/canonical-deployment.md`)
-- the chart fails the render if either sets `autoscaling.enabled: true`.
Stream-runner groups (`stream-ingest`/`stream-external`/`stream-pagerduty`)
are event consumers with their own backpressure, not River queue consumers
(no `queues` key) -- the chart fails the render if one sets
`autoscaling.enabled: true` for the same reason: there is no backlog signal
to read. Size those by fixed `replicas` instead.

`RIVER_KEDA_READONLY_DATABASE_ROLE` (`devhealth_keda_readonly`,
SELECT-only on `river_job` and on `public.sync_run_units`, the go-sync planned-backlog
trigger's table, plus an explicit USAGE on schema `public`, CHAOS-6946) is provisioned by the same
`…-provision-roles` Helm hook as the three runtime logins
(`dho migrate roles` on the pinned operator image since CHAOS-6951; no psql, no
Python image), whenever a `goWorkers` group has
`autoscaling.enabled: true` -- no hand-run script needed.

A group's ScaledObject renders the `river_job` trigger above and, for each entry of
`autoscaling.extraTriggers` (`name`, `query`, `targetQueryValue`), one more `postgresql`
trigger over the same pooler, login and TriggerAuthentication (KEDA scales to the largest
answer). The river_job trigger cannot see a unit that is planned but not yet dispatched (a row
of `public.sync_run_units`, not a River job), so the `sync` group carries a `planned-units`
trigger (`status = 'planned'` and due, target 150 per replica, CHAOS-6938); a query may read
only what the KEDA login holds SELECT on. `extraTriggers` on a group with
`autoscaling.enabled: false` is refused at render time.
6. Keep Celery consumers and Beat running during coexistence. A failed Go
   readiness, queue age threshold, or saturation threshold means scale the
   affected group back to zero; do not reroute work as a recovery action.

Normal replica shutdown is process-local: mark that instance draining, stop
its River client, then remove its presence row. Do not use a queue-set drain
for an ordinary rollout or downscale because it pauses the named queues for
the whole group.

Use an explicit queue set for a deliberate drain or resume. The group and every
queue are required, and the action is audited:

```bash
dho workers queues drain \
  --group analytics-workers \
  --queue metrics --queue reports \
  --reason deploy_drain \
  --correlation-id rollout-2026-08-15

dho workers queues undrain \
  --group analytics-workers \
  --queue metrics --queue reports \
  --reason deploy_resume \
  --correlation-id rollout-2026-08-15
```

### Go-only is a release gate, not a switch

(Historical: the Compose `compose.go-workers-only.yml` overlay, deleted in
CHAOS-6950, scaled Celery worker/Beat consumers to zero without deleting their
definitions or Valkey DB 0.) **Helm/Kubernetes are Go-only by
construction since CHAOS-4195** (the Celery `worker`/`beat` templates,
manifests, and the `go-workers-only.yaml`/`values-go-workers-only.yaml`
scale-to-zero overlays that used to gate them are deleted, not retained at
zero) -- there is nothing left to scale down on those two paths. This does
not relax the release gate below: whichever path you deploy on, use it only
after all of the following are recorded in the owning route release:
executable River handlers, explicit route/rollback ownership, cross-process
quiescence, scheduler policy parity,
provider sync (`sync_provider`) contract support where applicable, and a
successful coexistence canary. The current checked-in contract fails these
conditions, so Go-only is not production-authorized.

## Running a Go worker topology against local Postgres (CHAOS-3142)

These are the wiring facts discovered while exercising the additive Go path
(`go-worker-migrate` → `go-worker` → `go-reconciler`) end to end against a
local Postgres/ClickHouse/Valkey stack. They apply to any compose project
that starts these services, not to one specific file — see that project's
own compose file(s) for exactly which services exist and where.

> **`docker compose config` prints every resolved secret in cleartext**,
> including `SETTINGS_ENCRYPTION_KEY`, database passwords, and any real
> credential env vars — it resolves and dumps the fully-interpolated
> compose document, not a redacted one. Do not run it against a real
> environment's `.env` and paste the output anywhere, including into an
> agent transcript or a chat log. To check whether a variable is wired at
> all without revealing its value, grep the rendered `services.<name>` block
> for the *key* name only, or use `docker compose config --services` /
> `--format json` piped through `jq 'del(...)'` to strip the fields you
> don't need before looking at it.

### Bring-up order: the schema is a prerequisite, never a `depends_on` of a long-running process

The one-shot `migrate` service runs `dho migrate upgrade --river`: the
PostgreSQL head, the standard feature flags, the ClickHouse head, then the River
schema when `MIGRATION_DATABASE_URI` is set. The one-shot setup services
(`go-river-provision`, `go-river-migrate`, `go-contractcheck` and the four
`*-route-activate` services) wait on it. No long-running Go process (worker,
reconciler, scheduler, stream runner) declares `depends_on: migrate`.
`compose.yml` has no profiles.

Bring the application schema current first, from the `migrate` service (its image
is `dho`, so the arguments after the service name are `dho` arguments):

```bash
docker compose run --rm migrate migrate postgres upgrade

# Confirm the application schema is current before going further.
docker compose run --rm migrate migrate status --check

# Only then start the Go path.
docker compose up -d go-worker-heavy go-reconciler
```

If the database is behind `0065`, nothing fails loudly at migration time — the
River grants are `to_regclass`-guarded so a migration can never fail on a
missing table, they simply no-op. What you get instead is `go-reconciler`
staying unready. Since CHAOS-3142 that path logs the precise missing
`table.privilege` gaps via `DiagnoseRolePosture`, so the cause is legible
rather than a bare "dependency unavailable"; see the migrations section below.

### One compose project owns one Postgres cluster

Docker Compose tracks container ownership by `(project name, service name)`.
Two different compose files that both declare the same top-level `name:`
believe they own the same containers — an `up` from either one can silently
recreate the other's already-running `postgres` container in place, with
whatever role/database/PGDATA layout *that* file happens to declare. This
is not a hypothetical: it is the CHAOS-3142 incident (2026-07-25) that
motivated hardening `ops/compose.yml`'s postgres service (digest-pinned
image, `PGDATA` spelled correctly instead of the inert `PG_DATA`, its own
project name). If you are pointing a Go worker topology at an *existing*
local Postgres cluster rather than starting a fresh one, confirm which
compose project actually owns that container (`docker inspect <container>
--format '{{index .Config.Labels "com.docker.compose.project"}}'`) before
running any compose command against it from a second file.

**What the rename does and does not change.** `ops/compose.yml` is now project
`dev-health-ops`. It never owned the long-running local data: those volumes are
labelled `com.docker.compose.project=dev-health` and belong to the repo-root
`compose.yml`, whose project name is deliberately unchanged. No
`dev-health-ops_*` volume existed before this change, so nothing was stranded
or orphaned — the rename removes `ops/compose.yml`'s ability to hijack the root
project's containers, which is the whole point.

Two consequences worth knowing:

- Starting `ops/compose.yml` now creates **fresh, empty** `dev-health-ops_*`
  volumes rather than reattaching the root project's data. That is intended —
  it is an isolated stack now, not a second view of the shared one. If you
  actually want the shared cluster, use the root `compose.yml`.
- `ops/compose.yml` still sets fixed `container_name:` values, several of them
  bare (`postgres`, `clickhouse`, `valkey`, `worker`, `beat`). Container names
  are global to the Docker daemon, not scoped per project, so the two projects
  cannot run *simultaneously*: the second `up` fails with a name conflict.
  This is a strict improvement over the previous behaviour — the old failure
  mode was a *silent* recreate of the running container with a foreign
  definition, and a loud name conflict is a far better outcome than that — but
  it does mean "rename the project" is not the same as "the two stacks now
  coexist". Run one at a time, or drop the fixed names.

### River control DSNs must use session semantics

`COORDINATOR_DATABASE_URI` (read by `go-reconciler`, `go-scheduler`, and `dho workers`) and
`dev-health-worker-migrate`'s `MIGRATION_DATABASE_URI`, which is a distinct,
more-privileged DSN — never reused as a coordinator runtime identity) must
point at the dedicated PgBouncer session endpoint (`6434` locally) or direct
Postgres (`5432` locally), never the transaction-mode pool (`6432` locally). The coordinator holds
cross-statement row and table locks (`FOR UPDATE`, `LOCK TABLE ... IN SHARE
ROW EXCLUSIVE MODE`) that a transaction-mode pooler can hand to a different
server session mid-transaction, silently breaking the lock. Startup rejects
this explicitly: `internal/storage/postgres/runtime.go`'s
`ErrCoordinatorTransactionMode` fires when the domain endpoint is
PgBouncer-pooled and the coordinator DSN resolves to that same endpoint. The
domain DSN (`POSTGRES_URI`) continues through transaction-mode PgBouncer. The
queue-control DSN (`WORKER_DATABASE_URI`) uses the dedicated session endpoint
(`6433` locally) or direct PostgreSQL for the same session-semantics reason.

### ClickHouse: the Go worker needs the native port, not the HTTP port

Python's `CLICKHOUSE_URI` (via `clickhouse-connect`) speaks ClickHouse's
HTTP interface, port `8123` locally. The Go worker's `CLICKHOUSE_URI` (via
`internal/storage/clickhouse`, built on `ClickHouse/clickhouse-go/v2`)
speaks the **native wire protocol**, port `9000` locally, and eagerly
`Ping()`s at construction time. Pointing the Go worker's `CLICKHOUSE_URI` at
the HTTP port fails immediately with `ClickHouse readiness check failed`
(`internal/storage/clickhouse.ErrUnavailable`) — the two processes' env var
has the same name but must resolve to a different port.

The `sync` queue now requires ClickHouse (CHAOS-4175: native reference-discovery
readback verification reads `teams`/`sprints`). A process selecting `sync`
without `CLICKHOUSE_URI` configured refuses to build at startup rather than
silently skipping the verification step.

### Explicit queue selection fails closed when the selected handlers are incomplete

This is intentional. With `POSTGRES_URI` and `WORKER_DATABASE_URI` configured,
`dev-health-worker` still refuses readiness when its selected queue set cannot
be served by the handlers it actually constructed. A deployment that selects
`sync,sync_provider`, for example, must construct every admitted handler for
both queues; a worker that selects only `sync` must not claim `sync_provider`.
The same exact queue and handler checks apply to every group.

Use `-Q/--queues`, `-c/--concurrency`, `--worker-group`, and
`--shutdown-timeout` to declare the process topology. Do not use a named worker
preset or rely on a service name to select queues. The process reports the
canonical queue set, per-queue concurrency, worker identity, one River client,
and effective database limits in its startup and readiness evidence.

Since CHAOS-4020 the same is true of the *rest* of the configuration: run
`dho worker --help` for the full option list, the environment variable
each flag falls back to, and its default. Resolution is flag > environment >
default, an unknown flag is rejected at startup with exit status 2, and the
manifests in this directory pass their configuration in `command:` so
`docker compose config` shows what each container actually runs.

### Provider credentials the Go executor can decrypt

`internal/providerfoundation.CredentialResolver` reads
`integration_credentials.credentials_encrypted` and decrypts it with the
same v1 Fernet-over-PBKDF2 scheme as
`src/dev_health_ops/core/encryption.py` (`SETTINGS_ENCRYPTION_KEY`, 600,000
PBKDF2-HMAC-SHA256 iterations, default salt
`dev-health-ops-settings-encryption-v1`) — the two are wire-compatible, and
`decrypt_value`/`encrypt_value` in that Python module are the reference
implementation for constructing a test row by hand. The decrypted
**plaintext must be a JSON object** (`{"token": "..."}` for a GitHub PAT;
`ValidateCredentialShape` accepts exactly one of a PAT `token` or the three
GitHub App fields `app_id`/`private_key`/`installation_id`), not a bare
token string — decrypting a bare string fails
`decodeCredential`'s `json.Unmarshal` and surfaces identically to a wrong
key (`ErrCredentialInvalid`, "provider credential is invalid"). The claim
row's `credential_id` comes from `COALESCE(sync_runs.credential_id,
integrations.credential_id)`, so a credential row that exists but isn't
linked from `integrations.credential_id` (or the sync run) is invisible to
a claim even though `PostgresCredentialRepository.ResolveEncrypted` would
find it directly by `(org_id, provider)`.

### A coordinator (or domain) readiness failure with no stated reason usually means the database is behind on migrations

**Symptom:** `/readyz` reports `{"failed_checks":["coordinator_postgres"], ...}` (or
`domain_postgres`) and nothing else — no table name, no missing privilege,
just the check name. There is nothing wrong with the grants your migration
ran, the role's authentication, or its ownership; every one of those can
check out individually and the failure still won't clear.

**Why this happens, structurally, and why it isn't a bug:**
`coordinatorGrantStatements`/`runtimeGrantStatements`
(`internal/storage/river/migrate.go`) guard every `GRANT` with
`to_regclass('public.<table>') IS NOT NULL`, by design — a table the current
Alembic revision hasn't created yet must not fail the whole migration, it
must just skip that one grant. `CheckRolePosture`
(`internal/storage/postgres/domain_authorization.go`), the readiness side,
has no matching leniency: it asserts the FULL declared posture
(`domainPosture()`/`coordinatorPosture()`) unconditionally, because a table
that's missing from a production database *is* a real problem to report, not
one to shrug off. The asymmetry is intentional on both sides individually —
skip-if-missing on the write side, require-unconditionally on the read side —
but their combination means: **any database that is behind on Alembic head,
by even one migration that creates a table either posture requires, gets a
coordinator or domain readiness check that fails forever, with no stated
reason, until that specific migration is applied.** This is not a one-off;
it will recur for the next posture-required table added by a future
migration, on any database that hasn't caught up yet.

**How to identify it (read-only, safe against a real database):**

```sql
-- What revision is this database actually at?
SELECT version_num FROM alembic_version;
```

Compare that against the highest-numbered file in
`src/dev_health_ops/alembic/versions/`. If it's behind, check whether any
migration between the current revision and head creates a table either
`domainPosture()` or `coordinatorPosture()`
(`internal/storage/postgres/domain_authorization.go`) requires — grep those
functions' `RequiredTables`/`ColumnScoped` entries against the pending
migrations' `op.create_table(...)` calls. You can also confirm a specific
table directly:

```sql
SELECT to_regclass('public.<table_name>');  -- NULL means it does not exist
```

As of CHAOS-3142, `internal/reconcilerservice` logs this automatically: a
`coordinator_postgres` readiness failure now also emits a redacted ERROR log
line per unsatisfied requirement — `postgres.DiagnoseRolePosture`, wired at
`logCoordinatorPostureGaps` — naming the table (and privilege, or
"table does not exist") without any DSN, host, or credential. Check the
reconciler's own logs first; the query above is for when you need to trace
it back to a specific migration yourself.

**Before you reach for direct `alembic upgrade head` to fix this: read every
pending migration first, not
just the one that creates the table you need.** "Behind on migrations" and
"the next migration is inert DDL" are not the same claim, and treating
`migrate` as a safe, idempotent, always-correct-to-run step because it
*usually* only adds a column or table is exactly the mistake that cost real
debugging time while building this ticket — the pending migration on the
database this was diagnosed against was `0065_add_fixed_schedule_occurrences.py`
(safe, adds one table), immediately followed by
`0066_activate_river_worker_job_routes.py` — the CHAOS-3033 Celery-to-River
cutover migration, which flips checked-in job kinds from `transport='celery'`
to `transport='river'` and, per its own docstring, requires Go consumers to
already be running for every affected queue before it commits. Direct
`alembic upgrade head` on a database with no Go workers running would silently
stop background processing for every one of those job kinds. The application
`migrate postgres upgrade` verb applies the whole head, `0066` included, with
`DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1`. Do not use direct
`alembic upgrade head`: the graph intentionally has multiple heads. Use the
application migrator, and confirm first that the `dho` image you run was built
from a tree that carries your target revision (the `migrate` service builds from
this checkout unless `DEV_HEALTH_GO_DHO_IMAGE` pins an image).

### `go-river-provision` is bootstrap-only — never reach it without `go-river-migrate`

**CHAOS-4261 (prod incident, 2026-08-25):** `scripts/worker/provision_river_roles.sql`
used to `REVOKE ALL PRIVILEGES` on the domain and queue roles and then
re-`GRANT` a hand-maintained subset of tables — a second copy of the grant
manifest that silently drifted behind `domainPosture()`/`coordinatorPosture()`
(`internal/storage/postgres/domain_authorization.go`) as tables were added
over time. `go-river-migrate` (`internal/storage/river/migrate.go`'s
`runtimeGrantStatements`/`coordinatorGrantStatements`, applied by
`cmd/dev-health-worker-migrate`) always ran afterward and restored the full
posture, so a normal two-pass deploy masked the problem — but any compose
service that reached `go-river-provision` **without** `go-river-migrate`
(a deploy that stopped after pass 1, `pgbouncer-river-queue`/
`pgbouncer-river-coordinator` starting up, or an operator running
`docker compose run go-workerctl …`) silently wiped whatever grants a prior
`go-river-migrate` run had established down to that stale subset. In prod
this produced a `go-reconciler` crash loop ("worker outbox database
unavailable") and a `dho workers` `runtime_role_unauthorized`
failure on every invocation, including `--help`.

**The fix and the resulting contract:** `provision_river_roles.sql` is now
role-creation-and-connectivity bootstrap ONLY — it creates the three runtime
logins (idempotently, guarded by `WHERE NOT EXISTS`) and grants each one
database `CONNECT` and schema `USAGE`, nothing more. It never touches a
table or a sequence and never issues `REVOKE ALL`. **The single authority
for every per-table/sequence privilege on all three runtime roles —
domain, queue, and coordinator — is `go-river-migrate`.** It is safe to run
any number of times, in any order relative to `go-river-provision`, because
each run re-derives the full declared posture from scratch inside one
transaction rather than layering onto whatever state it finds. After
applying grants, `cmd/dev-health-worker-migrate` also runs an
executed-proof gate (`checkExecutedGrantPosture`): it re-derives the live
posture via `postgresstore.DiagnoseRolePosture` (NOT
`CheckDomainAuthorization`/`CheckCoordinatorAuthorization`/
`CheckQueueAuthorization` — those assert `current_user = expectedRole` and
this one-shot command, connected solely as the migration/admin identity,
holds no domain/queue/coordinator password to satisfy that) and exits
non-zero, naming every missing `(table, privilege)` pair, if a declared
requirement is not actually satisfied — closing the gap where a
`to_regclass` guard had silently skipped a required table (see the
readiness-failure section above) and the command still reported success.
**This is a narrower claim than full authorization:** it proves nothing
about excess privileges, River-schema grants, or role membership — that
half of the property is still proven only by each runtime binary's own
strict, `current_user`-bound check at startup
(`CheckDomainAuthorization`/`CheckQueueAuthorization`/
`CheckCoordinatorAuthorization`). A clean `go-river-migrate` run does not
substitute for a healthy `/readyz`.

**Operator rule:** never run `go-workerctl`, or anything else that reaches
`go-river-provision`, without also running `go-river-migrate` in the same
maintenance window. A deploy that stops after provisioning is not a partial
success — it is a fleet running on schema-and-USAGE only. If it happens
anyway, the recovery is to force a fresh migrate run and read the posture
back, never to hand-edit grants:

```sh
docker compose up -d --no-deps --force-recreate go-river-migrate
```

(`--no-deps` so provisioning does not run again first; `--force-recreate`
because `go-river-migrate` is a `build:` service, so a previously-completed
container can satisfy `depends_on: service_completed_successfully` without
re-executing.) Confirm with a direct read of
`information_schema.role_table_grants` for each runtime role against
`domainPosture()`/`coordinatorPosture()` — never by trusting `workerctl`'s
own posture gate to have already caught it, since that gate only runs at
process start.

**The production host's compose file is hand-maintained, not a git
checkout of this repository**, and can diverge from what is reviewed here —
CHAOS-4261 traced the incident partly to a prod-only `depends_on` edge from
`pgbouncer-river-queue`/`pgbouncer-river-coordinator` onto
`go-river-provision` that did not exist in this repo's production Compose
file (deleted, CHAOS-6950), and to `provision_river_roles.sql`
being read from a bind-mounted host directory that `docker compose pull &&
up -d` never refreshes. Diff the host's compose file and its bind-mounted
SQL against this repository before every deploy; do not assume `pull`
brought either one current.

### Live landmine: direct Alembic and authorized migration runs can still cut over

Independent of everything else in this document: if the compose project
running this stack mounts a working copy of this repository into its
`migrate` service (as the coexistence overlays and CHAOS-3142's own
repo-root wiring do, so a nested `migrate` target and other Go/Alembic
artifacts on a feature branch are visible without a rebuild), direct Alembic
still applies every explicitly targeted pending revision. The application
migrator prevents an unattended `0066` cutover by targeting only the
`application_schema` branch unless `DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1`;
that one-shot authorization must therefore be scoped to the reviewed cutover
run and removed afterward. There is no separate interactive confirmation once
the authorization is present.
This is a general operational hazard of mounting a live checkout into a
migration-running service, not specific to CHAOS-3142 or to this migration —
it deserves review as its own item, independent of the Go execution path
this document otherwise covers. Tracked as CHAOS-3143.

What CHAOS-3142 *did* close is the narrower case where bringing up the Go path
was itself the trigger: no long-running Go service declares
`depends_on: migrate`, so bringing them up cannot pull the migrator
into the plan (see "Bring-up order" above, and its regression test). The
general hazard remains — any `up` that restarts `migrate` for any other reason
still runs to head — which is why CHAOS-3143 stays open.

### `SETTINGS_ENCRYPTION_KEY` delivery: the `env_file` path must NOT be parameterized alongside the build context

`go-worker` receives its real, non-placeholder `SETTINGS_ENCRYPTION_KEY` (and
whatever else a developer's `.env` sets) through an `env_file:` entry, not
through an `environment:` reference — the service's `environment:` block
does not name that variable at all, on purpose (see "Provider credentials"
above: `environment:` wins over `env_file:` when both set the same key, so
adding `SETTINGS_ENCRYPTION_KEY: ${SETTINGS_ENCRYPTION_KEY:-}` there would
let an unset shell variable silently override a real key from `env_file`
with an empty string for anyone who doesn't happen to export it — a strictly
worse failure mode than the one below, and the fix that was *not* taken for
that reason).

When a compose project parameterizes `go-worker`'s build context to follow a
worktree (e.g. `context: ${DEV_HEALTH_OPS_ROOT:-./ops}`, so the branch with
the `migrate` Dockerfile target and current Go source actually gets built),
it is tempting to parameterize the adjacent `env_file:` path the same way.
**Don't.** The build context should follow the worktree; the developer's
real configuration should not — it lives at a fixed, well-known location
(`./ops/.env` in this repository) regardless of which worktree's source is
being built. A worktree checkout has no `.env` of its own. If the
`env_file:` path is parameterized alongside the build context, it resolves
to a nonexistent file under a worktree override, and `required: false`
(there specifically so a missing dev `.env` doesn't hard-fail the service)
skips it **in complete silence** — no warning, no log line, just a
container that starts with `SETTINGS_ENCRYPTION_KEY` absent from its
environment entirely and crash-loops with the generic
`"dependency_configuration_failed"` message this document already covers.
This cost real debugging time while building CHAOS-3142: the symptom looked
identical to (and was initially misdiagnosed as) the "both switches off"
crash-loop above, and the two have to be told apart by inspecting the
container's actual environment (`docker inspect --format
'{{range .Config.Env}}{{println .}}{{end}}'`), not by reading the compose
file.

### Daily-metrics compatibility bridge: a child OOM kill inside `api` shows up nowhere `docker`/SigNoz look (CHAOS-4264)

> **Note:** The Python `api` and `metrics-api` services and the bridge child process described in this section no longer exist. This section is a record of the 2026-08-25 incident.

The daily/remaining-metrics compatibility bridge (`internal/jobs/metrics/daily`,
`internal/jobs/metrics/remaining`) still runs its Python compute as a child
process of the `api` container (`worker_metrics._run_compatibility_process`
spawns `python -m dev_health_ops.api.internal.worker_metrics_runner`), sharing
that container's `deploy.resources.limits.memory` cgroup with the API process
itself. On 2026-08-25 that child alone reached 1.7 GB RSS inside a 2 GiB `api`
container and was killed by the kernel memcg OOM killer. `docker inspect`'s
`OOMKilled` field only reflects PID 1 (the API process), so it read `false`;
SigNoz's `docker_stats` metrics showed memory usage climbing but recorded no
kill event at all. The only host-level evidence was the kernel ring buffer:

```
sudo dmesg -T | rg -i 'killed process|oom'
```

(a short ring buffer — capture same day) or, for a still-running container,
`/sys/fs/cgroup/memory.events`'s `oom_kill` counter and `memory.peak`.
Recreating the container resets both.

Three independent mitigations exist as of CHAOS-4264, none of which raise
the `api` container's own memory limit:

- The PARENT (`worker_metrics._run_compatibility_process_locked`'s
  `_poll_peak_rss_bytes` watchdog) polls the runner subprocess's real
  `/proc/<pid>/status` VmRSS every 0.25s and kills it the moment RSS crosses
  `DEV_HEALTH_METRICS_RUNNER_MEMORY_LIMIT_BYTES` (default 640 MiB — see the
  `api`/`worker` service `environment:` block in `compose.yml`). **CHAOS-4361**: this
  replaced the runner's own `RLIMIT_AS`/`RLIMIT_DATA` self-limit as the
  primary enforcement — `RLIMIT_AS` counts virtual ADDRESS SPACE (thread
  stacks, malloc arenas, every mmap mapping the ClickHouse C driver makes),
  not resident memory, and a 2026-08-27 prod incident showed it firing a
  classified `MemoryError` while real RSS stayed hundreds of MB under the
  same configured bound. The runner still sets a generous `RLIMIT_AS`
  backstop (`_RLIMIT_AS_BACKSTOP_MULTIPLIER`, 4x the configured bound,
  clamped below this container's real cgroup v2 ceiling when observable and
  there is room — `_cgroup_memory_max_bytes`/`_rlimit_as_backstop_bytes` —
  since the raw 4x multiplier on the 640 MiB default is 2.5 GiB, bigger
  than the 1G shared `api` container itself, which would let the kernel's
  own memcg OOM killer fire first and defeat the whole point of a
  classified backstop; codex review, PR #1940 round 1). The clamp itself
  is bounded below at `_RLIMIT_AS_BACKSTOP_MIN_MULTIPLIER` (1.5x the RSS
  limit): under the documented 1G container the naive clamp computes
  exactly 640 MiB — equal to the RSS limit itself, which would reintroduce
  the precise false positive this ticket exists to close. When a
  container's ceiling cannot fit both the api headroom AND that minimum
  safety margin, the runner falls back to the plain (unclamped) multiplier
  and logs to stderr rather than shrink into unsafe territory (codex
  review, PR #1940 round 2). Either way this purely converts a
  pathological allocation spike the parent's poll interval might miss into
  a `MemoryError` it can catch and report, rather than an un-classified
  kernel OOM kill; `RLIMIT_DATA` was dropped entirely (it only
  bounds the brk/sbrk heap, and glibc routes allocations at or above its
  mmap threshold — exactly clickhouse_connect's large String/bytes column
  buffers — through mmap instead, so it was never a real backstop for this
  failure mode). Either enforcement path raises a `MemoryError`/kill the
  runner reports as a classified `resource_exhausted` exit, instead of
  relying on the kernel to notice the container-wide ceiling first.
- A per-runner limit alone is not an aggregate memory bound: N concurrent
  bridge requests each spawning a runner can still exhaust the shared
  container even if every individual runner stays under its own rlimit
  (codex review R1 flagged this). `worker_metrics._RUNNER_CONCURRENCY_SEMAPHORE`,
  sized by `DEV_HEALTH_METRICS_RUNNER_MAX_CONCURRENCY` (default 1), makes
  "container limit minus API headroom" the actual per-runner budget with no
  multiplication. Raising either env var without the other reintroduces the
  aggregate-exhaustion risk.
- The compatibility bridge no longer collapses a signaled/resource-exhausted
  runner with zero recorded progress into the `ambiguous` state that used to
  require an operator repair (`dho workers metrics execution-repair`) before any retry
  could re-claim it; it authorizes the retry itself (see
  `worker_metrics._mark_retry_authorized`), so a single OOM kill no longer
  permanently fails the partition. "Zero progress" is signalled at the write
  BOUNDARY inside `job_daily.run_daily_metrics_job` (immediately before its
  first ClickHouse write for a repo/day), not on that repo's successful
  completion — a repo-level "finished" signal was too coarse and could
  misclassify a kill-after-writes-started-but-before-return as safe (also
  codex R1).

`DEV_HEALTH_METRICS_RUNNER_MEMORY_LIMIT_BYTES` bounds the *runner*, not the
container: alert on the container-level `memory.events` `oom_kill` counter
(cgroup v2) regardless, since a runaway allocation anywhere else in the `api`
process is invisible to the runner's own rlimit and still only ever surfaces
in `dmesg`/`memory.events`, never in `docker inspect` or the metrics this
stack already exports.

**CHAOS-4351 update**: as of this ticket, the bridge no longer has to share
`api`'s cgroup at all in a topology that runs `metrics-api` -- see the next
section. The three mitigations above still apply either way (they bound the
runner itself, not which container it runs inside), but with `metrics-api`
enabled an OOM kill in the bridge's child process no longer risks `api`'s
own request handling as collateral damage.

### `metrics-api` (CHAOS-4351, historical) -- its routing rationale is retired (CHAOS-6279)

`metrics-api` was a second copy of `api`, originally created to be the
target of `go-worker-heavy`'s `--operational-bridge-url` flag. It no longer
exists in `compose.yml` or in the chart (the production Compose file that
defined it was deleted, CHAOS-6950). CHAOS-6279
deletes that flag entirely -- it no longer exists on any Go binary
(CHAOS-5320 already deleted the Python HTTP bridge it pointed at, and
CHAOS-6240 deleted the worker_metrics.py routes/subprocess mechanism the
whole incident history above (CHAOS-4264/CHAOS-4317/CHAOS-4350) was
bounding). No worker group's command line points at `metrics-api` any
more, on any renderer. The "hand-maintained stacks that wire the bridge via env" guidance
and the deploy-5 manual-step note that used to live here are moot along
with the mechanism they described.

### `--shutdown-timeout` must exceed the longest job timeout on the selected queues, not just satisfy the flag's own minimum

**Symptom:** `dev-health-worker` fails startup with
`error_category=dependency_configuration_failed reason=queue_coverage_validation_failed`
even though every selected queue's kinds are registered, route to `river`,
and were successfully constructed. Nothing in that reason string mentions
shutdown or drain budget — `queuesReady()`
(`internal/workerservice/dependency_readiness.go`) wraps every `ValidateStartup`
failure in the same generic reason code, so this reads identically to an
actual handler-coverage mismatch.

**Why:** the drain-budget check (`internal/workerservice/dependencies.go`,
around the `shutdown_timeout_below_drain_budget` reason,
`workerFinalizationBuffer = 60 * time.Second`) requires
`shutdown_timeout - 60s >= (the longest Timeout among the selected queues'
registered kinds)`. `contracts/jobs/v1/registry.json` sets
`timeout_seconds: 7200` for `metrics.daily_partition` and all six
`metrics.remaining.*` kinds — so any worker selecting the `metrics` queue
needs **`--shutdown-timeout=7260s`** at minimum. This is exactly why
`go-worker-heavy` (in `compose.yml` and the chart) uses that
literal value; it previously read as an arbitrary round number. A short
value that looks reasonable for a quick manual test or CI run (10s, 60s,
even 420s) fails this check silently under the same opaque reason string —
confirmed by hand while building CHAOS-4266.

### A stop signal is a SOFT stop: old pods drain for up to the drain budget (CHAOS-8783)

`river.Config.SoftStopTimeout` = the drain budget (`--shutdown-timeout` minus the 60 s
`workerFinalizationBuffer`) minus a 30 s `workerReleaseBuffer`
(`internal/workerservice/dependencies.go`): 7170 s for `heavy`, 870 s for `ops`, `sync` and `sync-provider`.
On SIGTERM the River client starts no NEW fetch (at most the fetch already in flight can still deliver
jobs, and they run inside the soft stop), running jobs finish, and only the jobs still running after the soft
stop are cancelled; Stop keeps waiting for the drain budget, so the 30 s release buffer is the time those jobs
have to write their release (a requeue, a failed state), and the 60 s finalization buffer stays for the other
components and the process exit. Before this, River tied job contexts to the signal context and cancelled
every running job at once (no `SoftStopTimeout` = `StopAndCancel`), so the configured `--shutdown-timeout` was
never used. River reads a zero `SoftStopTimeout` as "off", so a worker is refused at startup without one,
and a shutdown timeout that leaves no positive soft stop is a startup error. A job that needs its whole
timeout and was claimed at the stop signal is cancelled 30 s early. An UNSET `--shutdown-timeout` is derived
from the selected queues (longest job + 60 s + 30 s) and the lifecycle runtime runs on that SAME derived value
(`shell.RuntimeShutdownTimeout`: one source for the budget), not on the 30 s package default. River itself logs a WARN `Soft stop
timeout; cancelling remaining job contexts` when that cancel fires: operators will see it.

Operator facts:

- On every roll and every scale-down an old pod can stay `Terminating` for up to 7170 s (`heavy`) or 870 s
  (`ops`, `sync`, `sync-provider`) of soft stop, plus up to 30 s of release, beside the new pods. Capacity for
  both is needed.
- Old code runs against the NEW schema for that time. A migration that drops or renames something old code
  uses must ship one release after the code stopped using it.
- A roll proof must not count a `Terminating` pod as "not on the pin".
- `terminationGracePeriodSeconds` equals `--shutdown-timeout` (go-workers.yaml), so the 60 s buffer is all the
  slack there is (the release buffer sits inside the drain budget).
- Old and new code write the same keys for the drain time. Kinds that read back a ReplacingMergeTree version
  to decide ownership (provider-sync effects, `workItemVersionVerdict`: a NEWER row means another owner and
  is a terminal unit failure) are not safe with two writers of one key; last-writer-wins tables
  (`investment.materialize`, daily metrics) tolerate it, but an old writer can overwrite a newer row.

### Provisioning order for a BRAND NEW database: `provision_river_roles.sql` before `dho migrate river`, always

The "coordinator/domain readiness failure" section above is written around
a database that is *behind* on migrations. A database that has never been
provisioned at all (a fresh CI Postgres, a new local volume before
`go-river-provision` has ever run) hits the identical
`{"failed_checks":["domain_postgres","queue_postgres"]}` symptom for a
different reason: the three runtime roles
(`devhealth_domain`/`devhealth_queue`/`devhealth_coordinator`) don't exist
yet, or exist without the grants `CheckRolePosture`
(`internal/storage/postgres/domain_authorization.go`) requires.
`dho migrate roles` (Compose's `go-river-provision` runs it on the Go operator
image since CHAOS-6904 and the chart's provision-roles hook Job on the pinned
operator image since CHAOS-6951; only `ci/lib/go_worker_fixture.sh` still runs
`scripts/worker/provision_river_roles.sql` through `psql` with the
`domain_role`/`queue_role`/`coordinator_role`/`*_password` variables, until it moves) **must run before** `dho migrate river`, every
time, on every fresh database — confirmed while building CHAOS-4266's CI
gate (`ci/run_metrics_executed_proof.sh`).

Two traps to avoid if you hit the readiness failure after the roles already
exist: (1) `CheckRolePosture`'s posture check is an *exact* match, not a
minimum — it rejects excess privileges (e.g. a table-wide grant on
`worker_job_completion_fences`, which must be column-scoped) exactly as it
rejects missing ones, so a blanket `GRANT ALL ON ALL TABLES` is strictly
worse than doing nothing, not a workaround. (2) `dho migrate river`
only re-applies grants when it actually runs a pending migration — if the
schema is already at the pinned version it reports `(0 applied)` and
silently skips grant re-application, so revoking privileges by hand and
re-running the migrate binary does not restore them; re-run
`provision_river_roles.sql` instead, or start from a fresh database.

### `dho migrate roles` replaces `provision_river_roles.sql` (CHAOS-6901)

`dho migrate roles` is the Go leg that creates and bootstraps the same logins
the script did, so the roles are provisioned by the migrate binary with the same
DSN and secret rules as every other migrate step (`MIGRATION_DATABASE_URI` or
`_FILE`, falling back to `POSTGRES_URI`; direct, never a transaction pooler). It
reads the script's variables as environment: `RIVER_DOMAIN_DATABASE_ROLE`,
`RIVER_QUEUE_DATABASE_ROLE`, `RIVER_COORDINATOR_DATABASE_ROLE` (default
`devhealth_coordinator`) with `RIVER_*_DATABASE_PASSWORD` (each also
`<NAME>_FILE`), plus the opt-in roles, each provisioned only when its role is
named: `API_DATABASE_ROLE`/`API_DATABASE_PASSWORD`,
`QUERY_API_DATABASE_ROLE`/`QUERY_API_DATABASE_PASSWORD`,
`RIVER_KEDA_READONLY_DATABASE_ROLE`/`RIVER_KEDA_READONLY_PASSWORD` (its
password is re-applied every run) and `RIVER_DATABASE_SCHEMA` (default `river`;
the KEDA login needs that schema to exist, so on a fresh database provision the
KEDA login after `dho migrate river`).

In the chart the provision-roles Job passes the api login when `migrations.hook.provisionRoles.apiRole.name` is set
(CHAOS-12081): `API_DATABASE_ROLE` is that name and `API_DATABASE_PASSWORD` is a `secretKeyRef` to the operator-created
Secret `apiRole.secretName` / `secretKey`. Empty `name` (the default) adds nothing to the Job. The name must equal go-api's
`API_DATABASE_ROLE` and the password must be the one inside `API_DATABASE_URI`.

It does what the script did and nothing else: create a login only when missing
(an existing eligible role keeps its attributes and password; an existing one that is
not an unprivileged login, e.g. NOLOGIN or with CREATEDB, is REFUSED before any
statement runs, naming the role label, where the script left it alone), CONNECT on the database,
TEMPORARY revoked (from PUBLIC too), USAGE and no CREATE on schema `public`.
It grants exactly one table privilege, the KEDA login's SELECT on
`public.sync_run_units` (CHAOS-6946; the table is Alembic's, so it must exist, and a
missing table fails the run and `--check` names it), and no other: the runtime
roles' table privileges are `dho migrate river`'s, derived from
the posture manifests. It never runs `DROP OWNED BY`, and applies everything in ONE
transaction, so a failure leaves nothing half-applied (the script ran each
statement on its own). It refuses two roles with the same name (including the KEDA
role named like another), a role without a password, a name over 63 bytes, a runtime
role or River schema name that `dho migrate river` would refuse (it must match
`[a-z_][a-z0-9_]*`; the script would have created such a login and river then failed
with a misleading "must be distinct"; the KEDA login stays free-form), and a
migration login that is itself one of the roles. Role names are used exactly as
configured (never trimmed); a blank value means "not set". After applying it verifies the
bootstrap postconditions on the live catalog and exits 1, naming role labels and
never a password, if one is unmet (each role is an unprivileged login with CONNECT,
no TEMPORARY, USAGE and no CREATE on `public`; each runtime role is a member of no
role and owns nothing, which is what its readiness check requires; the KEDA login
holds exactly CONNECT, USAGE on the River schema, USAGE on schema `public`, SELECT on
`river_job` and SELECT on `public.sync_run_units` (nothing else, not even a column
privilege -- the `public` USAGE is an EXPLICIT grant, like every other role's, never
relying on PUBLIC's own ambient default, which a hardened database can revoke), and every
role is judged on what it holds through PUBLIC too (beyond the ambient CONNECT and
USAGE on `public`, a privilege through PUBLIC is a problem, relation privileges
included), counting what a role inherits through a membership, and an extra grant it already
had is reported, never silently revoked, like the script). Every role, KEDA
included, goes through the same `roleacl` closure (identity attributes,
member-of-no-role, owns-nothing, the effective-grant enumeration with its
ACL-dependency self-check); a test enumerates the roles and asserts each is checked.
The supplied password is also tried against the login on the same direct endpoint:
an existing login keeps its old password (this command never rotates one), so a
wrong one (SQLSTATE 28P01) fails the command naming the role LABEL, while any other
failure (pg_hba, network) is only a warning. Errors and logs name role labels
(`domain`, `queue`, ...), never role names or passwords: Compose's defaults set each
role's password EQUAL to its role name (CHAOS-6904 changes that default); `dho migrate roles --check` verifies only. A
CREATE on `public` that a role holds only through PUBLIC (the PostgreSQL default
before v15) is logged as a warning: revoking it is a human decision.

Parity with the script is executed, not argued (with ONE deliberate difference, the
KEDA login's `public.sync_run_units` SELECT, which the frozen script never granted;
the harness applies it to the script side and a separate test pins the baseline): the integration tests run the real
`provision_river_roles.sql` through psql on one PostgreSQL and the Go leg on a
second identical one, and compare every role attribute, whether the password was
set and works, every effective grant (the `roleacl` enumeration the readiness
checks use) and the ACLs of the database, `public`, the River schema and
`river_job`. The script stays in the tree until every caller has moved to the
Go leg (Compose's `go-river-provision` and the chart's provision-roles Job have,
CHAOS-6904 and CHAOS-6951; `ci/lib/go_worker_fixture.sh` has not).

The chart hook (CHAOS-6951) is executed the same way: a test renders the Job with
helm, resolves the environment its pod would see (plain values, `secretKeyRef`s and
the `envFrom` Secret, all from the render) and runs the real `dho migrate roles`
with the rendered args, on a database with the migrated application schema; and the
old hook's shell run against the old chart's render leaves a role posture
(attributes, effective grants, memberships, logins, ACLs) equal to the new hook's,
after one run and after a second. The hook's differences from the psql hook: it
reads the elevated DSN from `MIGRATION_DATABASE_URI` (else `POSTGRES_URI`, with
the chart resolving the `DATABASE_URI` alias itself) or `DEV_HEALTH_MIGRATION_PG_*`
components, no longer the `POSTGRES_HOST`/`PGPASSWORD` parts; it bootstraps the
database its DSN connects to (the script used the chart's `APP_DATABASE` for the
CONNECT grant and the connected database for the rest; they are one database
wherever the weight-0 Job ran, which reads the same DSN); its image is
`migrations.hook.provisionRoles.image`, else `riverMigrate.image`, else
`routeActivate.image`, pinned and in lockstep with `image.tag`; and it refuses a
role without a password.

### query-api role: `QUERY_API_DATABASE_ROLE` (opt-in, full least-privilege posture)

query-api is the read plane, and until this is rolled out it connects with
`GO_API_REGISTRY_POSTGRES_URI`, the DSN of the role that OWNS the registry tables
(a superuser on bigboy), so the read plane holds every write privilege
(CHAOS-6804). `internal/storage/postgres/query_api_authorization.go` declares the
exact relations `dho query-api` reaches (`QueryAPIPosture`: the read plane, plus
the saved-report mutation writes of CHAOS-6098), and the same list drives both
sides:

- `dho migrate river` provisions the role from ONE enumeration
  (`internal/storage/roleacl`): it removes every grant the role holds in its OWN
  name, in every ACL-bearing catalog class and every schema (relations, columns,
  schemas, functions, types, languages, large objects, default privileges, the
  database, tablespaces, foreign data wrappers and servers, parameters) plus its
  role-level settings, then grants exactly the manifest, the baseline (CONNECT on
  this database, USAGE on `public`) included. It REFUSES
  (`ErrMigrationConfiguration`, before any statement runs) a role that is not an
  unprivileged login, is a member of another role, is the migration identity, or
  OWNS anything: pointing it at the registry owner must never strip that owner.
  PUBLIC's grants are not the role's to lose and are left alone (other roles rely
  on them); the check names them. A role that does not exist yet is skipped with a
  warning.
- query-api's `/readyz` is not ready (`postgres_posture`) until ALL of:
  1. **Identity:** the pool AUTHENTICATED as the role (`pg_stat_activity.usename` of
     this backend, which neither `SET ROLE` nor `SET SESSION AUTHORIZATION`
     changes, plus `session_user` and `current_user`), and the role is an
     unprivileged login (no SUPERUSER, BYPASSRLS, CREATEROLE, CREATEDB,
     REPLICATION) that is a member of no role.
  2. **Ownership:** the role owns nothing, of ANY object class, in any database
     (`pg_shdepend` deptype `o`, which records every owned object: collations,
     operators, text-search objects, types, domains, extensions, ...).
  3. **Grants:** the set of EFFECTIVE grants the role holds, enumerated from every
     ACL-bearing catalog with PUBLIC counted as granted to the role, EQUALS the
     manifest plus the baseline: nothing extra, nothing missing, no grant option,
     no role-level `ALTER ROLE ... SET`. A privilege kind nobody thought to check
     cannot slip past a set-equality over a complete enumeration. Stated scope
     (the exclusion predicate is the enumeration's own SQL): every schema except
     `pg_catalog`, `information_schema`, `pg_toast*` and `pg_temp_*`, and every
     object except those an EXTENSION owns in THIS database (`pg_depend` deptype `e`;
     it is per-database, so an ACL entry for the role on ANY object in another
     database is refused, extension-owned or not: it is outside the manifest either
     way); PUBLIC counts
     as granted to the role, including PUBLIC EXECUTE on a SECURITY DEFINER
     function; the ambient PUBLIC defaults on types, languages and
     non-SECURITY-DEFINER functions (what every catalog has) are not counted.
     Databases: this one in full, and every OTHER database for grants made to the
     role itself (`pg_database` is shared); PUBLIC's default CONNECT/TEMPORARY on
     other databases is ambient (`pg_hba.conf` is the control there). An entry
     granted to the ROLE itself is never ambient, so it counts even in a system
     schema. **Closure (self-check):** `pg_shdepend` records an ACL row (deptype `a`)
     for every ACL entry granted to the role, in every class and database; each
     must be explained by an enumerated grant (or be extension-owned), otherwise
     it is reported as an `unexplained ACL dependency` and refused, and the migrate
     leg stops instead of provisioning a role it cannot fully see. An enumeration
     that misses a class therefore cannot pass silently.
  4. **Resolution:** every manifest table resolves, unqualified, to its `public`
     relation (the application's queries are unqualified, so a `search_path` that
     hides the manifest would leave a Ready pod failing every request).
  The whole-catalog query takes 1.4-1.9 s on the production catalog, longer than
  the 2 s probe timeout, so the probe never runs it: the proof starts in the
  background when the process starts, and `/readyz` reads the last answer without
  waiting (`CheckNoWait`). Until the first run answers the role is unproven and the
  pod is NotReady (fail closed); a refusal is served with its age and re-run every
  2 s until fixed; a pass counts for up to 5 minutes without a newer answer, then
  the pod is NotReady again. A grant the migrate leg cannot remove (PUBLIC's, or
  one whose revoke the migration identity may not run) keeps the new pod NotReady
  (the old ReplicaSet keeps serving) until an operator revokes it; the refusal names
  the first one.

**Auth session read.** While auth-service owns sessions (`authService.phase` 2 or
more, `AUTH_PROXY_SESSIONS`), the manifest also holds USAGE on the auth schema
(`AUTH_DATABASE_SCHEMA`, default `auth`) and column SELECT on
`sessions(id, principal_id, revoked_at, legacy_token_version, created_at, web_session_id)` and
`users(principal_id, password_updated_at)` (what the session rule's revoke reads): the same list
auth-migrate grants a session reader (`authschema.SessionReaderReads`), declared once in
`postgres.QueryAPISessionReadFor`. `dho migrate river` emits it after the role's
REVOKE, so the role ends with exactly the manifest plus that read; auth-migrate's
identical grant converges on the same state. The river-migrate hook runs after
auth-migrate (weights 10 and 0). If the sessions table is absent at that moment
the read is skipped with a `auth_sessions_absent` warning, the migration still
succeeds, and query-api stays not ready until a later run grants it. The chart
requires `authService.migrate.sessionReaders.queryApi` to equal the
`QUERY_API_DATABASE_ROLE` set in `queryApi.extraEnv`, and refuses that reader
below phase 2: the reader and the phase are set (and
removed) in one values change, so auth-migrate and river-migrate never undo each
other's grant.
Readiness accepts exactly that read. The old read (the four sessions columns
alone) is refused: this query-api's session read needs the widened one, so a pod on
the old grant stays not ready, naming the first missing column. Both granters emit
the widened read, so the grant hooks run before query-api and go-api roll; the
query-api they replace accepted the widened read already (`QueryAPISessionRead.Widened`).
Never run an older auth-migrate or river migrate once these apps are live: it narrows
the read back, and go-api, which checks no auth grant at readiness, then fails every
session read.

Leaving `QUERY_API_DATABASE_ROLE` unset changes nothing. The completeness proof
for the manifest is `TestQueryAPIRoleServesEveryPostgresPathItReaches`
(`internal/queryapi/server`): it drives every Postgres path query-api reaches
as the migrate-provisioned role on the real migrated schema.

**Rollout order** (each step is independently safe; rollback is reverting the
Secret value and unsetting the env, the role and grants stay and are harmless):

1. Ship the code (this leg is a no-op while the env is unset).
2. prod-ops / chris create the login once, with `dho migrate roles`
   (`QUERY_API_DATABASE_ROLE`/`QUERY_API_DATABASE_PASSWORD` next to the three
   runtime roles' variables) or, until the chart moves, the provisioning script's
   `query_api_role` block (distinct from every other runtime role; the password
   is a Secret value chris/prod-ops own):
   `psql "$MIGRATION_DATABASE_URI" --set=ON_ERROR_STOP=1 --set=domain_role=... --set=queue_role=... --set=coordinator_role=... --set=domain_password=... --set=queue_password=... --set=coordinator_password=... --set=query_api_role=devhealth_query_api --set=query_api_password=... --file=scripts/worker/provision_river_roles.sql`
3. Run `dho migrate river` with `QUERY_API_DATABASE_ROLE=devhealth_query_api`
   (the migrate Job). No traffic changes yet.
4. ONE roll of the query-api Deployment: set `QUERY_API_DATABASE_ROLE`
   (`queryApi.extraEnv`) AND point the `GO_API_REGISTRY_POSTGRES_URI` Secret value
   at that role's DIRECT DSN (`...@<postgres-host>:5432/...`, not the transaction
   pooler: the pooler authenticates one role, and pgx's statement cache does not
   suit transaction pooling). The posture check gates readiness, so a wrong DSN or
   a missing grant leaves the new pod NotReady while the old ReplicaSet keeps
   serving.
5. A follow-up PR makes the role required (default `devhealth_query_api`, distinct
   from the other runtime roles, as `API_DATABASE_ROLE` is), only after step 4 is
   proven.

### `post_sync` needs the `sync` queue too — `--queues=metrics` alone leaves the fanout job stuck `available` forever

A worker selecting only `--queues=metrics` starts cleanly, passes readiness,
and then does nothing further: the `sync_dispatch_outbox` relay correctly
enqueues a `post_sync` River job (once its transport is `river` — a fresh
install defaults it to `celery`, a silent no-op relay with no consumer; see
CHAOS-4272), but that job's queue is `sync`
(`internal/syncdispatchcontract.RiverQueue = "sync"`), not `metrics`, and it
sits `available`, unclaimed, indefinitely. `post_sync` is constructed by
`buildSyncCoordinatorWorker` (`internal/workerservice/sync_dispatch.go`), a
different builder from `buildDailyWorker`
(`internal/workerservice/daily.go`), gated on `--queues` containing `"sync"`
specifically. Any worker that needs the post-sync fanout to actually run
(as opposed to just computing already-dispatched metrics partitions) needs
**both** `metrics` and `sync` selected — confirmed while building
CHAOS-4266's CI gate, which uses `--queues=metrics,sync`.

## CHAOS-3142 end-to-end proof

The durable record of what CHAOS-3142 proved — against a real shared local
stack and an isolated throwaway one — and exactly where the chain stopped, has
moved to
[`chaos-3142-local-bringup-report.md`](./chaos-3142-local-bringup-report.md).
It is a verification record rather than a procedure, and it was crowding the
operational content in this file.

For cutover day, see [`CUTOVER-RUNBOOK.md`](./CUTOVER-RUNBOOK.md).
