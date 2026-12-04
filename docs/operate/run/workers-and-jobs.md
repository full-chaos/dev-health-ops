---
page_id: op-workers
summary: Start, verify, roll out, and recover deployment-selected Go workers.
content_type: task-guide
owner: platform-operations
source_of_truth:
  - deploy/go-workers/deployment.json (deployment manifest)
  - contracts/jobs/v1/
  - current worker and synchronization settings
applicability: current
lifecycle: active
---

# Run workers and jobs

**Celery is retired: no Python Celery service runs in production.** Go owns
every periodic maintenance cadence. The `dev-hops workers start-worker` and
`start-scheduler` subcommands do not exist. The Go worker deployment contract selects queues; it does not
change the canonical job-kind-to-queue mapping. The Go processes are started
with `dho worker` and `dho scheduler`.

**No checked-in compose file or chart defines a Celery `worker`/`beat`
fleet.** See
[Workers, schedules, and queues § Historical Celery topology (dormant)](../configure/workers-and-schedules.md#historical-celery-topology-dormant)
and [§ Known divergences](../configure/workers-and-schedules.md#known-divergences-local-vs-prod-worker-topology)
for the archival record and the local/prod parity gaps.
{: .fc-page-lede }

The Go worker, scheduler, reconciler, and stream-runner binaries are separate
process roles. A healthy process does not, by itself, authorize a route change
or production job ownership.

## Start the active runtime

`dev-hops workers start-worker`/`start-scheduler` do not exist
-- there is no Python Celery worker/beat process to start anywhere: the Celery
app is gone and the non-prod acceptance compose file starts no Celery service.

### Start a Go worker group

`dev-health-worker` requires an explicit, static set of registered queues. The
deployment passes its whole configuration as command arguments. Queue and
concurrency arguments may be comma-separated or repeated. The process sorts and
validates the set before readiness and constructs one River client for all
selected queues.

```bash
dev-health-worker \
  -Q sync,sync_provider \
  -c sync=4,sync_provider=2 \
  --worker-group sync \
  --shutdown-timeout 960s
```

The flag surface: `-Q/--queues` names the queues to consume and
`-c/--concurrency` sets the worker budget. `-q` and `--loglevel` are accepted as aliases.

**The two fleets do not serve the same queues.** `-Q` names queues from the Go
River topology (`coverage`, `heartbeat`, `investment`, `metrics`, `reports`,
`retention`, `sync`, `sync_provider`, `webhooks`, `workgraph`). Four of those
names — `metrics`, `reports`, `sync`, `webhooks` — also appear in historical
Celery-era records and mean the same thing there. Selecting a
queue this fleet does not serve fails before readiness, because startup
validation requires the selected queue set to equal the constructed handler
set.

**`--help` is the discovery surface.** Run `dho worker --help` for the
complete option list: every flag, the environment variable it falls back to,
and its default, grouped by purpose. `dho reconciler --help`, `dho scheduler
--help` and `dho stream-runner --help` print the options *they* accept, so a
service never advertises a setting it ignores.

Resolution order is **flag > environment > default**. Every option except the
credentials below may be given either way; the flag wins when both are present,
and the process logs one warning at startup naming any setting that arrived
through the environment. `--queues` has no environment fallback: every deploy artifact passes it.

An **unknown flag is rejected before the process starts** (exit status 2). This
is the property an environment variable cannot offer: a misspelled variable
name is indistinguishable from an unset one and stays silently inert, which is
how a typo'd `OTEL_SERVICE_NAMEi` survived unnoticed in production.

`-c` is the canonical short form of `--concurrency`, matching Celery;
`--queue-concurrency` remains accepted as a deprecated alias so supervisors
outside this repository keep working.

#### There are no provider route switches

The forty `WORKER_<PROVIDER>_<DATASET>_ENABLED`
variables no longer exist in either runtime, and setting one has no effect
anywhere. Capability is always on in the binary: every provider/dataset pair
the capability matrix marks `route_ready` is executable.

Two planes decide whether a route runs, and both are visible without reading
source or shelling into a container:

- **Intent** — the user's own sync config (`IntegrationDataset.is_enabled`).
  This is the only authority on what *should* run.
- **Serving** — the `-Q`/`--queues` topology each worker is started with, in
  the tracked service definitions (`deploy/go-workers/deployment.json` and the
  compose/k8s/Helm files generated from it). This is the only authority on
  where it *can* run.

So a route that is not running has exactly two explanations: the user turned it
off, or no deployed worker consumes its queue. Never "a switch somewhere is
off and nobody can see it".

Producer and executor cannot disagree about capability any more: both read
`route_ready` and `plannable` out of the same generated contract at
`contracts/provider-matrix/v1/matrix.json`.

#### What stays in the environment

Credentials only, and deliberately. A DSN or token passed as a process argument
is readable through `ps`, `docker inspect`, and `docker compose config`, so
these nine have no flag and `--help` documents them as environment-only:

`POSTGRES_URI`, `WORKER_DATABASE_URI`, `COORDINATOR_DATABASE_URI`,
`CLICKHOUSE_URI`, `VALKEY_URI`, `SETTINGS_ENCRYPTION_KEY`,
`SETTINGS_ENCRYPTION_SALT`, `PAGER_DUTY_CLIENT_ID`, `PAGER_DUTY_SECRET`.

`VALKEY_URI` is required at boot by the `sync` and `sync_provider` queues and
by the stream runners: they do not start without a reachable Valkey. The
`metrics` queue uses it only for the coverage-cache bump after a daily
finalize. That worker opens Valkey on the first finalize, and when Valkey is
unreachable it keeps running and logs
`daily finalize: coverage cache epoch bump failed after commit` with
`dependency=valkey` (counter `daily_finalize_coverage_cache_bump_failed_total`);
the home view can then stay stale until the next sync. Give every worker group
that serves `metrics` network reach to Valkey.

Everything else a Go worker reads is a flag, and the shipped Compose and Helm
surfaces pass it in `command:`/`args:` — so `docker compose config` and
`kubectl describe pod` show the deployed configuration in one place instead of
a merged environment map.

The deployment owns the worker group name, replicas, resources, autoscaling,
shutdown budget, and per-queue concurrency. The binary owns neither a named
topology nor a queue remapping. An empty, unknown, duplicate, or malformed
queue selection fails before readiness. Queue selection cannot change while a
process is running.

Use the deployment's process manager, container orchestrator, or service
supervisor for long-running processes. The commands above show the application
entry points; they do not replace restart, resource, or secret-management
policy.

## Match producers to consumers

The stable queue families include:

| Queue | Typical work |
| --- | --- |
| `investment` | Investment materialization and finalization |
| `metrics` | Daily and remaining metrics work |
| `reports` | Saved and scheduled report execution |
| `workgraph` | Work graph construction |
| `sync` | Synchronization coordination |
| `sync_provider` | Provider synchronization units |
| `coverage` | Synchronization coverage refresh |
| `heartbeat` | Worker heartbeat work |
| `retention` | Retention cleanup |
| `webhooks` | Provider webhook processing |

The registry is the complete set of selectable Go queues. A new queue requires
the registry and its producer mapping to change first. Every emitted queue must
then have an intended consumer; otherwise a valid job can wait indefinitely.

Review [Workers, schedules, and queues](../configure/workers-and-schedules.md)
before changing routing, concurrency, database pools, or schedule ownership.

Worker groups can be disjoint or overlap intentionally. For example, deploy
one group with `sync,sync_provider` and a second with `metrics,reports`; both
groups then scale independently. A third group may also consume `metrics` when
that queue needs a separate resource or autoscaling policy. River distributes
claims safely among every ready consumer of an overlapping queue.

Each group declares the concurrency for its own queues. A queue may therefore
have `metrics=4` in one group and `metrics=1` in another. This is deployment
capacity, not a second application-level queue mapping.

Inspect all River groups and their queue sets with the authenticated operator:

```bash
dho workers queues status
```

The JSON response reports each group's canonical `queues`, desired and live
replicas, queue backlog, active jobs, drain state, and connection-budget
headroom. It is the source for the effective deployed topology; do not infer a
queue set from a service name.

To pause or resume a deliberate queue-set drain, name both the deployment group
and every affected queue. The operation is audited and requires a reason and a
correlation ID:

```bash
dho workers queues drain \
  --group metrics-workers \
  --queue metrics --queue reports \
  --reason deploy_drain \
  --correlation-id rollout-2026-08-15

dho workers queues undrain \
  --group metrics-workers \
  --queue metrics --queue reports \
  --reason deploy_resume \
  --correlation-id rollout-2026-08-15
```

Use process shutdown for an ordinary rollout or downscale. A queue-set drain
pauses the named River queues for the named group; it is not a replacement for
stopping one process and does not require a global queue owner.

## Verify worker health

Inspect River jobs directly:

```bash
dho workers jobs list --state available --state retryable --state running --state scheduled
dho workers jobs inspect <id>
```

See [Operator commands § Blocked/failed partition inspection and repair](../runbooks/operator-commands.md#b-blockedfailed-partition-inspection-and-repair)
for the full read-only inspection surface (jobs, metrics executions, workgraph requests).

Finished River job rows are deleted by the job cleaner, which runs on the
leader worker. A row stays for its state's retention after it finishes:

| Setting | Default |
| --- | --- |
| `RIVER_COMPLETED_JOB_RETENTION` | `24h` |
| `RIVER_CANCELLED_JOB_RETENTION` | `24h` |
| `RIVER_DISCARDED_JOB_RETENTION` | `696h` (29 days) |
| `RIVER_JOB_CLEANER_TIMEOUT` | `30s` (one cleaner batch) |

Each retention accepts 24h to 365 days. A job row older than its retention is
gone, so `dho workers jobs inspect` cannot show it. The cleaner runs every
30 seconds.

A finished job row also holds its unique key. While the row exists, a new
outbox row with the same key is matched to the old job, and no new job runs.
The outbox remembers a key until the `prune_worker_job_terminal` schedule
deletes its delivered row, after `WORKER_JOB_TERMINAL_RETENTION_DAYS` (default
30 days). Keep every River retention at or below that outbox retention:

- completed and cancelled `24h` are far below 30 days;
- discarded `696h` is one day below it. A discarded job that finished within
  a day of its delivery is deleted within one cleaner interval (30 s) of the
  prune that frees its key. A discarded job that finished more than a day
  after its delivery can still hold its key after that prune, and a repeat of
  the key in that window runs no new job.

If you lower `WORKER_JOB_TERMINAL_RETENTION_DAYS` below 29 days, lower
`RIVER_DISCARDED_JOB_RETENTION` with it.

Verify all of the following:

- every emitted queue has an intended consumer;
- the oldest queued-job age is stable or falling;
- scheduled jobs advance only once per occurrence;
- worker logs identify the job kind and safe failure category;
- API, worker, and scheduler health remain available;
- retries advance without duplicate product-visible effects.

Use [Health checks](../observe/health-checks.md),
[Logs](../observe/logs.md), and
[Metrics and traces](../observe/metrics-and-traces.md) together. A process can
be alive while its broker, database, route, or handler dependency is not ready.

## Trigger supported work

Prefer the product or administrative trigger that owns the durable run record:

- start a synchronization or backfill through the workspace administration
  surface;
- run or schedule a report through the Report Center;
- let configured schedules enqueue recurring metrics and maintenance work.

These paths carry the workspace, credentials, authorization, and run identity
that a bare inline command may not supply. Confirm that the resulting run
appears in the owning status surface and that freshness or output advances.

## Roll out workers safely

1. Apply required database migrations before restarting application workers.
2. Confirm every emitted queue has at least one intended consumer and that the
   selected queue set for each new process is explicit.
3. Inspect active, reserved, and scheduled jobs.
4. Keep the shutdown grace period longer than the longest admitted task budget.
5. Roll workers gradually so at least one compatible consumer remains for each
   active queue.
6. Verify queue age, failure rate, retries, and downstream freshness after each
   step.
7. Verify the Go worker stack still owns every route it is deployed for; Celery
   does not run in production, so there is no fallback route to preserve.

Do not purge queues, delete execution rows, or change a route merely to make a
deployment appear healthy. Those actions can discard work or create duplicate
effects.

### Deploy the Go fleet in order

The Go steps are a dependency chain, not a convention. Each is gated on the
previous one completing successfully:

```text
migrate                (Alembic + ClickHouse)
  └─ go-river-provision   (creates the three database roles, first grants)
      └─ go-river-migrate     (River bundle; revokes and re-grants authoritatively)
          └─ go-contractcheck     (validates the job registry and deployment manifest)
              └─ workers / reconciler / scheduler / stream runners
```

Role provisioning runs **after** the Python migration so guarded grants see
every current semantic table, including on an already-initialised volume.

Two couplings decide whether a deploy starts at all:

- **Bump both images together for a privilege change.** Provisioning runs from
  the ops runtime image, which carries the provisioning SQL; the checks that
  verify those grants ship in the Go worker image. Bumping only one makes the
  fleet refuse to start, with a deploy-time cause and a startup-time symptom.
- **Treat an environment edit as a fleet event.** Compose derives a config hash
  from the environment, so editing `.env` recreates dependent containers and a
  recreated database or pooler returns on a new address. Workers admitted before
  the change keep pools and cached lookups against the old one, and readiness is
  evaluated only at startup — so they continue to report healthy while
  completing no work. Restart the workers after the pooler settles.

Worker containers are distroless: no shell, read-only root, all capabilities
dropped. Collect diagnostics from logs, metrics, or a sidecar container rather
than `docker exec`.

Why these boundaries exist, and what breaks when they are crossed:
[Go worker runtime architecture](../../contribute/architecture/go-worker-runtime.md).

## Recover a stalled or failing queue

First identify whether the problem is admission, routing, execution, or
downstream persistence.

- If queue depth grows, confirm the queue name and that a ready worker consumes
  it.
- If jobs remain reserved, inspect worker shutdowns, leases, time limits, and
  broker connectivity.
- If jobs retry, use the safe error category and owning run record to determine
  whether recovery is automatic.
- If a provider queue alone stalls, verify its credential, budget, and
  provider-specific consumer before changing global concurrency.
- If a route or deployment group disagrees with the checked-in contract, stop
  the incompatible process and restore the reviewed Go worker deployment
  configuration. The Celery transport is not a rollback target: no consumer
  runs, so rolling back to it hands the work to nothing. Roll back to a
  previously deployed Go revision instead.

If a job looks stuck but reports no error, read
[Job recovery lifecycle](job-recovery-lifecycle.md) first: recovery after a
worker dies is gated by both the rescue horizon and the job's own timeout, so
the correct action is often to wait rather than to intervene.

Use [Worker or queue failure](../runbooks/worker-or-queue-failure.md) for the
recovery sequence. Escalate before destructive broker or database operations,
and preserve logs, run identifiers, queue names, and timestamps as evidence.
