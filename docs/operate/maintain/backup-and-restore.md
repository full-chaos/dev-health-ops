---
page_id: op-backup
summary: Back up and restore data, configuration references, and required cryptographic material without copying live secrets into documentation.
content_type: task-guide
owner: platform-operations
applicability: current
lifecycle: active
---

# Back up and restore

Define the recovery point and time objectives, then cover:

- primary and analytical data stores;
- migration and schema state;
- configuration and deployment manifests;
- encrypted secret-manager records and key dependencies;
- queue or job state when required for safe recovery;
- external provider installation identifiers;
- retention, encryption, access, and deletion.

Test restore in isolation. Verify schema, API health, worker progress, source coverage, and a representative product query before declaring recovery complete.

## Local standing-stack backup

For the local/dev standing stack (the `compose.yml` Postgres and ClickHouse
containers most day-to-day work runs against), use
[`scripts/backup-standing.sh`](https://github.com/full-chaos/dev-health-ops/blob/main/scripts/backup-standing.sh)
rather than reconstructing the recipe by hand:

```bash
scripts/backup-standing.sh
```

This writes a timestamped directory under `dev-health/backups/<ts>/`
(sibling to this repo, one level above `ops/`) containing:

- `postgres-all-<ts>.sql.gz` — `pg_dumpall`, gzip-compressed, plus a
  `postgres-dumpall-<ts>.log` capturing `pg_dumpall`'s own stderr;
- `clickhouse-<db>-<ts>.zip` — one native `BACKUP DATABASE <db> TO
  File(...)` per ClickHouse database (`system`/`information_schema`
  excluded), copied out of the container and cleaned up container-side;
- `SHA256SUMS-<ts>` — a digest of every artifact THIS run produced, so a
  caller can pin or compare a specific backup without re-downloading it
  (named per-run, not a bare `SHA256SUMS`, so `--force` into a directory
  that already has a prior run's files never overwrites that prior run's
  own manifest).

The script verifies every artifact after writing it (a zero exit code
alone is never proof a backup is usable): `gzip -t` plus the `pg_dumpall`
header/footer plus a `CREATE DATABASE` count reconciled against the live
cluster's own non-template database count; `unzip -t` per ClickHouse zip.
A verification failure exits nonzero and names exactly what failed.

It refuses to write into an existing, non-empty output directory unless
`--force` is passed — every artifact name already carries its own run
timestamp, so `--force` never overwrites a prior run's files; it only
lifts the guard against writing into a directory that unexpectedly
already has content (a stale `--out-dir`, or a same-second re-run). Run
`scripts/backup-standing.sh --help` for the full option/environment-variable
reference (container names, credentials, and the output root are all
overridable; defaults match `compose.yml`/`ops/.env`).

**Purpose and posture:** these backups exist
primarily to FRONT-LOAD test/trial environments with realistic captured
state instead of building fixtures from scratch, and secondarily as
disaster recovery if a local Docker VM resize or restart clobbers the
standing stack. Restoring from an existing dump is not a substitute for
waiting out a live measurement run that depends on the standing stack, and
an old dump can predate schema/data writes a newer restore target expects
— check the timestamp against what has been written since before
restoring, and never compare measurement runs taken against two different
restored datasets as though they were the same baseline.

Restore is manual (not yet scripted). **Restore into an isolated
target (a scratch/ephemeral stack), never back onto the live standing
stack** — matches the general "Test restore in isolation" guidance above
and the isolation posture in
[databases-and-storage.md](../configure/databases-and-storage.md).

Both snippets below are self-contained — they source `ops/.env` for
credentials rather than assuming the values are already in your shell
(they will not be, in a clean shell, and both commands would otherwise
silently run with empty credentials, since `source`-ing a missing/wrong
path is not fail-fast). **Run these from inside the backup directory
itself** (`dev-health/backups/<ts>/`, so the bare `<ts>`/`<db>` filenames
below resolve directly) — `../../ops/.env` from there is
`dev-health/ops/.env`, the real credentials file:

Postgres (against the `compose.yml` container at `localhost:5432`):

```bash
set -a; source ../../ops/.env; set +a  # POSTGRES_USER, POSTGRES_PASSWORD
set -o pipefail
gunzip -c postgres-all-<ts>.sql.gz \
  | PGPASSWORD="$POSTGRES_PASSWORD" psql -h localhost -p 5432 \
      -U "$POSTGRES_USER" -d postgres --set ON_ERROR_STOP=1
```

`--set ON_ERROR_STOP=1` and `set -o pipefail` are both required — without
`ON_ERROR_STOP`, `psql` keeps going past a failed statement; without
`pipefail`, a truncated/corrupt `.gz` file makes `gunzip` fail but still
feeds `psql` whatever partial SQL prefix it managed to decompress, which
can exit 0 having silently restored only part of the dump.

ClickHouse (against the `compose.yml` container), per database:

```bash
set -a; source ../../ops/.env; set +a  # CLICKHOUSE_USER, CLICKHOUSE_PASSWORD
docker cp clickhouse-<db>-<ts>.zip \
  dev-health-clickhouse-1:/var/lib/clickhouse/backups/<db>-<ts>.zip
docker exec dev-health-clickhouse-1 clickhouse-client \
  --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
  -q "RESTORE DATABASE \`<db>\` FROM File('<db>-<ts>.zip')"
```

Verify with a real query per store, not by inference — see "Test restore
in isolation" above.

## Prod Postgres from the nightly dump

The chart value `postgresql.backup.enabled` (default `false`) turns on a
nightly `pg_dump` of the bundled PostgreSQL. It does nothing for a managed
or external PostgreSQL.

### Where the dumps are

- The CronJob `<fullname>-postgresql-backup` runs at 03:17 UTC
  (`postgresql.backup.schedule`). It uses the PostgreSQL image of the
  release, so `pg_dump` has the same major version as the server.
- The dumps are on the PVC `<fullname>-postgresql-backups`. Helm keeps this
  claim when you uninstall the release.
- Each good run writes `<ts>.dump` (custom format) and `<ts>.dump.sha256`.
  `<ts>` is the UTC start time, for example `20261110T031700Z`.
- The newest 7 dumps stay (`postgresql.backup.keep`). The Job deletes older
  ones only after a good dump.
- A `.partial` file is a run that failed. The next good run deletes it
  after one day.
- A good run logs one line: `pg-backup ok file=<ts>.dump bytes=<n> sha256=<12 hex>`.
  The Job and its log are deleted 12 hours after the Job ends.
- The PVC is on the same node and disk as the database. A dump survives a
  lost or broken database volume or a bad migration. It does not survive a
  lost disk or node.

Two alerts watch the Job (rules `PostgresBackupFailed` and
`PostgresBackupStale` in `alerts/rules.yml`): a failed Job in the last hour,
and no good Job in the last 25 hours.

### List and check the dumps

Start a short pod that mounts the claim read-only. Set `NS`, `RELEASE` (the
chart fullname) and `PG_IMAGE` (the `postgresql.image` of the release)
first:

```bash
kubectl -n "$NS" run pg-backup-list --rm -i --restart=Never --image="$PG_IMAGE" \
  --overrides='{"spec":{"securityContext":{"runAsUser":70,"runAsGroup":70},"containers":[{"name":"pg-backup-list","image":"'"$PG_IMAGE"'","command":["sh","-c","cd /backups && ls -l && sha256sum -c ./*.dump.sha256"],"volumeMounts":[{"name":"b","mountPath":"/backups","readOnly":true}]}],"volumes":[{"name":"b","persistentVolumeClaim":{"claimName":"'"$RELEASE"'-postgresql-backups"}}]}}'
```

`sha256sum -c` must print `OK` for the dump you want. A dump with no `OK`
is damaged: do not use it.

To make a dump now (for example before a risky step), start a Job from the
CronJob:

```bash
kubectl -n "$NS" create job --from=cronjob/"$RELEASE"-postgresql-backup "$RELEASE"-postgresql-backup-manual-"$(date -u +%Y%m%d%H%M)"
```

### Test the dump in isolation first

A dump holds every row of the database. Treat a copy as a secret, keep it
on an access-controlled host, and delete it after the test.

1. Copy the dump and its `.sha256` out of the cluster. Run the pod above
   with `sleep 600` as its command, then
   `kubectl -n "$NS" cp pg-backup-list:/backups/<ts>.dump ./<ts>.dump`
   (and the same for `<ts>.dump.sha256`), then delete the pod.
2. On a host with docker (never the prod cluster), run the restore test:

   ```bash
   DUMP=./<ts>.dump PG_IMAGE=<postgresql.image of the release> \
     DHO_IMAGE=<the dho image the release ran when the dump was taken> \
     bash ci/pg_restore_test.sh
   ```

   It starts a scratch PostgreSQL, restores the dump, and checks the
   sha256, the restore, the schema, the row counts, the migration to head
   and `ANALYZE river.river_job`. It prints one `PASS` or `FAIL` line per
   check and a last line `RESTORE-TEST PASS` or `RESTORE-TEST FAIL`.
3. Use the dump only after `RESTORE-TEST PASS`.

The schema check does not trust `alembic_version`. It builds an empty
database to the same revision with `DHO_IMAGE` and fails when a relation,
column or index of that reference is missing from the restored dump. A
migration to head never repairs such a dump, because the migrator skips
every revision the version table already records. If the schema check
fails, do not restore that dump: test an older one.

### Restore

1. Stop every writer of the database: the API, the workers, the scheduler
   and the reconciler. Nothing may write during the restore.
2. If the server still runs, make a dump of the current state first (the
   manual Job above).
3. Copy the tested dump into the PostgreSQL pod and restore it into a new
   database, not over the live one. The owner role of the release
   (`postgresql.credentials.user`) runs it, so it owns every object:

   ```bash
   kubectl -n "$NS" cp ./<ts>.dump "$RELEASE"-postgresql-0:/tmp/restore.dump
   kubectl -n "$NS" exec "$RELEASE"-postgresql-0 -- sh -c \
     'export PGPASSWORD="$POSTGRES_PASSWORD"; createdb -U "$POSTGRES_USER" -h 127.0.0.1 restore_new &&
      pg_restore --no-owner --exit-on-error -U "$POSTGRES_USER" -h 127.0.0.1 -d restore_new /tmp/restore.dump'
   ```

4. Swap the databases (`devhealth` is the default `postgresql.credentials.database`). Keep the old one until the checks below pass:

   ```sql
   ALTER DATABASE devhealth RENAME TO devhealth_before_restore;
   ALTER DATABASE restore_new RENAME TO devhealth;
   ```

   Run this from the `postgres` database, with no session open on either
   database.
5. Run the migrate Job of the release at the same image (a `helm upgrade`
   with unchanged values runs it). It must end at head.
6. Run `ANALYZE river.river_job` (next section).
7. Start the writers again, then verify as "Test restore in isolation" at
   the top of this page says. Delete `/tmp/restore.dump` from the pod, and
   drop `devhealth_before_restore` only when you are sure.

## After any Postgres restore: ANALYZE `river.river_job`

A restore leaves Postgres's planner statistics stale for the restored
tables, `river.river_job` included. In one case a restore left 11,428
`available` `metrics` rows queued; the Go worker's queued-contract-version
startup check queries this table on every restart, and against stale
statistics it chose a plan that missed its own timeout budget, aborting
readiness (13 restarts on the affected deployment) until `ANALYZE
river.river_job` and a wider `--health-check-timeout` were applied by
hand. Run

```sql
ANALYZE river.river_job;
```

against the queue-control database immediately after restoring it,
before restarting the Go worker/reconciler/scheduler fleet — this is
cheap (a statistics-only pass, no table rewrite or lock beyond a normal
`ANALYZE`) and is not optional when the restored table has a
nontrivial backlog.

## Auth schema backup, restore and PITR drill

`scripts/drill-auth-pitr.sh` rehearses backup, restore and point-in-time
recovery of the `auth` schema on a throwaway compose project
(`drill-11232`, one Postgres 18 container at a time, bind mounts only,
teardown is `compose down` with no volume removal). It never touches the
standing stack and never runs against production. The driver is
`TestDrillAuthPITR` (`internal/audit/drill_pitr_integration_test.go`,
build tag `integration`, skipped unless `DRILL_PHASE` is set); every write
goes through `audit.Commit` as the runtime role, except seeding one principal as the database owner.

Flow: migrate, write A, `pg_basebackup`, write B, snapshot T (time and
state), write C (includes revocations), snapshot F, archive the WAL. Then
two copies: PITR to T (`recovery_target_time`) and restore to the end of the
WAL. Run with `DRILL_DIR=<new dir> scripts/drill-auth-pitr.sh`; evidence
(snapshots, verify and post JSON, `summary.txt`) lands in `$DRILL_DIR/evidence`.

Checks and result line (`DRILL RESULT: PASS|GAP|FAIL`):

- FAIL when a credential revoked at or before T is not revoked on the copy,
  when any revision is below its value at T, or when a duplicate
  (aggregate type, aggregate id, revision) key exists after new writes.
- GAP when the copy is correct as of T but later work is gone: revocations
  made after T that are no longer revoked, or outbox keys that the restored
  timeline re-issues with different content than the pre-restore timeline
  published.
- PASS when all of those counts are zero.

Result of a run on the dev stack: restore to the end of the WAL
= PASS (row counts and the compared digests equal to the source). PITR to T = GAP:
revisions never went below T and no duplicate key appeared, new writes
continued at exactly revision + 1, and every credential revoked before T
stayed revoked, but PITR dropped 30 revisions published after T, 2
revocations made after T came back (credentials usable again), and 6
(type, id, revision) keys were re-issued with different content.

The same drill with `DRILL_FENCE=1` rehearses the restore fence (below): the source is initialised once
(`restore-fence init`), the end-of-WAL copy is restored first and `restore-fence export` runs against it, the PITR
copy starts read-only, `restore-fence status` says not fenced, `apply` runs as a dry run and then with `-apply`, the
read-only default is reset, and the post phase must show no revocation after T alive, no key re-issued with different
content, every aggregate continuing at `max(restored revision, floor) + 1` and exactly one `restore_fence_state` row
for the live timeline. Run it with `DRILL_FENCE=1 DRILL_DIR=<new dir> scripts/drill-auth-pitr.sh`; the result line
is `DRILL RESULT: PASS (b revokes-after-T-back=0, c reissued-different=0, p passwords-after-T-back=0, r reset-required=1)`.

CI runs the fenced drill: `.github/workflows/drill-auth-pitr.yml` (`ci/check_auth_pitr_drill.sh`) on a hosted runner, for a pull
request that touches the drill files and on `workflow_dispatch`. It is a proof, not a required check. The job fails unless the
VERDICT is `PASS`: the drill exited 0, the console has the exact line `DRILL RESULT: PASS (b revokes-after-T-back=0,
c reissued-different=0, p passwords-after-T-back=0, r reset-required=1)`, the console has the line `AUTH PASSWORD on the restored
copy: old password accepted=0 of 1, new password accepted=0 of 1 (...)`, and `attempt-password-T-pitr.json` is one JSON object, with no repeated member name at any depth, that shows 2 attempts and
`hash_null_rows` = 1. The job also refuses to start the drill when `DRILL_DIR` and `DRILL_ARTIFACT_DIR` overlap (equal or nested, after `..` and symlinks are resolved), or when either path cannot be resolved (a dangling symlink or a symlink loop below its deepest existing directory, or a newline in the path). The upload runs only after a complete scan (the `scan_complete` output of the drill step); a scan that could not finish publishes nothing but `VERDICT`, and the job log shows `FAIL:` lines. A scan is not complete when an evidence file could not be copied into the staging directory, when a file list was not read to its end, or when the secret inventory is empty or incomplete: a `*secrets*.json` that is not exactly one JSON document (a 0-byte file included), an evidence directory that cannot be listed, or a drill that exited 0 with no Postgres password or no `drill-password-secrets.json` value. The artifact is assembled in a private sibling directory and moved into place by one rename; a failed write, copy, rename or cleanup adds a `FAIL: publishing: ...` line after the first cause, and there is no upload. The artifact `auth-pitr-drill-<run id>-<attempt>` holds `console.txt`, `VERDICT` and the evidence result files
(`*.txt`, `*.json`, `drill.log`; never a `*secrets*` file). Before the upload the job scans the artifact directory for the Postgres passwords, the values of the
`*secrets*.json` files (every string at any depth, array elements included, of any length except the values under `email`, `principal_id`, `credential_id` and `name`), a DSN with a password, a `password=` keyword or query value (any case, any prefix such as `PGPASSWORD=`) and a JWT; a file with a hit is removed from the artifact, named in `VERDICT` (the
name only) and the job fails. The drill console goes to a file, not to the job log of a public repository: a clean console is printed to the job log after the scan, and a hit prints only `FAIL: leak in <file>` lines. On a host without `capped.sh` set `DRILL_CAPPED` to
`scripts/drill-capped-timeout.sh` (`-t SECONDS -- CMD`), and `DRILL_GO_CACHE_ROOT` to a writable directory for the Go caches
(default: the Go cache root of the drill host); the drill stops with exit 2 when the capper, the cache root or `/proc/loadavg` is not usable.

How `b` is counted: in the unfenced drill it is every credential revoked (or principal disabled) after T that is not revoked on
the PITR copy, absent rows included (a credential created and revoked after T does not exist on the copy). In the fenced drill
only rows that are present on the copy and still active count; the absent ones are reported separately
(`absent_after_restore` in `post-T.json`) and must equal what `apply` reports as absent: an absent row cannot authenticate.
The drill also revokes a credential and disables a principal that were created before T, so the `apply` must re-apply at
least one revocation (`revocations_reapplied`), which proves the re-apply path and not only the rows the copy lacks.

The drill also proves the effect, not only the markers. Before T it creates two workloads, each with a live
bootstrap credential; after T it revokes the credential of one and disables the principal of the other. On each restored copy
it then presents both secrets to `workload.Store.ResolveBootstrap`, the verifier the auth service uses at the workload-token
exchange, as the unprivileged runtime role: the end-of-WAL copy and the fenced PITR copy must refuse both (`revoked`,
`disabled`); on the unfenced PITR copy the drill records how many are still accepted, which is the gap itself
(`attempt-T-pitr.json`, `revoked_access_accepted`). The drill also creates one row in each of `public.refresh_tokens`
and `public.external_ingest_tokens` before T and revokes it after T: those come back
unfenced (`legacy_revokes_after_target_that_came_back` is 2, and they count in `b`) and stay revoked after the fenced apply.
So the unfenced baseline `b` is larger than in the fenced-drill run below. The attempt secrets live in
`attempt-secrets.json` of the evidence directory (mode 0600, values made for the drill; nothing prints or passes them as an argument).

The drill also proves the password reset. Before T it creates one user with a password through the auth-service identity
store (`ProvisionLocal`: `auth.users` and its `public.users` row). After T the user changes the password through
`SetPasswordHashFor` (the real write: `password_updated_at`, `legacy_token_version` and the `public.users` row's
`token_version`). The drill has no go-api-only user: auth-service owns users, so the served login reads `auth.users`. On
each restored copy the drill runs the login decision of auth-service (`local.Service.Login`) as the unprivileged runtime
role, two tries: the old and the new password (`auth-old`, `auth-new`). The end-of-WAL copy must accept the new and
refuse the old password. The unfenced PITR copy must accept the old password and refuse the new one: that is the gap
(`attempt-password-T-pitr.json`, `old_password_accepted` = 1). The fenced PITR copy must refuse both tries as
`password_unavailable` (the restored hash is NULL, so the new password is refused too: a reset is required), the restored
`auth.users` hash and algorithm must be NULL (`hash_null_rows` = 1), and the users that `force_password_reset` names for the
sections `auth.users.password` and `public.users.password` must be exactly that one user. In the result line `p` is the
number of users whose old password still logs in on the PITR copy (GAP unfenced, must be 0 fenced) and `r` is the number
of users named for a reset (1 fenced). The password lives in `drill-password-secrets.json` of the evidence directory (mode
0600, made at run time; nothing prints or passes it as an argument). The results below were recorded with the earlier
two-user drill (four tries, `hash_null_rows` = 3, `r` = 2).

Result of the password drill: fenced `DRILL RESULT: PASS (b
revokes-after-T-back=0, c reissued-different=0, p passwords-after-T-back=0, r reset-required=2)`; the fenced PITR copy
refused all four password tries as `password_unavailable` (`old_password_accepted` = 0, `new_password_accepted` = 0,
`hash_null_rows` = 3), refused both revoked or disabled workload secrets, and post-T.json had absent_after_restore=2 and
fence_rows_for_live_timeline=1. The unfenced baseline of the same tip: `DRILL RESULT: GAP (b revokes-after-T-back=9,
c reissued-different=6, p passwords-after-T-back=2, r reset-required=0)`, with the old password accepted 2 of 2, the new one
0 of 2 and both revoked or disabled workload secrets accepted. On both runs the end-of-WAL copy accepted the new and refused
the old password.

Result of the fenced drill: `DRILL RESULT: PASS (b revokes-after-T-back=0,
c reissued-different=0)` (the two-count form of that date); post-T.json keys_reissued_with_different_content=0, revokes_after_target_that_came_back=0,
absent_after_restore=2 (equal to the apply's absent count), fence_rows_for_live_timeline=1; the apply raised 6 floors and
re-applied 2 revocations. The unfenced baseline of the same tip: `DRILL RESULT: GAP (b revokes-after-T-back=4,
c reissued-different=6)`.

Without the fence a PITR to an earlier time is a rollback of the auth plane: every credential revoked after the target
time is live again and revisions above the restored value are re-issued with other content. The fence below removes
both; follow it for every restore, promote or failover of the auth database.

### Restoring the auth schema to a point in time (the restore fence)

Order (nothing serves traffic until the last step):

1. Stop auth-service (scale it to zero). Nothing may write to the auth database while it is restored.
2. Restore the database to the target time (`recovery_target_time`) with `default_transaction_read_only = 'on'` in
   `postgresql.auto.conf` before it is promoted, so no client or job can write before the fence runs.
3. Restore a second, shadow copy of the same base backup to the END of the WAL archive (no recovery target) and keep it
   away from clients. It is the source of everything the target time dropped.
4. Export the manifest from the shadow copy with the owner login: Secret `auth-migrate-database-owner`, key `AUTH_MIGRATION_DATABASE_URI`, never Secret `auth-migrate-database` (the least-privilege migration login `devhealth_auth_migrator` has no SELECT on the legacy `public` tables and stops with `reading section public.refresh_tokens`; the command refuses the runtime role). The migrator gets no grant for this:
   `auth-migrate restore-fence export -out manifest.json` (`AUTH_MIGRATION_DATABASE_URI`, `AUTH_RUNTIME_DATABASE_ROLE`
   and `AUTH_DATABASE_SCHEMA` in the environment; no secret on a command line). The manifest holds ids, states and
   revision floors, never a credential, a hash or a token.
5. Apply it to the restored copy, with the same owner Secret (the least-privilege migration login stops in the privilege preflight): first the dry run, `auth-migrate restore-fence apply -manifest manifest.json` (it writes
   nothing and prints the counts per table), then `auth-migrate restore-fence apply -manifest manifest.json -apply`. The migration DSN of the
   apply carries `options='-c default_transaction_read_only=off'` so the apply can write although the copy is read-only.
   One transaction does everything: the revision floors, every revocation made after the target time, and the fence row
   for the new timeline. It is idempotent: a second run for the same timeline and manifest changes nothing.
   Set `RESTORE_FENCE_SOURCE_URI` (or `RESTORE_FENCE_SOURCE_URI_FILE`) to the shadow copy's migration DSN for both runs:
   the apply then copies the provider token revocations queued after the target time from the shadow copy into the
   restored copy, in the same transaction, as pending work. It refuses (and writes nothing) when the shadow copy is on
   another timeline than the export, or lacks a revocation that the manifest names and the restored copy also lacks (a
   revocation the restored copy already holds is left as it is). Environment only, never a flag. Without it
   the revocations are only named (`requeue_provider_revocation`), and a second apply of the same manifest changes
   nothing: set it before the `-apply` run (the dry run already names what it will queue again). With it the apply also
   carries the shadow copy's live login lockouts (auth and legacy `login_attempts`; a lock holds 15 minutes), raising
   only: a restored lock is never shortened. Without it no lockout moves; a lock set after the target has usually
   expired by the time a restore finishes anyway.
   **Gate: no `-apply` run until go-api and the sync worker run a build that decodes revocation rows by
   `token_key_version`** (roll go-api and the sync worker first, then auth-migrate).
   The apply queues the stored token of some deleted provider credentials with key version `oauth-v1` (the sealed
   OAuthTokens JSON, not the token). An older sender sends that JSON as the token: PagerDuty can answer 200 to the
   revoke of an invalid token (RFC 7009 allows it; not verified against PagerDuty), the sender then deletes the row,
   and the old token stays live with no row left to say so. The same holds after a rollback of go-api or the sync
   worker while `oauth-v1` rows are pending: check first, read-only,
   `SELECT count(*) FROM public.provider_oauth_revocations WHERE token_key_version = 'oauth-v1';` and roll back only at 0.
   Nothing in the code enforces this gate.
6. Act on the `operator-action` lines the apply prints (ids only): users whose password may have changed after the
   target (`force_password_reset`: the apply already cleared the restored password hash of each named user, in `auth.users` and
   `public.users`, so both logins refuse the account until the user sets a new password through the forgot-password mail; nothing
   else is needed but to tell them); `provider_revocation_requeued`: with the
   PagerDuty client id configured on the API, disconnect or reconnect the credential of each named revocation once
   (`SELECT org_id, credential_name FROM public.provider_oauth_revocations WHERE id = ...`), which sends the queued
   revoke (a setup revoke is sent by a disconnect or callback of its org once the row is 15 minutes old: the apply
   keeps its created_at and sets attempts to 0, and the route skips a younger one, so it stays pending until then);
   `provider_revocation_requeued_blocked`:
   the credential was connected after the target, so the restored copy has no credential row; a disconnect of the name
   still sends them, and the revocation worker sends them; `provider_revocation_queued_from_credential`: bound PagerDuty credentials the apply deleted because the
   source no longer holds them (a disconnect after the target) or holds them under another binding (a reconnect after
   the target); the same statement queued the stored token of each as a pending revocation row (`disconnect` or
   `replacement`, key version `oauth-v1`, attempts 0), which the revocation worker sends at its next run: nothing to do.
   A row may revoke a token that a row put back from the source also revokes; a revoke is sent at least once, and a
   second revoke of the same token is harmless. `requeue_provider_revocation`: tokens the apply could only name:
   revocations of an apply with no source set (revoke those tokens at the provider by hand), and provider credentials
   it deleted without a queued row (`source=public.provider_oauth_credentials`): the same binding at another version
   (a refresh after the target: the stored token may be the one PagerDuty already rotated), no binding on either side,
   or another provider. Nothing sends their revoke: revoke the old token at the provider by hand, then reconnect the
   credential. A manual PagerDuty credential (an API key) lives in `integration_credentials` and is never queued. The
   exact list is the ids of that line, one per credential as `<org>/<provider>/<credential name>` (each part
   percent-encodes `%`, `/`, `,` and line breaks; no token value), also stored for the live timeline and printed by
   `auth-migrate restore-fence status`, or read-only:
   `SELECT jsonb_array_elements_text(a->'ids') FROM auth.restore_fence_state s, jsonb_array_elements(s.operator_actions) a WHERE a->>'kind' = 'requeue_provider_revocation' AND a->>'source' = 'public.provider_oauth_credentials';`
   (the schema is `AUTH_DATABASE_SCHEMA`, `auth` by default).
   A re-queued revocation row needs no route afterwards: the revocation worker (`sync.provider_oauth_revocations`, on
   the sync worker, every 5 to 10 minutes) sends every pending row once `PAGER_DUTY_CLIENT_ID` is set, also for a
   credential the restored database never had. A re-queued row is due at its first run (only a setup row created less
   than 15 minutes ago waits, as its callback may still be running); after a refusal it waits 1, 2, 4 ... minutes. A row PagerDuty refuses 10 times stays pending and is named by id in a
   `provider_oauth_revocations.exhausted` WARN line (the `provider_oauth_revocations_exhausted` gauge counts them), and
   every run lists such rows, also the ones a disconnect pushed there, in one `provider_oauth_revocations.exhausted_rows`
   WARN line (the total and up to 25 ids with the class of the last refusal): disconnect that credential again, or
   revoke the token at PagerDuty by hand.
7. Reset the read-only default: `ALTER SYSTEM RESET default_transaction_read_only;` then `SELECT pg_reload_conf();`.
8. Start auth-service. Its readiness check `restore_fence` must be true (`/readyz`).
9. `auth-migrate restore-fence status` (the same owner Secret) prints `fenced=true` and the timeline (and the stored operator actions).

What the apply puts back, so that nothing removed after the target time stays alive: sessions, refresh credentials,
credential registry, signing keys, resource grants, memberships, service accounts, workloads, workload bindings,
principals and organizations disabled, consumed link credentials and consumed refresh credentials, replaced link
credentials, a pending invite the source no longer holds pending (it ends revoked, never accepted), SAML replay evidence, every SSO flow state (users start the flow again),
external identities unlinked after the target (deleted again and named in `identity_unlinked`, ids only; a link made or
re-made after the target is not carried, the user links again; a blind margin deletes none and lists every link for
review),
platform role assignments revoked after the target (deleted again, matched by id; a grant made after the target is never inserted and is named in `regrant_platform_role`, ids only, for a platform administrator to grant again; `no_active_platform_admin` names that no platform administrator is active after the fence, and the break-glass verb is `auth-migrate platform-role-bootstrap`; a blind margin deletes none and lists every assignment for review),
and the legacy public tables: refresh tokens, service and ingest credentials, webhook bindings, invites, users (disabled,
token version, and a user the source deleted is disabled, never deleted), membership mirror rows, single-use reset and
verification tokens, and SAML replays. Revision floors are raised past everything the source reached, so no
`(aggregate, id, revision)` key is issued twice with different content.

Which command, when:

| Situation | Command |
|---|---|
| A new database that is not a restore (first roll of the fence, a new environment, a fresh dev stack) | `restore-fence init`, once per database timeline. Dev compose runs `init -if-absent` as the `auth-fence-init` one-shot; `-if-absent` is for compose and dev only, never on a restore and never in production automation. On a timeline above 1 it refuses unless `-timeline N` names the live timeline. |
| PITR, promote, failover, a restore from a base backup | `export` from the shadow end-of-WAL copy, then `apply` (dry run first). A planned promote that lost nothing makes `apply` a no-op that opens readiness. |
| A logical restore (pg_dump and pg_restore into a new cluster) | The probe cannot see it (a new cluster starts at timeline 1). Run the fence by hand before traffic: `export` against the source (or its shadow restore), then `apply` and `apply -apply` on the new cluster. Never `init`. |
| A restore of a backup taken before the fence migration existed | `apply`, never `init`. |
| A restored volume that is on timeline 1 (a file copy of an old volume) | `apply`, never `init`: init cannot detect it. |
| The WAL after the target time is gone (no shadow copy possible) | `apply -blind-margin N` (instead of `-manifest`). It raises every revision by N, which consumers read as a gap, and it is fail closed: it removes EVERY legacy reset and verification token, EVERY unconsumed link credential and EVERY pending invite (users ask for a new link, admins re-invite) because there is no proof of what was consumed after the target. The apply prints the counts. It cannot redo revocations: redo them by hand. A service account key revoked or shortened after the target is live again until its expiry, up to 365 d, so the apply names the count of live keys in `rotate_keys_after_blind_margin` (a count, no ids): rotate or revoke every key. |

Known gaps: an unlink of an external identity, login lockout counters,
a revoked platform role assignment and the legacy organization, IP allowlist and integration flags
are not carried; and the legacy invite table, the margin-specific blind-margin idempotency and a strict
manifest parse are open. Until those ship, redo such changes by hand after a restore and check them.

Restore floor of the retired service credentials: PostgreSQL revision 0168 drops `public.internal_service_credentials`
and cannot be reverted. A restore point from before the drop brings the table back with the rows it held, and the next
release drops it again. The migration never refuses on those rows: it only writes the count of rows with
`revoked_at IS NULL` as a NOTICE. The restore fence does not use the table.

First roll of the fence, in this order: (1) the auth-migrate Job (migration 0035), (2) a one-off
`restore-fence init` Job against the live database (it writes the first fence row for the live timeline; run it once
and read `status`), (3) the auth-service image. If the image lands before the init, the new pods stay not ready and
the old pods keep serving; that is fail closed.
