---
page_id: con-auth-cp-deployment
summary: How to run the dormant Auth Control Plane locally with the Compose auth profile and on Kubernetes with the opt-in Helm authService section - images, secrets, the signing-key handling, the network boundary, verification and rollback.
content_type: task-guide
owner: engineering
source_of_truth:
  - compose.yml
  - deploy/helm/dev-health/templates/auth-service.yaml
  - deploy/helm/dev-health/templates/auth-migrate-job.yaml
  - deploy/helm/dev-health/templates/auth-grants-job.yaml
  - deploy/helm/dev-health/values.yaml
  - ci/check_auth_compose.sh
  - docker/go-worker.Dockerfile
applicability: current
lifecycle: active
---

# Deploy the Auth Control Plane (Compose and Kubernetes)

Both deployments are **dormant by default**: nothing starts unless you ask for
it, and removing it changes no other service. Without the session keys the
service answers only its operator surface, the refresh, logout, validate and switch-org 503 stubs, the
well-known routes when a token issuer URL is set, and the workload exchange when
it is on; see the [architecture](auth-control-plane-architecture.md).
{: .fc-page-lede }

## Images

`docker/go-worker.Dockerfile` has two distroless, non-root (`65532:65532`)
targets with no shell and no `/app` tree: `auth-service` and `auth-migrate`.
CI builds each, produces an SBOM, scans it with Trivy for critical findings,
rebuilds it twice for a reproducibility check, and publishes the families
`dev-health-go-auth-service` and `dev-health-go-auth-migrate` with the other Go
images (`docker-images.yml`). Pin by digest outside local use.

## Compose (local and self-hosted)

The services are part of the default stack of the repository
`compose.yml`: go-api forwards production's set (sessions, local login, credentials
and social; phase 4 with `AUTH_USERS_OWNED=true`), so a plain `docker compose up`
starts them. `--profile auth` still works and selects nothing more. The local
issuer, the session keys and go-api's session credential are in
[Evaluate locally](../../operate/install/local-evaluation.md).

```bash
docker compose up --build --wait auth-service
```

That runs these services in order:

| Service | Job |
| --- | --- |
| `auth-keys-init` | One-shot. Writes the platform signing key (Ed25519, mode 0400, uid 65532) and its JWKS into its **own** `auth_signing_keys` volume with `dho mint envelope-keys --skip-existing`, with its own key id (`AUTH_SIGNING_KEY_ID`, default `auth-signing-local`). |
| `auth-provision` | One-shot. Creates the unprivileged runtime login (default `devhealth_auth`) and the migration login (default `devhealth_auth_migrator`, `NOSUPERUSER`), re-asserts both on **every run** as `NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS` so an elevated login cannot survive a re-provision, and creates the auth schema `AUTHORIZATION` the migration login when it is absent. |
| `auth-owner-grants` | One-shot, the only auth one-shot that keeps the database superuser's DSN. After the ops migrate it runs `auth-migrate owner-move -grants-only -apply`, which gives the migration login the privileges on the ops tables that the grants pass needs (each `WITH GRANT OPTION`, plus `REFERENCES` as the table-level anchor). It changes no owner. It also takes from the migration login every public-table privilege outside that set (leftovers of older releases), run as the table owner, never with CASCADE; a leftover that another role still holds from the migration login stays until that role's rows are gone, and the next run takes it. The dry run prints each extra as a key line. |
| `auth-migrate` | One-shot. Applies the auth schema as the migration login, which owns the schema (`AUTH_SCHEMA_OWNER_ROLE` pins that), and grants the runtime login its table privileges. Run it again after an upgrade. `auth-migrate grants` is the grant-only pass: the Helm chart runs it after the ops migrate Job and it fails when a listed public table is missing. |
| `auth-grants` | One-shot. Runs `auth-migrate grants` (the grant-only pass) after `auth-migrate`, as the same elevated login, so the runtime login's table privileges, including those on the public tables, are current before auth-service starts. |
| `auth-fence-init` | One-shot, dev compose only. `auth-migrate restore-fence init -if-absent` writes the first restore-fence row of the fresh database (timeline 1) so that auth-service is ready; a repeat bring-up exits 0 without writing. Never run it on a restored volume (use `restore-fence apply`), and the Helm chart has no such Job: a production database is initialised once by hand (see the first roll below). |
| `auth-users-backfill` | One-shot, dev compose only. Runs `dho auth users-backfill -insert-only` (creates the missing auth users, never changes an existing one) as the runtime login with `AUTH_USERS_OWNED=false` for that run only, after `auth-migrate` and `auth-grants`, so `public.users` (on a fresh install, the migrations' service placeholder) is in the auth schema before auth-service, which owns users, serves. Every bring-up runs it. |
| `auth-service` | The service, started last as the unprivileged login. The signing key is mounted read-only from the `private/` subpath of the volume. |

Things that are easy to get wrong:

- **Network.** `auth-provision`, `auth-migrate`, `auth-grants`, `auth-fence-init` and `auth-service` join only
  the `auth_plane` network, which `postgres` also joins; `auth-keys-init` needs
  no network at all (`network_mode: none`, it only writes a file into its
  volume). `valkey` (auth-service's rate-limit store), go-api
  (it calls the session issue route) and `auth-issuer` (it forwards the
  discovery document and the JWKS) join `auth_plane` too.
- **DSNs are keyword form** (`host=postgres port=5432 user=... password='...'`).
  A URI would need every reserved character of the password percent-encoded,
  which Compose cannot do. Any password works except one containing a single
  quote or a backslash.
- **Ports.** The operator listener is published on loopback only
  (`127.0.0.1:${AUTH_SERVICE_OPERATOR_HOST_PORT:-8096}`). The API port is not
  published, because it serves no route.
- **Health.** The image has no shell or curl, so the container healthcheck is
  `auth-service --healthcheck`, which asks the same process's `/readyz` over
  loopback and exits 0 only on HTTP 200.
- **Local passwords** default to the role name, like every other local login in
  the file. A production login is provisioned by the database provider before
  `auth-migrate` runs.

Check that it works:

```bash
curl -fsS http://127.0.0.1:8096/readyz        # {"status":"ok"}
docker compose --profile auth run --rm --no-deps auth-migrate --check
```

Roll it back (go-api and query-api depend on it: stop them
first):

```bash
docker compose --profile auth rm --stop --force \
  auth-service auth-migrate auth-provision auth-keys-init
docker volume rm dev-health-ops_auth_signing_keys    # drops the key too
```

`ci/check_auth_compose.sh` runs this whole sequence in CI (job
`go-auth-compose-proof`): it asserts the container is healthy, `/readyz` is 200,
`/metrics` reports ready, the schema is current, the runtime login has no
elevated attribute and owns nothing, a deliberately elevated login is
de-escalated by re-provisioning, the key is `400 65532`, all six auth services are on `auth_plane` only (or `network_mode: none`), and the rollback leaves postgres healthy.

### First roll of the restore fence

auth-service is not ready on a database that has no restore-fence row for its timeline (readiness check `restore_fence`).
The first roll onto a build that carries the fence therefore runs in this order: (1) the `auth-migrate` Job (migration
0035, which creates `auth.restore_fence_state` and writes no row); (2) a one-off Job that runs
`auth-migrate restore-fence init` against the live database, once, and `auth-migrate restore-fence status` must then
print `fenced=true`; (3) the auth-service image. If the image lands before the init, the new pods stay not ready and the
old pods keep serving (fail closed). The Helm chart deliberately has no hook that runs `init`: a hook on a restored
database would mark it fenced without applying any revocation. A restored database is fenced with
`restore-fence apply`, never with `init` ([procedure](../../operate/maintain/backup-and-restore.md#restoring-the-auth-schema-to-a-point-in-time-the-restore-fence)).

### External Push lifecycle events: the writer role and the roll order

go-api writes External Push credential lifecycle events to the auth outbox in the
same transaction as the token change, behind `AUTH_PUSH_LIFECYCLE_EVENTS` (go-api,
default off). The expiry sweeper (`internal/jobs/pushexpiry`) writes expired events through the
same function as the worker's domain login. Each of the two logins (go-api's `devhealth_api` and
the worker's `devhealth_domain`) holds no table privilege in the auth schema: it holds
`EXECUTE` on one function, `append_external_push_lifecycle_event`, which runs as a
dedicated `NOLOGIN` owner holding exactly `INSERT` on `auth_outbox_events`,
`SELECT`/`INSERT`/`UPDATE` on `aggregate_revisions` and `USAGE` on the outbox
sequence. A posture check in every `auth-migrate` run pins that set.

Roll order, each step before the next:

1. **Privileged, by whoever creates the logins** (production creates the auth logins by hand; the chart's
   provision-roles hook does not create this role. Compose: `auth-provision` does it
   when `AUTH_PUSH_LIFECYCLE_WRITER_ROLE` is set; k3s and production: the postgres superuser, through `kubectl exec` on the postgres pod, the same step that provisions `devhealth_auth`):
   `CREATE ROLE <writer> NOLOGIN;` and `GRANT <writer> TO <migration login>;`. Production:
   `CREATE ROLE devhealth_auth_push_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;`
   and `GRANT devhealth_auth_push_writer TO devhealth_auth_migrator;`. Read back before the next step:
   `rolcanlogin` is false and `pg_has_role('devhealth_auth_migrator', 'devhealth_auth_push_writer', 'MEMBER')` is true. The
   migration login (not a superuser) cannot do this itself, and it needs the
   membership for `ALTER FUNCTION ... OWNER TO`. A missing role, a role that can log in,
   or a missing membership stops `auth-migrate` with a message naming this step.
2. `auth-migrate` with `AUTH_PUSH_LIFECYCLE_WRITER_ROLE=<writer>` and
   `AUTH_PUSH_LIFECYCLE_CALLER_ROLES=<go-api login>,<worker domain login>` (production:
   `devhealth_api,devhealth_domain`; Helm: `authService.migrate.pushLifecycle.writerRole` and
   `callerRoles`, both the migrate and the grants Job; the chart refuses callers without a writer
   role, a writer without callers, any caller count other than two, a blank or invalid caller, and a repeated or colliding role, at every authService.phase). Both logins must exist.
   The change is values only: no migration adds the grant, and a plain SQL `GRANT` would be revoked by
   the next grant pass, which keeps `EXECUTE` on exactly the callers (a session reader that is not a
   caller is revoked, and a holder that is not a caller fails the posture check). Migration
   0044 creates the function and widens the revision table's two CHECKs, 0047 replaces its body; the grant
   pass hands the function to the writer, with `CREATE` on the schema granted and
   revoked inside one transaction, and gives `EXECUTE` to the callers only.
   Before and after the Jobs, read the pods' posture (PODSNAP: go-api, the worker, the sweeper's
   worker pod): every pod stays Ready, no `excess privileges` and no `missing` line. The grant is in
   the auth schema, which `CheckRolePosture` (public and River schemas only) never reads, so an
   image from before this change keeps its readiness; the role-posture manifests do not change.
3. Only then roll go-api with `AUTH_PUSH_LIFECYCLE_EVENTS=true`. With the flag on and
   the grants missing, token writes fail as 500 and roll back. Then the
   `push-lifecycle backfill-created` verb (dry run, `-apply`, read-only readback), and only
   after that the expiry sweeper's schedule row.

Organization-wide tokens (no source) emit events too. Every event
carries a required `binding`: `source` (with `source_id`) or `organization`
(no `source_id`; there is no placeholder source). Migration 0047 replaces the
function so it accepts `binding`; run it before go-api sends the member, because
the 0044 function refuses a payload that has one. Keep `AUTH_PUSH_LIFECYCLE_EVENTS`
off until both steps are done. Replacing a function the writer role owns needs the
migration login to hold the writer's privileges, so the membership granted in step
1 must **inherit** (`GRANT <writer> TO <migration login> WITH INHERIT TRUE`, the
default); a `SET`-only membership fails the migration with a permission error.

### Provider id copy events: the writer role and the roll order

Migration 0057 adds `append_repository_identity_event`, the provider sync's only door to the auth outbox
for its id copy events. It runs as a `NOLOGIN` writer role of its own (`AUTH_REPO_IDENTITY_WRITER_ROLE`,
production `devhealth_auth_repo_identity_writer`) that holds exactly `INSERT` on `auth_outbox_events`,
`USAGE` on its sequence and `SELECT`/`INSERT`/`UPDATE` on `aggregate_revisions`, and no privilege on the
id copy table (the auth service writes that table). Exactly one login holds `EXECUTE`: the worker domain
login of the provider sync (`AUTH_REPO_IDENTITY_CALLER_ROLES`, production `devhealth_domain`); go-api
holds none. A posture check in every `auth-migrate` run pins that set.

Roll order, each step before the next; every switch is off until its step:

1. **Privileged**, the same step as the External Push writer above: `CREATE ROLE
   devhealth_auth_repo_identity_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;`
   and `GRANT devhealth_auth_repo_identity_writer TO devhealth_auth_migrator;` (compose: `auth-provision`
   does it when `AUTH_REPO_IDENTITY_WRITER_ROLE` is set). Read back `rolcanlogin` false and the membership.
2. `auth-migrate` with `AUTH_REPO_IDENTITY_WRITER_ROLE` and `AUTH_REPO_IDENTITY_CALLER_ROLES=devhealth_domain`
   (Helm: `authService.migrate.repoIdentity.writerRole` and `callerRoles`, both Jobs; the chart refuses one
   without the other, any caller count other than one, and a writer equal to the runtime login or to the
   External Push writer, at every authService.phase).
3. auth-service with `AUTH_REPO_IDENTITY_PROJECTION=on` (readiness check
   `repository_identity_projection_reader`). The reader is a no-op while the outbox holds none of these events.
4. The worker with `WORKER_REPO_IDENTITY_OUTBOX=true` (unset is off; a set value must be exactly `true` or `false`,
   stricter than `AUTH_PUSH_LIFECYCLE_EVENTS` on purpose; any other value stops start-up), only after steps 2 and 3. The commit of each `repos` effect of the github and gitlab
   repo-metadata sync then appends one event per repository with a provider id, in the effect ledger's
   transaction, through the function of `AUTH_DATABASE_SCHEMA` (default `auth`). A row without a provider id
   (local git, External Push) gives none. The switch on before step 2 fails every repo-metadata unit (the
   commit refuses without the function) rather than losing an event, and the worker logs
   `repository_identity_outbox_not_ready` once at start; turning it off again is the rollback.

### The migration login owns the auth schema and is not a superuser

The login of `authService.migrate.secretName` is a dedicated role (`LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS`) that owns the auth schema and every object in it. A superuser owner would lend superuser authority to any owner path in the schema. The pin, the environment variable `AUTH_SCHEMA_OWNER_ROLE` (Helm: `authService.migrate.ownerRole`, empty by default and allowed empty at every phase) of the `auth-migrate` and `auth-grants` Jobs, names that role; with it set, every `auth-migrate` and `auth-grants` run checks, before any GRANT, that the schema and every object in it has that owner (the append functions of the push lifecycle and of the provider id copy, each owned by its writer role, are the only exceptions) and that the role holds none of the five attributes. Unset, the check is off (the dev Compose stack migrates as a superuser).

1. **Privileged, once, by the postgres superuser** (`kubectl exec` on the postgres pod; the password goes in on stdin and never on a command line): create the login; for a fresh database also `CREATE SCHEMA auth AUTHORIZATION <login>`. The login needs no `CREATE` on the database: `auth-migrate` does not run `CREATE SCHEMA` on a schema that exists.
2. **An existing database whose schema a superuser owns:** run `auth-migrate owner-move -from <old owner> -to <login> -runtime-role <runtime login>` with the old owner's DSN (it must be a superuser). It prints counts only; add `-apply` to make the change. It moves the schema and every object the old owner owns in one transaction under the same locks as the grants pass, gives the login the privileges of the grants pass in the ops schema WITH GRANT OPTION, and re-grants the runtime login's rows in that schema as the login before it revokes the old grantor's rows, so a reader of the runtime login sees no gap. It also takes from the login every public-table privilege outside that set (leftovers of older releases, for example `INSERT(is_superuser)` on `public.users` and the old `refresh_tokens` privileges), as the table owner and never with `CASCADE`; the dry run prints each one as `extra revoke|table|privilege|column|grantable|grantor`, and a leftover it keeps (another role still holds a privilege the login granted, or the runtime login still holds a privilege on a retired table) as `extra keep|...|reason` with a warning, and the next run takes it once that holds no more. A leftover never fails the run. The hooks (`auth-migrate`, `auth-grants`) run as the login and cannot do this; only this verb does. Run it with the exact set of the image that will run next: a rollback to an older auth pair needs that older image's `owner-move -grants-only -apply` BEFORE the helm rollback, because the older image checks the login's grant options on its own, wider set. It is safe to run again. A restore from a backup taken before the move brings the old owner back: the pin fails and names this step.
3. Rotate the migration Secret to the new DSN, then roll.

**Compose:** a volume made before the migration login existed holds a `postgres`-owned auth schema. `auth-migrate` then stops at the pin with the owner-move remedy. Run `auth-migrate owner-move -from postgres -to devhealth_auth_migrator -runtime-role devhealth_auth -apply` once against that database (the same one-shot image, with the superuser DSN), or recreate the volume. A volume of a dev stack that never ran the auth profile has no auth schema and needs nothing.

**What does not change here:** the kind proof `ci/check_auth_k8s.sh` still migrates as a superuser DSN; the least-privilege path is proved by the Compose proof above and by the k3s rehearsal, `ci/auth_owner_move_k3s.sh` (not a CI job: run it on a k3s host in a fresh namespace with registry digests of the PR head images in `AUTH_MOVE_IMAGE_MIGRATE`, `AUTH_MOVE_IMAGE_MIGRATE_PRIOR` and `AUTH_MOVE_IMAGE_SERVICE`; `--print-plan` renders the chart with and without the pin and needs no cluster). Its three legs are a fresh install, an upgrade from a superuser-owned database one migration behind with `owner-move` and the last migration run as the login, and the rollback with an ACL snapshot compared before the move and after the restore. The database there is auth-only; the ops-table privileges are proved by the Compose proof.

**Rollback** is the Secret back to the old DSN, `auth-migrate owner-move -from <login> -to <old owner> -restore -apply` **and** `authService.migrate.ownerRole` empty again (the objects are the old owner's once more, so a pin that still named the migration login would refuse them). The reverse run is not optional: on the old login a `REVOKE` reaches only the rows that login granted, so a later narrowing would leave the rows the migration login granted.

**A change that widens the ops-schema privileges of the runtime login** (a new column in `PublicReadColumns` or in a write grant) states in its PR body to run `auth-migrate owner-move -grants-only` once with the old owner's DSN before the roll. The `auth-migrate owner-move -grants-only` step is a **required roll input** for every such widening, run first as a dry run and then with `-apply`. A roll that forgets it fails closed: `auth-migrate` (Apply and the grants pass) checks, after the schema owner pin and before its first public `GRANT`, that the migration login holds `WITH GRANT OPTION` on every privilege the switches turn on. On a gap it refuses with `ErrMigratorGrantOptionMissing`, lists each missing `<PRIVILEGE> (<column>) ON public.<table>`, names the table owner and the migration login, and names the `owner-move -grants-only` verb. Nothing is granted. An absent table or column is deferred as before. The posture check stays behind it as the backstop.

**The login holds `REFERENCES`, without grant option, on each ops table of that set.** PostgreSQL refuses a table-level `REVOKE ALL` from a role that holds no table-level privilege on the table, and the grants pass begins each ops table with that statement. `REFERENCES` lets this login create a foreign key to those tables from a table of its own, and nothing else. No auth migration may add such a key without a ruling; a test fails on a `REFERENCES` clause that names another schema.

**`auth-migrate restore-fence apply` and `restore-fence export` stay on the owner login.** `apply` writes the legacy ops tables and `export` reads them; the migration login is given neither. Run by hand with the old owner's DSN. `apply` as the migration login stops before any write and names the missing privilege; `export` is one read-only transaction and writes nothing, but the migration login holds no read privilege on most of those columns. The other verbs (`keys`, `sessions`, `workloads`, `workload-assertion-key-*`, `platform-role-bootstrap`, `platform-owner-grant`, `platform-owner-revoke`, `restore-fence init` and `status`) touch the auth schema only and run on the migration login.

## Kubernetes (Helm)

The chart section is `authService`, default **off**. One value turns it on and
moves auth routes to it: `authService.phase`. Nothing is rendered at phase 0 (the
default); the default render of the chart is byte-identical to a chart without it.

### Rollout phases

`authService.phase` is a whole number. Each phase renders an exact set of flags
(the golden tests in `deploy/helm/dev-health/auth_phase_test.go` pin it), and
rollback is the phase minus 1. go-api renders only at phase 4: it
always runs users-owned, so `goApi.enabled=true` with phase 0 to 3 fails at
`helm template` and names phase 4 with `authService.usersOwnedStage: owned`.
Phases 1 to 3 render with go-api off.

| Phase | Meaning | What the chart renders |
| --- | --- | --- |
| 0 | No auth-service | No auth-service, no `AUTH_PROXY_*`. go-api is refused. |
| 1 | auth-service dark | auth-service, its migrate and grants Jobs and policies; `AUTH_DATABASE_SCHEMA` on query-api and the River hooks. No route reaches the service. go-api is refused. |
| 2 | Sessions | Phase 1 plus `AUTH_PROXY_SESSIONS` on query-api, the migrate Job and the River hooks and the session keys on auth-service. Needs the session readers, the successor key and the rate-limit store. go-api is refused. |
| 3 | Login and social sign-in | Phase 2 plus, on auth-service, `AUTH_LOGIN_LOCKOUT_KEY` (`authService.sessionKeys.loginLockout`) and the six optional `SOCIAL_<PROVIDER>_CLIENT_ID` / `_CLIENT_SECRET` keys (`authService.social.secretName`). Two stages, `authService.loginStage` (`authService` first, then `goApi`); with go-api refused here they render the same. go-api is refused. |
| 4 | Users owned | Phase 3 plus go-api with `AUTH_DATABASE_SCHEMA`, `AUTH_PROXY_URL`, `AUTH_SESSION_ISSUE_CREDENTIAL=workload` and every `AUTH_PROXY_*` flag as `"true"` or `"false"` (an env entry beats `goApi.envFrom`): `AUTH_PROXY_SESSIONS`, `AUTH_PROXY_LOCAL_LOGIN`, `AUTH_PROXY_SOCIAL` and `AUTH_PROXY_CREDENTIALS` on; `AUTH_USERS_OWNED` (go-api, auth-service, the migrate, grants and backfill Jobs); the auth-service API port open to go-api only. Needs `authService.usersOwnedStage`: `goApi` (go-api only) first, then `owned` (everything else), with the barrier script between them ([runbook](../../operate/runbooks/auth-users-owned-flip-and-rollback.md)). |
| 5 | Orgs owned | **Cancelled.** Refused at render. `AUTH_ORGS_OWNED` is removed. |

Phase 4 means that auth-service owns the user write path and writes `public.users` in the same
transaction. `public.users` is the authoritative user record. `auth.users` holds the auth-only data
(credentials, password state, lockout state) and is a copy of any shared column. Phase 4 renders.

Phase 5 is cancelled. `public.organizations` and `public.memberships` are the authority, and the `auth`
copies are never a decision input. Do not set phase 5 or `AUTH_ORGS_OWNED`: both are unsupported, and the chart
refuses phase 5 and `AUTH_ORGS_OWNED` (in any `extraEnv` list) at render.
The credential routes move with users owned, not with login. go-api always acts as if users are owned: it does not start unless
`AUTH_PROXY_SESSIONS`, `AUTH_PROXY_LOCAL_LOGIN` and `AUTH_PROXY_CREDENTIALS` are
on, and it ignores any `AUTH_USERS_OWNED` value but `true` (unset, empty, `false` or
garbage) with one WARN line per process (the value class and length, never the value) and one
`auth_users_owned_ignored_total` count. auth-service mounts the
credential routes from phase 2 and serves them: it always owns users, ignores any
`AUTH_USERS_OWNED` value but `true` (unset, empty, `false` or garbage) with one WARN line and
one `auth_users_owned_ignored_total` count, never refuses to start for it, and has
no users readiness check and no 503 credentials stub.

Before each upgrade that turns on a forwarded route, the running auth-service
release must already mount that route and answer 503 with `Retry-After` until it
serves it. One `helm upgrade` rolls go-api and auth-service together, so for a
short time go-api pods that forward a route meet auth-service pods of the
previous revision; a rollback has the mirror window. With such a release those
pods answer 503 and `Retry-After` (a retryable answer that writes nothing);
without it they answer 404. The commit floor of the running auth-service image:

- before phase 1 to 2 and before the rollback from phase 2 to 1 (refresh and
  logout are forwarded): at or after ca70438e;
- before phase 2 to 3 (local login is forwarded): at or after c4d3aa6d;
- before phase 3 to 4 (the credential routes are forwarded) and before the
  rollback from phase 4 to 3: at or after 676930d8, which c4d3aa6d includes.

Sign-in answers 503 during the move from phase 1 to 2 and back, until the
auth-service and go-api pods run the same phase.

Phase 3 is two rolls (`authService.loginStage`). One upgrade that turned both halves on made go-api forward
login while the old auth-service pods, which have no login route, still answered `503` (a rehearsal on k3s measured 11 to
24 seconds of failed sign-in per flip). So the stage value splits it, and the chart refuses phase 3 without it
(`authService.loginStage` is `authService` first, then `goApi`), refuses a bad value, and refuses it at any phase other
than 3:

1. Stage `authService`: set `authService.phase: 3`, `authService.loginStage: authService`, and the two Secret names
   (`authService.sessionKeys.loginLockout.secretName`, `authService.social.secretName`). Only auth-service changes: it
   gets `AUTH_LOGIN_LOCKOUT_KEY` and the `SOCIAL_*` client env and mounts the login route. go-api keeps
   `AUTH_PROXY_LOCAL_LOGIN` and `AUTH_PROXY_SOCIAL` false and logs in locally. Wait until every auth-service pod is Ready
   (`kubectl rollout status deploy/<release>-auth-service`); the old pods are gone by then.
2. Stage `goApi`: change `authService.loginStage` to `goApi`. Only go-api changes: it forwards login and social, and
   every auth-service pod already serves them.

Rollback goes in the reverse order. Stage `goApi` to stage `authService` first (go-api logs in locally again), wait until
the go-api pods are Ready, then phase 2 with no stage and the two Secret names removed (auth-service drops the login
route last). The step from phase 3 to phase 4 drops the value too (the phase 4 release carries no `loginStage`; both login
flags are on at phase 4). A release that returns from phase 4 to phase 3 (the users flip-back) sets
`authService.loginStage: goApi`, which keeps go-api forwarding login.

The chart cannot read the running image, so check it before the upgrade.

A go-api image without local users writes has no flip-back: roll it back by
reverting the go-api image. Rolling back phase 4 is not one `helm upgrade`. The order is: stage `goApi` (D1), the barrier script
`down-auth`, then phase 3 (D2), then a later narrowing release (D3). Follow the steps in
[the users-owned flip and rollback runbook](../../operate/runbooks/auth-users-owned-flip-and-rollback.md#rollback-owned-to-phase-3).
D1 and D2 defer the grant narrowing: the auth runtime role keeps its users-owned grants until D3, after no
owned auth-service pod is left. The grants ratchet still refuses a narrowing without an acknowledgement; the digest is
the 16 hex characters it prints when it refuses (not a secret), and the
[flip-back grants runbook](../../operate/runbooks/auth-users-flip-back-grants.md) says how to read it. The key renders as
`-ack-grant-narrowing=<digest>` on the auth-migrate and auth-grants Jobs only while it is set; clear it in the next
deploy change.

The chart refuses the keys the phase replaces, whatever their value:
`goApi.authProxy.*`, `authService.enabled`, `authService.usersOwned` and
`authService.orgsOwned`. The choices that are not steps of the ladder stay small
named keys: `authService.accessToken.class` (empty or `eddsa`; the retired `hs256_compat` does not start;
phase 2 or more; `eddsa` needs `authService.accessToken.issuerURL`, which the
chart renders for auth-service and for go-api's verifier),
`authService.socialLinkRoutes` (phase 2 or more) and `authService.sso.oidc` /
`saml` (refused while the chart does not render auth-service's SSO settings).
`authService.extraEnv` refuses every env name the chart renders for
auth-service, in any case, so no entry can shadow a Secret reference, and it
refuses a literal `value` under any secret-like name (`*_SECRET`, `*_PASSWORD`,
`*_TOKEN`, `*_KEY`, `*_DSN`, `*_CREDENTIALS`); such a name comes only by
`valueFrom.secretKeyRef`. `goApi.extraEnv` follows the same two rules for the
names the chart renders for go-api.

The issuer's two public documents are routed by one `ingress.hosts` entry: host `H`, paths
`/.well-known/openid-configuration` and `/.well-known/jwks.json`, both `pathType: Exact`, `service: auth-service`.
The chart refuses any other path, path type or service on that host, a `pythonAllowList` on it, and a render whose
`authService.accessToken.issuerURL` is not `https://H` (pods fetch `issuer + /.well-known/...`, redirects refused).
While such a host exists, the auth-service NetworkPolicy also admits the ingress controller
(`networkPolicy.ingressControllerNamespace`, `authService.networkPolicy.ingressControllerPodLabels`) on the API port
only; without it no rule for the controller renders.

The chart creates **no Secret** for it. Create these in the release namespace
first and reference them by name:

| Value | Secret content |
| --- | --- |
| `authService.database.secretName` / `secretKey` | The **runtime** login's DSN (key default `AUTH_DATABASE_URI`). |
| `authService.migrate.secretName` / `secretKey` | The **migration** login's DSN (default `AUTH_MIGRATION_DATABASE_URI`). Only the migration Job sees it. The two must be distinct. |
| `authService.signingKey.secretName` / `secretKey` | The Ed25519 PKCS#8 PEM (key default `signing-key.pem`). |
| `authService.signingKey.keyId` | The JWKS `kid` (required). |

What the chart renders: a `Deployment` (non-root, read-only root filesystem,
no service-account token, probes on the **operator** port), a `Service` on the
API port, an `auth-migrate` `Job` as a `pre-install,pre-upgrade` Helm hook that
the service never starts, and `NetworkPolicy` objects. Only the Job is a hook; the
policies are ordinary release resources, so `helm uninstall` removes them (a hook
object would be leaked or deleted before the Job it protects).

**The signing-key handling is deliberate.** A Kubernetes Secret cannot be
mounted for the service directly, for three reasons, each executed in CI
(`ci/check_auth_k8s.sh`, job `auth-k8s-proof`): every file in a Secret volume is
a **symlink** and the key custody check refuses symlinks (`O_NOFOLLOW`), whatever
the mode; as a regular file (a `subPath` mount) a `0400` key is root-owned and
unreadable by uid 65532; and setting `fsGroup` raises it to `0440`, which the
check rejects. The
chart therefore mounts the Secret `0440` for an init container
(`stage-signing-key`, uid 65532, all capabilities dropped, read-only root) that
installs a copy at `0400`, owned by 65532, into a memory-backed `emptyDir`; only
that copy reaches the service container, read-only. The key therefore exists in
two places in the pod (the Secret volume and the tmpfs copy). This is accepted:
a Secret mount cannot be given the owner and mode the custody check requires,
and the copy never reaches disk. The design is proven on a real cluster by `auth-k8s-proof`
(kind): the staged file is mode `400`, uid 65532, and four direct-mount variants (two
Secret-volume symlinks, two regular-file `subPath` mounts) fail closed with the reasons
above.

**The network boundary.** A `NetworkPolicy` is enforced only by a cluster network plugin that implements it; the objects below do nothing on a cluster without one. `authService.networkPolicy` renders whenever the
service is enabled, independent of the release-wide `networkPolicy.enabled`
(set `authService.networkPolicy.enabled=false` only if another layer enforces
the boundary). Ingress is empty unless you list consumers (`allowedFrom`, API
port) or scrapers (`metricsFrom`, operator port). Egress is DNS plus
`egress.database.to`, which is **required** (an empty list would silently cut
the service off); `egress.keyCustody.to` is empty because custody is a
file. When the release-wide policy is on, the auth pods are excluded from it.

Rollback from phase 1 is phase 0; nothing depends on the service. After the sessions flip (phase 2), use the [flip and rollback runbook](../../operate/runbooks/auth-sessions-flip-and-rollback.md).

## Verified against

- `compose.yml`: services `auth-keys-init`, `auth-provision`, `auth-migrate`, `auth-service`, network `auth_plane`.
- `ci/check_auth_compose.sh` and the `go-auth-compose-proof` job of `.github/workflows/go.yml`.
- `deploy/helm/dev-health/values.yaml` (`authService`) and the two templates.
- `deploy/helm/dev-health/auth_service_test.go` and `hook_references_test.go`: the rendered shape, including the staged key and the hook-reference class check.
