---
page_id: op-rb-auth-users-owned-flip
summary: Roll phase 4 (users owned, the only users state) with one upgrade, seed and check the users with the backfill and reconcile Jobs, and roll back by reverting the images.
content_type: runbook
owner: platform-operations
applicability: current
lifecycle: active
---

# Auth users-owned flip and rollback

Phase 4 moves ownership of users from go-api to auth-service. Phase 4 alone means users owned: the chart has no stage for it, and `authService.usersOwnedStage` is a retired no-op (`owned` or empty; any other value fails the render). The images below have no local users writes, so no go-api pod writes `public.users` while auth-service owns users.

## go-api without local users writes

From the go-api image that removes the local users writes, go-api always acts as if auth-service owns users:

- go-api reads `AUTH_USERS_OWNED` only to check it. `true` (any case) is accepted and logs nothing. Any other value (unset, empty, `false`, or a value that is not a bool) is ignored with one WARN line per process (`AUTH_USERS_OWNED ignored: users are owned`, with the name, a `value_class` of `unset`, `empty`, `false` or `invalid`, and the value length; never the value) and one tick of the counter `auth_users_owned_ignored_total{value_class}`; go-api starts and acts as owned.
- go-api does not start unless `AUTH_PROXY_SESSIONS`, `AUTH_PROXY_LOCAL_LOGIN` and `AUTH_PROXY_CREDENTIALS` are on. The start error names all three and the ones that are off.
- go-api has no local users writes, so there is no flip-back for go-api: this go-api never serves the credential routes or the admin users writes itself.
- To roll back go-api, revert the go-api image to the previous image.

## auth-service and auth-migrate without the switch

From the image that removes the not-owned branches of auth-service and `auth-migrate` (one build, one roll of both), they always act as if auth-service owns users:

- auth-service and `auth-migrate` (the migrate Job and the grants Job) read `AUTH_USERS_OWNED` once at start, only to check it. `true` is accepted and logs nothing. Any other value (unset, empty, `false`, or a value that is not a bool) is ignored with one WARN line per process (`AUTH_USERS_OWNED ignored: users are owned`, with the name, a `value_class` of `unset`, `empty`, `false` or `invalid`, and the value length; never the value); auth-service also ticks the counter `auth_users_owned_ignored_total{value_class}` once, `auth-migrate` writes the WARN only (it has no metrics provider); the process acts as owned and never refuses to start.
- auth-service always serves the credential routes and the user-admin routes. It has no users readiness check and no `503` credentials stub.
- `auth-migrate` and the grants pass always apply the users-owned grants. With the chart rendering `AUTH_USERS_OWNED=true`, the grant set does not change.
- From the image that makes the grant set fixed, `auth-migrate` has no `-defer-narrowing` flag and the chart has no `authService.migrate.narrowAfterFlipBack`: no release defers a narrowing.
- There is no flip-back for auth-service: setting the switch off changes nothing. To roll back auth-service and `auth-migrate`, revert both images together and roll.

## Rules

- Read the cluster only with `kubectl get ... -o jsonpath`, through `deploy/scripts/auth-users-owned-barrier.sh`, and with `kubectl logs` of the Jobs a step names. Every kubectl call has `--request-timeout=30s`. Never run `kubectl exec`, `kubectl get secret` or an env dump.
- **The admin users scan fails closed, and what it cannot see.** In all three modes (up-go-api, up-owned and down-auth) the barrier reads the pods, Jobs and CronJobs of the whole namespace (not only this release), every container, init container and ephemeral container, command and args together. Outside the trusted server containers below, a container STOPs the barrier, naming the kind, the object and the container, when its command or args: mentions dho at all; run a shell with -c (sh, bash, ash, dash, zsh or ksh with a flag that holds c, such as `-c` or `-ec`); hold `$(`, a backtick, `${` or `eval`; or hold both the words `admin` and `users` (so any users subcommand is refused, `dho admin users list` too). A row that does not split cleanly (an argument with `|` or the scan's own separators) STOPs as well. A false STOP is fine: the operator clears it by hand (finish or delete the Job, or read the container and decide), then runs the barrier again. A known false STOP can instead go in a reviewed allowlist file, `BARRIER_ALLOWLIST=<file>` (the example set is `deploy/scripts/auth-users-owned-barrier.allowlist-d6710.txt`, which holds the format): one exact entry per item (kind, owner, container, reason, image with digest, sha256 of the content), no pattern. The sha256 pins the content the reviewer read: for `malformed row`, the row bytes after its third `|`; for `shell -c`, the command and args. The example file holds `unset`, which never matches: run the barrier read-only with it, read each object that `allowlist-hash-mismatch <key> object=<name> sha256=<actual>` names, and write the hash only for the reviewed non-writer. It clears only `malformed row` of a finished Job (the Job, or a Succeeded pod of it; active 0, succeeded 1 or more, completionTime set; a finished Job cannot run again, so the hash pins its shell text instead of the scan rules) and `shell -c` of one Deployment container, and prints `cleared-by-allowlist <key> object=<name>`. It never clears a mention of dho or of users with admin, any other reason, a pod labelled go-api or auth-service, a CronJob, or a running pod whose row the scan cannot split (an argument with `|`, `@@` or `<<c>>`), and it never applies to the go-api and auth-service checks. A malformed file, a changed image, a changed content hash, a running pod of a listed Job, and an entry that matches nothing (`allowlist-unused <key>`) STOP. A server container is trusted only when its name, its image repository and its command and args equal one container of the go-api or auth-service ReplicaSet pod templates (the auth-service init container `stage-signing-key` runs `sh -ec`), or a container of the live pod template of the bundled ClickHouse StatefulSet `<fullname>-clickhouse` (`templates/clickhouse.yaml:10-12`; its init container runs `sh -c`, `:53-59`) and the pod is owned by exactly that StatefulSet. The fullname follows the chart's rule: the `FULLNAME` environment variable, else the release name when it contains `dev-health`, else `<release>-dev-health`. A container of another release in the same namespace is scanned the same way. A label never trusts anything, and a Job or a CronJob is never trusted. Limits, named: a `kubectl exec ... dho admin users create` into a running container, a server container included, is not in a pod spec, so the barrier cannot see it (do not run it during the roll), and a change to the ClickHouse StatefulSet's own template, or to a go-api or auth-service ReplicaSet template, is trusted.
- Each step below is one `helm upgrade`, one script run or one read. The exit code of a script run gates the next step: any non-zero exit means STOP and report. Do not retry in a loop.
- Phase 4 is the only state of users. `authService.usersOwnedStage` is a retired no-op: `owned` (or no key) is accepted at every phase, any other value fails the render. Remove the key from the values files. No `--set` is needed for it.
- The release needs `goApi.enabled=true`. An older chart that still has `narrowAfterFlipBack` refuses it at every phase from 4.
- **A low-traffic window and a status notice.** Run the roll in a low-traffic window. Before it, publish a status notice that registration, e-mail verification and password operations can fail with `503` and a retry hint while the pods hand over.
- **The roll window.** While the go-api and auth-service pods hand over, expect up to 60 seconds of `503` with `Retry-After: 1` on the credential routes (`/api/v1/auth/verify`, `/api/v1/auth/resend-verification`, `/api/v1/auth/forgot-password`, `/api/v1/auth/reset-password`, `/api/v1/auth/change-password` and `/api/v1/auth/register`). Login and refresh are not affected: go-api forwards `POST /api/v1/auth/login` and `POST /api/v1/auth/refresh` to auth-service (`internal/apiservice/authproxy.go`), and auth-service serves them in every phase.
- **The org provisioning switch.** With phase 4 and `goApi.authProxy.orgProvisioning` off, go-api still writes member removals, role changes, invites and joins to the public tables only, so `auth.memberships` drifts. Set the switch in the same roll as phase 4, and only when all of these hold: the membership route changes are merged and in the rolled images, auth-service has `AUTH_MEMBERSHIP_ROUTES=true`, and go-api presents its workload token to these routes (`AUTH_PROVISIONING_CREDENTIAL=workload`; auth-service refuses the `svc_authsess_` credential on them). The chart refuses the switch below phase 4. While the go-api pods hand over, old pods still write locally and new pods call auth-service; `users-reconcile` can print `info.membership_*` lines for that window (expected, not a STOP).
- **The sign-in join stays off in this flip.** `authService.ssoJit` renders `AUTH_SSO_JIT` on auth-service, and the render refuses `true` unless users are owned (phase 4). Do not set it in the same roll as phase 4: turn it on after the flip is checked. go-api has no SSO sign-in of its own (it forwards OIDC, OAuth and SAML sign-in to auth-service), so auth-service is the only writer.
- **Organization creates.** With the switch on, every `POST /api/v1/admin/orgs` and every onboarding `create_org` is one auth-service commit: the organization and its owner, in both schemas. If auth-service is down or refuses, the answer is `503` or the actor's `403`, and nothing is written. `dho admin orgs create` refuses while the switch is on.
- **SSO provider rows.** A provider row with auto-provisioning lists its domains in `allowed_domains`. With `AUTH_SSO_JIT` on, an empty list refuses every new account of that row.

## Roll: phase 3 to phase 4

1. Read the baseline. At phase 3, run `users-reconcile` as a Job (`authService.backfill.enabled: true`, `verb: users-reconcile`, a new `runId`) and read its log as in step 4. It must print the four zero lines.
2. **U1.** In a low-traffic window, after the status notice of the Rules, set `authService.phase: 4`, remove `authService.loginStage` (it exists only at phase 3) and `authService.usersOwnedStage`, and set `authService.backfill.enabled: true`, `verb: users-backfill`, `dryRun: false` and a new `runId`. Upgrade. go-api forwards the credential routes, auth-service owns users, and the hooks widen the grants. The auth-service pods carry the label `dev-health.io/auth-users-owned=true`. The Job runs the seed tool (`users-backfill` is insert-only, the full copy is removed): it creates the auth users that are still missing and never changes an existing auth user. A changed public row shows in the reconcile of step 4; it is not copied.
3. Wait for the go-api and auth-service rollouts to finish. Run `RELEASE=<release> NAMESPACE=<ns> deploy/scripts/auth-users-owned-barrier.sh up-go-api`. Keep the `barrier_ok ... time=` line. It passes only when the go-api Deployment is settled, no old ReplicaSet has a pod, every go-api pod (a terminating one counts) has `AUTH_USERS_OWNED=true` and `AUTH_PROXY_CREDENTIALS=true`, and the admin users scan above finds nothing. Do not run `up-owned` here: it is the check before an owned auth-service rolls, and it fails once an auth-service pod is owned. Then read that every auth-service pod is owned:

   ```bash
   kubectl get pods -n <namespace> --request-timeout=30s -l app.kubernetes.io/instance=<release>,app.kubernetes.io/component=auth-service \
     -o jsonpath='{range .items[*]}{.metadata.name}{"|"}{.metadata.labels.dev-health\.io/auth-users-owned}{"\n"}{end}'
   ```

   Every line must end in `|true`. A line that does not, or no line at all, means STOP.
4. Read the users-owned gap with the read-only reconcile Job. Upgrade once more with `authService.backfill.enabled: true`, `verb: users-reconcile` and a new `runId`. Then read its log (counts only, no values):

   ```bash
   kubectl logs -n <namespace> --request-timeout=30s -l app.kubernetes.io/instance=<release>,app.kubernetes.io/component=auth-backfill --tail=-1 \
     | grep -E '^(gated_diffs|diff\.(missing_in_auth|extra_in_auth|identity_missing))='
   ```

   Expected output, exactly these four lines:

   ```text
   gated_diffs=0
   diff.missing_in_auth=0
   diff.extra_in_auth=0
   diff.identity_missing=0
   ```

   Any other output, or no output (the Job has not finished, or the log is of an older run: check the Job's `runId` annotation), means STOP.
5. Set `authService.backfill.enabled: false` in the next change.
6. Detection net. Run `users-reconcile` as a Job: `authService.backfill.enabled: true`, `verb: users-reconcile`, a new `runId`. It reads `public.users` and the auth schema in one read-only snapshot and exits 1 on any gated difference (`password_hash_diff`, `missing_in_auth`, `email_diff`, `token_version_diff`, and the rest). Run it once before U1 as the baseline, once after U1, and again 15 minutes after U1. The baseline must be 0 and every later run must be 0. The stop rule is: any value other than 0 after a 0 baseline means STOP and write one report with the barrier time.

   Memberships: `diff.membership_inactive_in_public` is gated (an `auth.memberships` row that is not active while `public.memberships` still holds the member). The `info.membership_*` lines are printed and never gated. After the roll, go-api still removes a member with a DELETE in `public.memberships` only and changes a role in `public.memberships` only; the `auth.memberships` row stays active with the old role. So `info.membership_public_missing` grows with each go-api member removal and `info.membership_role_diff` with each go-api role change. That is expected and is not a STOP. With `goApi.authProxy.orgProvisioning` on (the line above), go-api's member writes go to auth-service and these lines do not grow from them.

   Platform roles: `diff.platform_role_disabled_superuser` is gated. It counts public superusers whose auth principal is disabled. The backfill gives such a user its assignment once, but the platform role rule ignores a disabled principal, so the user holds no platform power in the auth schema. Clear it before the platform roles flip: clear `is_superuser` in `public.users` for that user, or enable the user.

## Rollback

There is no flip back to not-owned: phase 4 is the only state of users, and the chart refuses go-api below phase 4. To roll back, revert the go-api, auth-service and `auth-migrate` images together to the previous images and roll the same values with `helm upgrade` (not `helm rollback`, which runs no auth hooks). Do not lower `authService.phase`, and do not set `authService.usersOwnedStage` to a value other than `owned`. If the grants must narrow afterwards, follow [the flip-back grants runbook](auth-users-flip-back-grants.md).

## If a barrier fails

The script prints one line per failed check on stderr. Fix the cause (a stuck old pod, a stalled rollout) and run the same script again. If the cause is a go-api pod that cannot reach `AUTH_USERS_OWNED=true`, do not run the next step. A script that cannot reach the cluster exits non-zero too: it never reads a failed call as a pass.
