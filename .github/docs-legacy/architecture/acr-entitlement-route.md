# acr entitlement route contract

`GET /api/v1/internal/acr/entitlements/{org_id}` is served on the internal listener (`internal/apiservice/acr`). The acr entitlement client and `acr-projector purge` read it.

| Answer | Meaning |
| --- | --- |
| 200 `acr_entitlement.v1` body | The organization exists and is active. Fields: `schema_version`, `org_id`, `agent_context_runtime`, `acr_service_model`, `platform_model_fallback` (booleans). `agent_context_runtime` is the `ask_dev` decision (CHAOS-3695: "ACR = Ask Dev"; CHAOS-14806 retired the `agent_context_runtime` grant: an org that holds only that grant is closed). The field keeps its name, because acr reads it. `acr_service_model` is the effective value (`llmorgsettings.EffectiveServiceModel`): a globally disabled or invalid feature is OFF; else the org's active override; else ON for an org with a saved BYO config of any purpose; else the plan or license decision. `platform_model_fallback` opens only on an active org override (the superuser feature-overrides route). |
| 404 `{"detail":"Not found","code":"acr_organization_disabled"}` | The `organizations` row exists with `is_active` false: disabled by an admin (`PATCH /api/v1/admin/orgs/{id}`), set by the org delete before it purges, or by the org-state reconciler (on only with `AUTH_PROXY_ORG_PROVISIONING`). Read before any entitlement decision. Disabled, not gone. |
| 404 `{"detail":"Not found","code":"acr_organization_unknown"}` | `org_id` is a well-formed UUID and no `organizations` row exists (deleted or never created). |
| 404 `{"detail":"Not found"}` (no `code`) | `org_id` is not a UUID. Says nothing about deletion. |
| 503 `{"detail":"Service unavailable"}` | The store cannot be read (database outage, no store configured). |

## Bearer check

Every internal acr route (health, entitlement, org llm-config, principal access) accepts one credential: the acr-api workload token (`workload-token.v1`: EdDSA, `typ` `workload+jwt`, `aud` `dev-health-api`, issuer `AUTH_ACCESS_TOKEN_ISSUER`, `sub` equal to the principal of the workload `acr-api` in the workload registry, read from `auth.workloads` and kept for 30 s). Every other bearer, a `svc_acr_` service credential included (CHAOS-11242), is refused with the uniform 401 before any credential read; no route reads `internal_service_credentials` any more. The `svc_acr_` check that ported `api/internal/acr.py` (CHAOS-9993) is gone.

Order, on health and entitlement:

1. 429 `{"detail":"Too many authentication attempts"}`: more than 100 attempts per minute from one client address (`INTERNAL_ACR_AUTH_ATTEMPT_IP_LIMIT`). One bucket per address, shared by both routes and every org id. A rate-limit store error is 500.
2. 401 `{"detail":"Unauthorized"}`: no `Authorization: Bearer` header (the scheme is case-sensitive), a bearer that is not a workload token (a `svc_acr_` credential included), or a refused workload token. 403 `{"detail":"Forbidden"}`: a valid workload token of another workload. 503: the workload key source is unavailable.
3. The route's own answers above.

The entitlement route writes one `internal_service_credential_audits` row per answer, action `acr_entitlement_lookup`, `requested_org_id` the raw path value, `credential_id` always NULL, `principal_id` the workload subject on an accepted token. Outcomes: `missing_or_malformed_token` (every non-workload bearer), `workload_refused`, `workload_forbidden`, `organization_disabled` (the disabled 404), `organization_not_found` (the other two 404s), `entitlement_lookup_failed` (503 or 500), `success`. The health route writes none.

An audit write that fails is 503 on the entitlement route. A route with no audit store answers 503; it never serves unauthenticated. Telemetry: `devhealth_acr_internal_requests_total{route,outcome}`, `devhealth_acr_workload_accepted_total{route}`, `devhealth_acr_workload_refused_total{route,reason}`; the token is never logged.

The API database role needs INSERT on `internal_service_credential_audits` (`apiPosture`). Its SELECT and UPDATE on `internal_service_credentials` are no longer used by any route; they go with the table's retirement.

Rules for callers:

- Only the 404 with `code == "acr_organization_unknown"` may be read as "organization gone". The 404 with `code == "acr_organization_disabled"` is "organization disabled": acr refuses the organization's credentials and new issuance (acr #2073) and never purges it. Every other 404 (malformed id, unrouted path, proxy) and every 5xx or timeout is "unavailable".
- The codes are stable. Changing one is a breaking contract change for acr.
- A new answer must never reuse a code for a store failure.
- Roll order: the disabled answer goes LIVE only after an acr that reads `acr_organization_disabled` is live. An older acr reads it as "unavailable": its default check admits the credential with a WARN, its required checks (rotate, ack, the `live_orgs` revoke exchange) answer 503.

Callers: only the acr-api workload token is accepted (Bearer check above), so the readers are acr's entitlement client (`internal/entitlements/client.go`: the bearer check, rotate and ack, device approval and redemption, the browser refresh, the `live_orgs` binding, the organization revoke route) and `acr-projector purge` (`internal/contextfabric/orgpurge`, which purges only on the unknown code).

Code: `UnknownOrganizationCode` and `DisabledOrganizationCode` in `internal/apiservice/acr/handlers.go`; sentinels `ErrOrgUnknown` and `ErrOrgDisabled` in `store.go`.

## acr credentials on org disable and delete

go-api revokes every acr credential of an organization when an admin disables or deletes it (`internal/apiservice/admin/org_acr_revoke.go`), through acr's `POST /internal/v1/organization/credentials/revoke` (`acrrevoke.Client.RevokeOrganization`, the `ACR_REVOKE_*` client of the credential revoke route). acr owns every revoke write (credential row, audit row, lifecycle outbox event); go-api only names the event.

- Disable (`PATCH /api/v1/admin/orgs/{id}` with `is_active: false`, also on an already disabled organization): after the disable is stored, one revoke with reason `organization_disabled`, actor the acting admin. A failure answers 503 `Organization disabled; its acr credentials were not revoked; repeat the request.` (the disable stays stored; a repeat revokes what is left). Reactivation (`is_active: true`) restores no credential: users issue new ones.
- Delete (`DELETE /api/v1/admin/orgs/{id}` and `dho admin orgs delete`, real delete only): after the auth deprovision and before any count, PagerDuty revoke or purge, the organization is set `is_active = false`, then one revoke with reason `organization_deleted` (actor the acting admin; `operator` for the CLI). A failure stops the delete with 503 `The acr credentials of this organization were not revoked; the organization is now disabled; run the delete again. Nothing was deleted.` If the disable UPDATE itself fails, acr is not called and the 503 is `The organization could not be disabled; it is unchanged and its acr credentials were not revoked; run the delete again. Nothing was deleted.` A dry run disables and revokes nothing; an id with no organization row is not called.
- Each revoke is a loop of acr calls, a new token exchange per call (acr revokes the calling binding's credentials last), at most 64 calls (32 000 credentials). Past the bound both answers say `more remains` and a repeat continues.
- acr answers `409 organization_live` when its fresh read still sees the organization live; go-api answers the same 503, with the log decision `organization_live`.
- No `ACR_REVOKE_*` client configured (all four unset; the chart renders none of them while `goApi.acrRevoke` is off, and never a blank one): the disable and the delete go on; one ERROR line and one count of `devhealth_api_org_acr_revoke_skipped_total{event,reason="no_client"}`. acr still refuses the credentials at use through the disabled answer.
- A set but unusable `ACR_REVOKE_*` configuration (any of the four present, a blank value included, with a partial set, a blank value or a refused origin) never stops go-api's start; it is a revoke failure: the disable answers the 503 above (stored) and the delete purges nothing, with the log decision `client_config_invalid`. `dho admin orgs delete` refuses such a set as a configuration error before anything is deleted.
- The org-state reconciler's disables (`internal/apiservice/admin/orgstate_reconcile.go`) make no revoke call: the disabled answer refuses those credentials at use.

## Org LLM config route

`GET /api/v1/internal/acr/orgs/{org_id}/llm-config` is served on the internal listener, beside the entitlement route. It gives acr an org's bring-your-own (BYO) LLM config. The key stays in the ops settings store, and acr never holds `SETTINGS_ENCRYPTION_KEY`.

It checks its own bearer: the acr-api workload token only (see Bearer check above); any other bearer, a `svc_acr_` credential included, is 401 before any read. The internal-listener boundary still applies.

| Answer | Meaning |
| --- | --- |
| 200 `acr_llm_config.v1` body | `schema_version`, `org_id`, `provider`, `model`, `base_url`, `api_key` (decrypted), `version`, and `prompt_cache` (the boolean `true`, present only for an org that opted in to the Anthropic prompt cache on an `anthropic` provider; absent means off, so acr's strict decoder sees the field only where an org asked for it). `version` is the hex sha256 over the org's effective BYO source (the investigate override's rows when one is stored, else `provider`, `model`, `api_key`, `base_url`) and its `prompt_cache` row, sorted by key, each as key, `updated_at` and the sha256 of the stored value; any write, delete or value change in those rows moves it, a flip of the opt-in included, and a row outside them (a non-BYO llm row, or the default row while an override is in use) never does. `provider` is served in the writer's canonical form (stripped and lower-cased, `admin/llmsettings.go:393`). `Cache-Control: no-store`. |
| 401 `{"detail":"Unauthorized"}` | Missing bearer, a bearer that is not a workload token (a `svc_acr_` credential included), or a refused workload token. |
| 403 `{"detail":"Forbidden"}` | A valid workload token of another workload. |
| 404 `{"detail":"Not found"}` | The org id is not a UUID, the org has no BYO settings, its provider is empty, `auto`, `mock` or `none`, or the `byo_llm` gate is closed for it. Every no-config 404 carries `X-Org-Llm-Config: none`. Three of them also carry `X-Org-Llm-Config-Reason`: `byo_llm_gate_closed` when BYO settings are stored but the `byo_llm` gate is closed, `byo_no_investigate_config` (on the worker route, `byo_no_categorize_config`) when the org has a saved BYO config of another purpose only, and `byo_base_url_carries_key` when the stored `base_url` carries an api key the org stores (the served key, the default row's key or a purpose override's key; raw, escaped, hex or base64 form, up to four layers of percent-escapes), so the route never serves the url. acr refuses all three with a reason and never uses the platform model in their place; with no reason header the org has no BYO config, and acr uses the platform model only with `acr_service_model` and `platform_model_fallback`. |
| 503 `{"detail":"Service unavailable"}` | The workload key source, the settings store or the `byo_llm` gate lookup failed, or the route has no database. |
| 409 `{"detail":"Stored config unreadable"}` | A stored BYO setting could not be decrypted (wrong settings key or a corrupt row) while the gate is open. acr treats it as BYO configured but unusable and fails closed. |

The key is never logged, traced, or put in error text. Each served call writes one log line with the org id and the version, and increments `devhealth_acr_llm_config_requests_total{outcome}`.

Code: `internal/apiservice/acr/llmconfig.go`; read and decryption in `llmorgsettings.Store.OrgConfig`.

`base_url`: no provider requires one (`llmorgsettings/resolve.go` `credentialsComplete` checks only the api key), so an empty `base_url` is valid and the consumer uses the provider's public endpoint. The writer validates a non-empty `base_url` with `ValidateBaseURLChecked` (`llmorgsettings/ssrf.go:61`): no whitespace, no userinfo, `https` only, and a literal or resolved host must be public. This route serves what was stored and adds no validation, except one refusal: a `base_url` that carries an api key is never served (the marked 404 with `byo_base_url_carries_key`; the log line and the metric outcome carry the reason only, never the url or the key).

## Principal access read (CHAOS-12084)

**Mounted** (CHAOS-12128): `acr.Routes` serves it from `Deps.Access`, which go-api's `InternalRoutes` builds over its pool, the policy store and its ClickHouse connection. Its endpoint-profile row is `GET /api/v1/internal/acr/orgs/{org_id}/principals/{user_id}/access [dev-health-ops-api @internal]` (`contracts/auth/v1/endpoint-profiles.go-api.json`). The registration line landed first (CHAOS-12127) so that the row's anchor holds at a commit on `main`. Deploy order: prod `dho_api_ch` gains `GRANT SELECT ON default.repos` in the same step as the go-api image that carries the mount, or go-api's readiness check refuses the login (CHAOS-12121).

`GET /api/v1/internal/acr/orgs/{org_id}/principals/{user_id}/access[?sid=<session id>]` is served on the internal listener, beside the entitlement route. acr-api calls it on **every** protected call by a user-class credential (browser, OAuth user and native device credentials: the investigation POST, replay, status and evidence, and each call acr-mcp forwards) to re-check, live, what it may do for that user (North Star check 18: authorization is re-checked every turn, never carried as memory). Design: Linear "Ask Dev: browser calls ACR directly with an ACR OAuth credential" §3.1. The acr consumer is a separate acr item (CHAOS-12092).

Bearer: the acr-api workload token only (see Bearer check above); a `svc_acr_` credential is 401 before any read. Order: 429 (more than 6000 attempts per minute from one client address, its own bucket `internal_acr_access_attempt`, not the entitlement route's 100/minute one), 401, 403, then the answers below. The route writes no audit row and no `last_used_at` (one per acr call would put a write on the read path); every answer is logged with the org id and user id, and counted in `devhealth_acr_internal_requests_total{route="principal_access",outcome}`.

`sid` is optional. With it, the answer carries `session`; without it (a row-only credential class), `session` is absent. Any other query parameter, a second `sid`, a query string that does not decode (`sid=%zz`, a `;` separator), or a `sid` that is not a session id in its wire form (`ses_` + unpadded base64url of 16 bytes) is a 400: an undecodable pair is never read as "no sid".

| Answer | Meaning |
| --- | --- |
| 200 `acr_principal_access.v1` body | See below. |
| 400 `{"detail":"Invalid request","code":"acr_access_invalid_sid"}` | `sid` is not a session id in its wire form. |
| 400 `{"detail":"Invalid request","code":"acr_access_invalid_query"}` | A query parameter other than one `sid`, or a query string that does not decode. |
| 404 `{"detail":"Not found","code":"acr_organization_unknown"}` | `org_id` is a well-formed UUID and no `organizations` row exists. |
| 404 `{"detail":"Not found"}` (no `code`) | `org_id` or `user_id` is not a UUID. |
| 503 `{"detail":"Service unavailable","code":"acr_access_repository_allowlist_too_large"}` | The user may read more than 256 repositories by name (auth-service's read listing denies `repository_allowlist_too_large`; CHAOS-13561). acr types it as an access limitation, not a retryable outage (CHAOS-13566). The repository inventory's code `acr_access_repository_scope_over_limit` is no longer sent: no inventory is read. |
| 503 `{"detail":"Service unavailable","code":"acr_access_project_scope_over_limit"}` | With `ACR_ACCESS_PROJECT_SCOPE=true` only: the project inventory is above 100 projects (`projectinventory.Limit`). acr types it as an access limitation, not a retryable outage (CHAOS-12228). |
| 503 `{"detail":"Service unavailable"}` (no `code`) | Any read failed (Postgres, auth-service's session state read, ClickHouse), or the route has no store (go-api started without `API_DATABASE_URI`; without a ClickHouse connection the empty-org probe fails; without a session issue client the read listing fails). With `sid`, also: go-api has no session issue client (no auth-service URL or session issuer credential), or auth-service's state route answered anything but its state or `404 session_not_found` (a timeout, a redirect, a refusal, an auth-service without the route). Never a partial or stale answer; never 401. |

Body, in this key order:

```json
{
  "schema_version": "acr_principal_access.v1",
  "org_id": "<path value>",
  "user_id": "<path value>",
  "member": true,
  "impersonating": false,
  "session": {"live": true, "impersonating": false},
  "entitlements": {"ask_dev": true, "agent_context_runtime": true},
  "repository_scope": {"kind": "repos", "repos": ["acme/api", "acme/web"]}
}
```

- `member`: the `users` row is active and a `memberships` row joins the user to the org. No superuser bypass. An unknown well-formed `user_id` is `member: false` (200), not 404.
- `session.live`: decided on auth-service's own answer for `sid` (acp ruling D6559 on CHAOS-12122): auth-service's `POST /internal/v1/sessions/state` (`internal/auth/authapi/session_state.go`), read by go-api's session issue client and credential (`internal/api/sessionissue/state.go`). go-api reads no auth table on this route. The session is live when it exists, belongs to `user_id`, is bound to `org_id` (a session bound to no organization is not), is not revoked (auth-service's effective revoke: an explicit revoke, or a password change after the session was created), is not expired (auth-service's effective expiry: the absolute cap or the idle expiry, whichever is first, on auth-service's clock), carries a `token_version` pin, and that pin equals the user's current `users.token_version`. The reasons (logged as `session_reason`, never in the answer), in that order: `session_not_found`, `session_of_another_user`, `session_org_mismatch`, `session_revoked`, `session_expired`, `session_pin_missing`, `user_unknown`, `token_version_stale`. Only auth-service's `404 session_not_found` is "no such session"; every other failure of that read is a 503. The state route reads `Store.Current` alone and writes nothing (no audit row, no `last_seen_at` stamp), so the access read never extends a session's idle life. Roll order: auth-service first, then go-api.
- `impersonating`: the user holds an active `impersonation_sessions` row as the admin. The table is keyed by the user, not by session, so it is read and served on **every** call, with or without `sid`: acr denies every user-class call while it is true (design §3.1 step 3; chris decision 6 denies all Ask Dev calls while impersonating). `session.impersonating` carries the same value inside `session`.
- `entitlements`: the `ask_dev` decision, served twice: as `ask_dev` and as `agent_context_runtime` (CHAOS-14806; the retired `agent_context_runtime` grant opens nothing), from `internal/api/licensing`, the same engine as the entitlement route.
- `repository_scope` (CHAOS-13561): the repositories the **user** may read in the org, from auth-service's read listing `POST /internal/v1/principals/readable-repositories` (`internal/auth/authapi/readable_repositories.go`, read by go-api's session issue client on its workload token, `internal/api/sessionissue/readable.go`): the rule of `POST /v1/authorize:repositories` for `acr.context.read` (every organization role that holds it also holds `acr.evidence.read`; a census goes red otherwise). An org-wide reader (membership default with no grant row, or a live `*` grant) is `{"kind": "organization"}` with **no** `repos` key. A named reader is `{"kind": "repos", "repos": [...]}`, its own canonical live grant keys, sorted, at most 256; a grant on a repository that is not in the catalog is kept, and a revoked grant is dropped on the next call. No readable key, and any listing deny other than the cap (no membership, an inactive user or organization: `member` is false there), is `{"kind": "none"}`. More than 256 readable keys is refused, never truncated: 503 with `code` `acr_access_repository_allowlist_too_large` (outcome `repository_allowlist_too_large`). No repository inventory is read and no 100 limit applies. An org with **no** repository (one `LIMIT 1` probe of ClickHouse `repos FINAL`, `repoinventory.ExistsStatement`, the same well-formed-slug filter as the catalog: a repository key of 2-20 segments in at most 255 bytes, never `*`, the `internal/auth/repokey` grammar, so a GitLab path in nested groups is a repository) answers `{"kind": "none"}` for every reader, as before, and is the only org that gets `project_scope`. go-api's ClickHouse login keeps `SELECT ON default.repos` for the probe. Roll order: acr that accepts kind `organization` and the cap code (CHAOS-13566) live first, then auth-service (the listing route and its row), then go-api. The acr e2e probe `probe_ops_principal_access` (acr `scripts/e2e/compose.sh`) reads a user with no membership: that user now gets `{"kind": "none"}`, not the inventory.

- `project_scope` (CHAOS-12224; **sent only with `ACR_ACCESS_PROJECT_SCOPE=true` on go-api, default off**): the org's project inventory, `internal/projectinventory`. It is the `(provider, id)` pair of every ClickHouse `projects FINAL` row of the org with a non-empty provider and id, as stored (no lowercasing, trimming or Ops encoding; acr derives the canonical `project.v2` identity from each pair, design CHAOS-12107 v3 F6).
  - It is present only when the flag is on **and** `repository_scope.kind` is `"none"`. With repositories, or with the flag off, the answer has no `project_scope` key and is byte-identical to the answer before the field existed.
  - A non-empty inventory is `{"kind": "projects", "projects": [{"provider": "jira", "id": "10001"}, ...]}`, sorted by provider then id. An empty inventory is `{"kind": "none"}` with **no** `projects` key.
  - An inventory above 100 projects is refused, never truncated: 503 with `code` `acr_access_project_scope_over_limit` (the counter's outcome `project_scope_over_limit`, one Warn line naming the inventory and the limit). The read binds `LIMIT 101`, so an over-limit org is seen, not cut. A failed read is the code-less 503. The read is live on every call, with no cache.
  - The repository inventory over its limit had its own code, `acr_access_repository_scope_over_limit` (CHAOS-12267). Since CHAOS-13561 the read reads no repository inventory and never sends it; acr still decodes it.
  - acr turns it into the `project_only` scope only for a `*` consent grant (design D2); an explicit repository grant in a no-repo org stays `no_repository`.
  - **Roll order (strict).** acr's decoder refuses unknown fields (`DisallowUnknownFields`, acr `internal/entitlements/principal_access.go`). So the flag goes on only after an acr that accepts `project_scope` (CHAOS-12107, gates CHAOS-12228) is live everywhere; before that, every user-class call answers 503.
  - **Grant.** With the flag on, go-api's ClickHouse login must also hold `SELECT ON default.projects` (`chclickhouse.ProjectScopeGrant`; the posture is `APIPostureFor(db, true)`). The readiness check is exact both ways: the grant without the flag, or the flag without the grant, makes go-api unready. So the users.d line (and, on ClickHouse Cloud, the GRANT) moves with the flag.
    - **prod:** the ClickHouse Cloud `GRANT SELECT ON default.projects TO dho_api_ch` and the values.prod users.d line are the flip's roll step (the CHAOS-12171 pattern). They move with the flag, after an acr that accepts `project_scope` (CHAOS-12228) is live everywhere.

There is no cache on either side: every call reads every source. acr must not cache the answer across calls.

The answers are written with the JSONResponse writer (`policy.WriteJSON`): the route is Go-only, with no FastAPI ancestor and so no response-model entry.

Code: `internal/apiservice/acr/access.go` (handler, body, registration), `access_store.go` (reads), `handlers.go` (`Routes` mounts it), `internal/apiservice/service.go` (`InternalRoutes` wiring), `internal/repoinventory`, `internal/projectinventory`, `internal/apiservice/acr_project_scope.go` (the flag). Tests: `access_test.go` (each field, each refusal, each read failure, no cache), `access_integration_test.go` (real Postgres and auth schema; the session read through auth-service's real state route over HTTP, mounted by `authapi.CompatRoutes` from the embedded endpoint-profile row with the real service credential check: organization binding, no organization, password change, absolute and idle expiry, an auth-service without the route; ClickHouse inventory equal to the catalog; p50/p95 receipt), `user_tokens_refused_test.go` (every user-token class 401 before any read), `workloadauth_test.go` (the workload token on every route), `internal/apiservice/internal_listener_test.go` (no writer violation on any answer through the server wrapper), `internal/apiservice/internal_access_integration_test.go` (the mounted read over real Postgres and a ClickHouse login granted exactly `APIPosture`; 503 on a login without the repos grant).
