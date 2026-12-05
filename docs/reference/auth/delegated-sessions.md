---
page_id: ref-auth-delegated-sessions
summary: How auth-service starts and ends a delegated session, what its tokens carry, which routes its bearer reaches, and how it ends.
content_type: reference
owner: engineering
source_of_truth:
  - internal/auth/authapi/delegated.go
  - internal/auth/authapi/routes.go
  - internal/auth/session/delegation.go
  - internal/auth/delegationend/delegationend.go
  - contracts/auth/v1/endpoint-profiles.auth-service.json
applicability: current
lifecycle: active
---

# Delegated sessions

A delegated session lets a platform administrator act as an organization
member. It is one row of `auth.sessions`: `principal_id` is the target, and
`actor_principal_id` is the real actor. go-api calls these routes for its admin
impersonation while `AUTH_PROXY_IMPERSONATION` is on (see [go-api's
impersonation](#go-apis-impersonation)); with it off no caller uses them.

## Start

`POST /internal/v1/sessions/delegated` takes the session issuer credential or
the go-api workload token. The body is exactly `base_session_id`,
`target_principal_id`, `organization_id` and `reason`. It names no actor: the
actor is the principal of the base session.

The answer is `201` with exactly these members:

| Member | Value |
| --- | --- |
| `session` | `session.v1`, with its `delegation` object |
| `access_token` | The token of the target, for go-api and query-api |
| `session_access_token` | The token of audience `auth-service`, under the eddsa class only |
| `token_type` | `bearer` |
| `expires_in` | `exp - iat` of the tokens |

There is no refresh member, as the session has no refresh credential. If a mint
fails after the row commits, the route ends the row and answers `503`.

A refusal uses the existing reason codes. The exact cause is only in the log.

| Refusal | Answer |
| --- | --- |
| Ownership, authority, target, membership, role, organization, nesting | `403 not_entitled` |
| The base session is not live | `401 session_revoked` |
| A bad body or reason | `400 malformed` |
| A busy row or a store failure | `503 store_unavailable` |

## End

`POST /internal/v1/sessions/delegated/end` takes the same callers and a body of
exactly `session_id`. It answers `204`, and the base session stays live. A plain
session is `404 session_not_found`, and nothing changes.

## Life

A delegated session ends at the first of 15 minutes, the base session's
effective expiry and the actor's role assignment. An actor has one unrevoked
delegated session: a new start ends the prior one.

A delegated session also ends with its base session, with the target's own
session ends, and when the actor loses the role.

An actor disabled through a go-api write is not a session end path of
auth-service. Their delegated session stays live until its `expires_at`, so the
bound is 15 minutes. A new start is refused at once.

## go-api's record

A start also writes go-api's record in its transaction: one row of
`public.impersonation_sessions` with the session's id, times, actor, target,
organization and the target's role, and one `impersonation_start` row of
`public.audit_logs`. It also ends the actor's open go-api rows, each with an
`impersonation_stop` row, as go-api's own start ends them.

Every end of a delegated session ends the public row in its transaction and
writes one `impersonation_stop` row, a cascade too, except a key compromise. A
row go-api already ended writes no second one. The audit row has the actor in
the target's organization, with resource `session` and the target's id.

A key compromise (`auth-migrate keys`) runs as the migration login, which holds
no write on go-api's tables, and a security end must not fail. It ends the
session and leaves the public row: the row stays open to its `expires_at`, at
most 15 minutes, and writes no `impersonation_stop` row. Until then the actor's
acr mint refuses. The `auth.session.delegation_ended` row holds the end.

The runtime role holds `UPDATE (ended_at)` and `SELECT (id)` on the table, so
a security end works whatever the platform roles switch says. auth-service
always owns users, so `auth-migrate` always grants the `INSERT` and the read of
`target_user_id` and `target_org_id`.

### Rollback

Before `AUTH_PLATFORM_ROLES_OWNED` goes off, end the live delegated sessions:
their tokens stay valid to `expires_at`, and Start refuses from then on. This is for live tokens only. A row left open still ends on every
end path, because its end follows no switch.

## Tokens

`exp` is the earlier of the token lifetime and the session's `expires_at`. The
access token and the session-route token carry
`act: {"sub": <actor principal>}`. A plain grant carries neither claim.

## What the bearer reaches

`authenticateWith` reads the session row, not a claim. On a delegated row only
`GET /v1/sessions/current` and `POST /v1/sessions/revoke` pass. Any other route
it gates answers `403`, and a later caller of it is denied by default. The
`delegated_bearer` field of the endpoint profile holds the same list.

At go-api the token's actor (`act.sub`) is the caller's `ImpersonatedBy`. The Guard refuses the
bearer `403` on every row whose `delegated_bearer` is not `allowed`: no route
under `/api/v1/admin` and no write admits it (see the endpoint profiles). At
query-api the caller is `Delegated`: every GraphQL operation but a query is
refused, and `/query/proof-write` refuses it. Ask Dev reads the session's
actor, so a delegated session is impersonating.

A switch of organization from a delegated session is refused `403 not_entitled`,
as it would mint the target a full session with a refresh credential.

## Permitted actions

The row stores the actions the session may use. The set is the delegable actions
of the target's organization role. When the actor holds `platform_owner` at
start, it is the role's full action set. The target role is an organization role,
so no platform action enters.

## go-api's impersonation

With `AUTH_PROXY_IMPERSONATION=true` (chart value
`goApi.authProxy.impersonation`, refused below `authService.phase` 2), go-api's
`POST /api/v1/admin/impersonate` checks the target as before and then starts a
delegated session of the caller's own session (reason `admin_impersonation`).
The answer is `200` with exactly these members:

| Member | Value |
| --- | --- |
| `status` | `active` |
| `target_user` | `id`, `email`, `org_id`, `role` |
| `expires_at` | The session's end, at most 15 minutes after the start |
| `access_token` | The target's token from the start above |
| `token_type` | `bearer` |
| `expires_in` | As in the start above |
| `session_access_token` | Under the eddsa class only |

There is no refresh: the session lasts at most 15 minutes, not the
`IMPERSONATION_TTL_MINUTES` (default 60) of a go-api impersonation row.

| Refusal | Answer |
| --- | --- |
| The caller's token carries no auth-service session | `409` "Impersonation needs an authentication-service session; sign in again" |
| auth-service refuses, fails or is down | `503`, and nothing changes in go-api |
| `AUTH_PROXY_SESSIONS` off (go-api logs one ERROR line and sets `devhealth_api_auth_proxy_impersonation_config_invalid`) | `503` |

`POST /api/v1/admin/impersonate/stop` ends the caller's open delegated session
at auth-service and answers `200` with `status` `stopped`; with no open session
it answers `400` "No active impersonation session" as before. Stop needs the
administrator's own session: the delegated bearer is refused on every
`/api/v1/admin` route. go-api refuses an impersonation caller's write, and its
request to a platform wrap, fail-closed on PDP-enforced rows (outcome
`impersonation_refused`). On a platform row the PDP is first asked the row's
role question, as the legacy platform wrap asks it before the session: a
caller the PDP denies gets the legacy deny (outcome `deny`), and an allow or
no verdict is still the session refusal. On an organization write row a
caller with no `admin.impersonate` (no session context) is first asked the
question it is asked with no row, with the same result. Its read keeps the legacy answer
(unjudged `impersonation`). The stop route is exempt and is decided by the PDP with the
administrator's own bearer.
With the web change below live, the Superadmin UI is refused in every tab while
a delegated token is live.

Do not turn the switch on before the web change that swaps the browser session
to the delegated token at start and restores it at stop is live.

## Metric

`auth.session.delegations{outcome}` counts `started` and `refused`. It has no
`ended` outcome: a cascade ends a delegated session in
`internal/auth/delegationend`, which has no meter, and a partial count would
mislead. The `auth.session.delegation_ended` audit row is the record of an end.
