---
page_id: ref-auth-workload-registry
summary: The platform workloads the auth-service registry holds, the audiences and actions each may carry, and the seed and bind verbs that write the registry, with their audit events.
content_type: reference
owner: engineering
source_of_truth:
  - contracts/auth/v1/vocabulary/workload-registry.json
  - contracts/auth/v1/vocabulary/audiences.json
  - cmd/auth-migrate/workloads.go
  - internal/auth/workload/store.go
applicability: current
lifecycle: active
---

# Workload registry

The auth-service registry holds the platform workloads that may exchange a credential for a workload token
(`workload-token.v1`). `auth-migrate workloads seed` writes the rows from
[`workload-registry.json`](https://github.com/full-chaos/dev-health-ops/blob/main/contracts/auth/v1/vocabulary/workload-registry.json).
A row names the audiences a token for that workload may carry and the catalog actions it may be narrowed to.
The exchange never widens a row: it issues a token for an audience in the row, with at most the actions in the row.
{: .fc-page-lede }

The table below is written by hand. A docs test compares it with the JSON, row by row, so it cannot drift.

## Workloads

| Workload | Owner | Audiences | Allowed actions |
| --- | --- | --- | --- |
| `api` | `platform-operations` | `auth-service` | none |
| `auth-service` | `platform-operations` | none | none |
| `acr-api` | `platform-operations` | `auth-service`, `dev-health-api` | `credentials.project` |
| `web` | `platform-operations` | `auth-service` | none |
| `query-api` | `platform-operations` | `auth-service` | none |

- The owner is the team that runs the workload and its runbooks. It is a field of the registry contract: `workload-registry.json`
  holds it, the registry loader that `auth-migrate workloads seed` reads through refuses a row that lacks it or names it with a bad shape,
  and a docs test compares this column with the JSON. The database does not store it, so `seed` does not write it and no audit event carries it.
  The component that runs each row is in the [workload audit](workload-audit.md).
- A row with no audience is a registry identity only. The exchange never resolves it: it refuses a request for any audience, and the log line
  and the counter carry the reason `no_audience`.
- Only `acr-api` has an allowed action: `credentials.project`, for the acr credential events route (`POST /internal/v1/acr/credential-events`).
  A workload token carries no action claim: the route reads the action from the live row. The action comes from `auth-migrate workloads seed -apply`.
- The registry has no worker row and no billing row. A row is added when that workload makes a credentialed call.
- Deployment bindings (trust domain, issuer, namespace, ServiceAccount) differ per environment. They are not in
  the JSON. See [bind a workload](#bind-a-workload).

## Audiences

A workload token carries only an audience whose classes include `workload_token`
([`audiences.json`](https://github.com/full-chaos/dev-health-ops/blob/main/contracts/auth/v1/vocabulary/audiences.json)).

| Audience | Services |
| --- | --- |
| `dev-health-api` | `dev-health-ops-api`, `dev-health-query-api` |
| `auth-service` | `dev-health-auth-service` |

The audience `query-api` lists no class: its only class, the effective-principal envelope, is deleted. A workload token never carries it.

## Why each workload has its own identity

The platform has no shared internal principal. Each service, or each materially distinct worker class, gets its own
workload row with exact audiences and an allowlist of actions. A shared credential would let one stolen secret act as
every service.

- A workload row grants no access to an organization. A workload token carries no `org_id`, no `sid` and no scope
  ([Credential classes](credential-classes.md)). It names one workload principal and one audience.
- A row can narrow what a token carries. It never widens it: the exchange issues an audience in the row and at most the actions in the row.
- A binding ties a row to a cluster identity (Kubernetes) or to a bootstrap file (Compose). The row alone proves nothing.
- A workload is auth-native data. It is neither a user nor an organization member, and it has no public record.
- A workload token does not replace database roles, TLS or network policy.

## Seed the registry

```sh
auth-migrate workloads seed
auth-migrate workloads seed -apply
```

Run it as the migration role (`AUTH_MIGRATION_DATABASE_URI_FILE`). The runtime role is refused.

- The dry run reads only. It prints `created`, `updated`, `unchanged` and `unlisted` counts. It writes no row.
- `seed` is idempotent. A second run with the same JSON changes nothing.
- A workload in the registry that is not in the JSON is listed as `unlisted` and left as it is. `seed` never deletes.
- Audit events: a new row writes `auth.workload.registered` (reason `principal_provisioned`). A changed audience
  list writes `auth.workload.audiences_changed`. A changed action list writes
  `auth.workload.allowed_actions_changed`. A row that is already equal writes no audit row.
- `seed` mints no credential and adds no binding.

## Bind a workload

A Kubernetes workload needs a binding: the cluster identity that the exchange maps to the row. The runbook
[Kubernetes federation](../../operate/runbooks/auth-workload-kubernetes-federation.md) gives the steps.

```sh
auth-migrate workloads bind -workload NAME -environment ENV -trust-domain DOMAIN -issuer ISSUER_URL -namespace NS -service-account SA
auth-migrate workloads bind -workload NAME -environment ENV -trust-domain DOMAIN -issuer ISSUER_URL -namespace NS -service-account SA -apply
```

- Audit event: `auth.workload.binding_added`.
- The dry run checks the arguments only. It does not read the registry.
- A binding is unique by trust domain, issuer, namespace and ServiceAccount name. A second `bind` with the same
  four values is refused (`federation tuple already bound`).
- `-uid` pins the ServiceAccount UID. Without it any UID of that name matches. With it the exchange refuses a different UID; the log line and the counter carry the reason
  `uid_mismatch`.
- `bind` refuses a workload that is not in the registry (`workload not registered`): run `seed` first.

## Where to look next

- [Kubernetes federation runbook](../../operate/runbooks/auth-workload-kubernetes-federation.md): setup and the
  troubleshooting table by reason.
- [Workload bootstrap credential runbook](../../operate/runbooks/auth-workload-bootstrap-credential.md):
  the Compose subject.
- [Web assertion key rotation runbook](../../operate/runbooks/auth-workload-assertion-key-rotation.md):
  the `web` signing key, with `workload-assertion-key-set` and `workload-assertion-key-list`.
- [Auth service configuration](configuration.md#workload-token-exchange): the `AUTH_WORKLOAD_EXCHANGE*` settings.
- [Credential classes](credential-classes.md): the `workload_token` and `workload_bootstrap_credential` classes.
