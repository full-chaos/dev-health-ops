---
page_id: ref-auth-entitlement-boundary
summary: Where entitlement ends and authorization begins - the two gates, why no entitlement travels in a token or a decision, and that each service checks its product feature with licensing.OrgHasFeature.
content_type: reference
owner: engineering
source_of_truth:
  - docs/contribute/architecture/auth-control-plane-adrs.md
  - internal/auth/decisioncache/cache.go
  - internal/api/licensing/orgfeature.go
  - contracts/auth/v1/endpoint-profile.schema.json
  - contracts/auth/v1/jsonschema/authorization_decision.v1.schema.json
applicability: current
lifecycle: active
---

# Entitlement boundary reference

Authorization answers "may this principal take this action on this resource". Entitlement answers "does this organization's plan include this product feature". They are two gates. Both must pass, and neither grants what the other grants.
{: .fc-page-lede }

The rules below come from ACP-ADR-07 in the [Auth Control Plane ADRs](../../contribute/architecture/auth-control-plane-adrs.md). The ADR is superseded: the two gates stay, and the entitlement gate is per service.

!!! note "ACP-ADR-07 is superseded"
    On 2026-12-09 the owner decided that entitlements are enforced per service by `licensing.OrgHasFeature`. The authorization decision does not check entitlement, and there is no entitlement adapter in the auth service. The `auth.entitlement_snapshots` table is dormant and nothing reads or writes it.

## Rules

| Rule | Meaning |
| --- | --- |
| Billing and licensing are the authority | The control plane holds no second copy of an organization's plan. |
| Entitlement is an input, never a claim | A decision carries no entitlement. An access token may not carry an entitlement. The deleted envelope's `tier` and `licensed_features` are gone with its claim schema. |
| Two independent gates | A paid entitlement grants no action. A role grants no product. `agent_context_runtime` stays a product entitlement, independent of ACR credential scope and of a repository grant. `ask_dev` (the in-app chat) is a separate product entitlement: neither grants the other. |
| Fail closed | A licensing read error denies the gated action. The community tier is the model of "closed": a defined minimum, not a denial of service. |

## What a client does today

A resource service that gates a product feature must pass two gates (G-6):

1. It asks the decision point for the action. See [decision clients](decision-clients.md).
2. It checks the feature with its own licensing code. In go-api this is `licensing.OrgHasFeature` (`internal/api/licensing/orgfeature.go`): an `org_licenses` row decides first, by its tier and its `features_override`; with no row, `organizations.tier` decides; an unknown tier or an invalid organization id denies. A database error is returned and the caller denies.

A deny from the first gate is final. An allow from it does not mean the feature is licensed, and a licensed feature does not mean the action is allowed.

## Status

| Part | State |
| --- | --- |
| Per-service product gate | `licensing.OrgHasFeature` in each service. This is the only entitlement enforcement. |
| Entitlement adapter and entitlement-derived obligation | Not built. ACP-ADR-07 is superseded. The decision schema defines no entitlement obligation. |
| Entitlement revision in the decision cache key | The key type has the field. It is always 0 because no entitlement aggregate exists. |
| `entitlement_requirement` of an endpoint profile | The field exists in the profile schema. No row of the go-api, query-api or auth-service profiles has a value. See [endpoint profiles](endpoint-profiles.md#absent-versus-null). |
| Entitlement in tokens | None. The query-api principal envelope carried `tier` and `licensed_features`; its class and claim schema are deleted. |
