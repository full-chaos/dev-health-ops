---
page_id: ref-config-flags
summary: Current feature keys, defaults, prerequisites, runtime owners, fallback behavior, and public availability.
content_type: configuration-reference
owner: platform-product
source_of_truth:
  - current feature registry and product navigation
  - internal/api/licensing/registry.go
  - internal/pgmigrate/baseline/head.json
  - deploy/go-workers/deployment.json
applicability: current
lifecycle: active
---

# Feature flags and availability

Feature documentation must distinguish product availability, organization entitlement, deployment readiness, and migration route ownership. A route or binary existing in source does not by itself make a customer workflow available.
{: .fc-page-lede }

## Required reference fields

For each supported feature, generate or verify:

- stable key and current label;
- owner and affected route, provider, job, or service;
- global default;
- license-tier or organization override behavior;
- required source, role, secret, schema, worker, or deployment capability;
- behavior when disabled;
- cleanup actions that remain available while disabled;
- review, rollout, and retirement trigger.

## Canonical incident ingestion

`canonical_incident_ingestion` is enabled by default for every license tier. The global feature decision remains a kill switch, and an organization may carry an explicit false override.

When disabled, the system blocks new canonical incident webhook enqueue, processing, and writes. Status, inspection, disconnect, credential deletion, binding revocation, and secret cleanup remain available so operators can recover safely.

A disabled decision stops incident data only. When a sync configuration has an incident dataset turned on beside other datasets, for example Jira or GitLab incidents beside work items or commits, a scheduled sync, "Sync now", and a backfill plan the other datasets and leave the incident dataset out: no unit is created for it and nothing is fetched for it. The sync run then lists only the datasets that ran; it does not show a separate "skipped" entry for the incident dataset, so incident data stays at its last synced state. Each time the scheduler plans such a sync it increments `sync_plan_gate_total{provider="<provider>",dataset="<dataset>",outcome="feature_disabled"}` on the scheduler metrics endpoint for each dataset it left out, and it writes the warning `sync.plan.incident_datasets_skipped_feature_disabled`, with the dataset keys, once per sync configuration per UTC day, or again when the set of left-out datasets changes (each scheduler replica keeps its own record, and a restart clears it). When nothing is left to plan, the scheduler retries the plan up to five times, so one scheduled sync can write up to five counts.

When the incident dataset is the only dataset the sync would run, or the other datasets have nothing to run (for example, every source is turned off), there is nothing left to plan and no sync run is created; the same warning and count are written. A PagerDuty configuration is refused earlier, because its sync target is the incident target itself: no sync run is created, and this warning and count are not written for it. A request that names an incident target explicitly while the feature is disabled is still refused with HTTP 403.

Provider availability still applies:

- PagerDuty REST and verified Webhooks V3 are current supported sources when configured.
- Jira Service Management incident ingestion remains feature-off and release-blocked without live tenant proof. Do not present the implementation as generally available merely because code and unit contracts exist.

## Ask Dev and AI gates

Ask Dev has seven independent feature decisions:

| Key | Controls | Default |
| --- | --- | --- |
| `ask_dev` | The in-app Ask Dev interaction layer for Context Fabric | Disabled until explicitly enabled for an organization or license |
| `ask_dev_contextual_entrypoints` | Typed, review-before-submit handoffs from approved product surfaces into Ask Dev | Disabled until explicitly enabled for an organization or license |
| `ask_dev_wave_3_1` | Registered for server-owned question interpretation and the named-subject preflight; no Ask Dev runtime reader for it was found on main | Disabled until explicitly enabled for an organization or license |
| `byo_llm` | Organization-managed LLM provider configuration | Existing tier and override behavior, unchanged |
| `agent_context_runtime` | Hosted ACR/MCP context capability for coding agents (MCP data tools and MCP investigations) | Comes with the team and enterprise plans (its feature row has `min_tier` `team`, set by migration 0177). A community organization holds it only by a grant: an organization override, a license or a plan bundle. An organization override can still deny it on any plan. It is its own decision only: `ask_dev` does not turn it on, and it does not turn on `ask_dev`. A grant written for it (the admin feature-overrides route, `dho admin org entitlements grant`, `dho admin bundles create` and `assign-org`, the Stripe sync of a plan bundle) is stored on `agent_context_runtime` |
| `acr_service_model` | Turns ACR AI features (MCP investigations and the Ask Dev chat answers) on for the organization; when it is off they stop for every organization, BYO included. An organization admin may switch it with the self-service toggle when the organization holds `agent_context_runtime`; `ask_dev` alone does not make it eligible, and the toggle grants neither of them. It does not grant the platform LLM by itself: an organization with a saved BYO LLM runs on it, and one without runs on the platform LLM only when it also holds `platform_model_fallback`. Published in the acr entitlement response (`acr_entitlement.v1`, beside `agent_context_runtime`) as its effective value: the organization's explicit override, else on for an organization with a saved BYO LLM (auto-enrolment), else the plan or license decision | Disabled until explicitly enabled for an organization or license, or auto-enrolled by a saved BYO LLM; a globally disabled flag reads `false` for every organization; reads `false` when the feature row is not registered yet and no BYO LLM is saved (`dho admin features seed` registers it) |
| `platform_model_fallback` | A platform admin grant: an organization with no saved BYO LLM may draw the platform LLM for ACR AI features (together with `acr_service_model`). Published as the boolean `platform_model_fallback` in the acr entitlement response | Opened only by an active organization override (the superuser feature-overrides route); never by tier, never by a license override, never auto-granted; an expired override closes it; reads `false` when the feature row is not registered yet (`dho admin features seed` registers it) |

No gate grants any of the others. Enabling `ask_dev` does not enable contextual
entrypoints, enable interpretation, expose BYO LLM settings, or expose
Context Fabric Validation, and enabling any of those gates does not make base
Ask Dev available. The `ask_dev`, `ask_dev_contextual_entrypoints`, and
`ask_dev_wave_3_1` registry rows are globally
enabled only so their global feature decisions remain emergency kill switches;
their effective tier defaults are false for every tier. Inclusion in paid plans
may be considered later only through separate product change control; it is not
part of the current V1 entitlement.

When `ask_dev_contextual_entrypoints` is disabled, the permanent Ask Dev chat
window and `/dev` route continue to follow the base `ask_dev` decision. Approved
product surfaces do not offer contextual handoff triggers. The API capability
reports contextual entrypoints only when the base Ask Dev decision, the
independent contextual-entrypoints decision, and runtime readiness all permit
them; it never infers the contextual decision from `ask_dev`.

`ask_dev_wave_3_1` is an explicit-enable registration (`ask_dev_wave_3_1` in the
feature registry, seeded by Alembic revision `0073`). Every tier stays denied
until an organization or license override grants it, and the row is preserved on
rollback because those overrides may reference it. With the decision off, a run
behaves exactly as it did before interpretation existed. Evaluating the decision fails closed — a storage error
leaves it off rather than admitting an unreviewed path.

Do not infer Ask Dev access from a paid plan (hosted MCP, `agent_context_runtime`, comes with the team and enterprise plans; Ask Dev does not). Bundling it into all paid plans is
a deferred commercial possibility and requires a new accepted product decision,
registry/migration change, and verification matrix before implementation.

Ask Dev is built in the web app and in the Ask Dev service (ACR). In production it is on only for organizations that hold an `ask_dev` grant: revision 0171 copied an `ask_dev` grant to each organization that held `agent_context_runtime` at the time, and those copies stay until they are removed. Keep the entitlement off until you intend to enable it for an organization; see [Turn on Ask Dev](../../admin/ask-dev/index.md). Turning it off hides the launcher and does not change categorization BYO LLM behavior or ACR/MCP access: `agent_context_runtime` is its own decision (its plan or its own grant). Stored content is removed only where the operator runs the retention cleanup.

## Go worker migration routes

The Go worker foundation is controlled by versioned migration state and the
deployment-selected queue contract rather than one generic user-facing feature
flag.

Current state:

- each Go worker process must receive an explicit registered queue set;
- deployment groups own queue concurrency, replicas, resources, and autoscaling;
- one River client serves all selected queues in one worker process;
- registered job kinds are River-routed; no Celery transport exists;
- no production job is admitted to River solely because a binary or container is present;
- readiness requires compatible roles, schema, registry, contracts, and complete compiled handlers;
- future route values such as shadow, canary, or River require job-specific parity and rollback evidence;
- groups may consume disjoint queues or intentionally overlap on a queue.

Document the checked-in route and deployment-group state as availability. Do
not describe a dormant process as an enabled production feature. A selected
queue set is not a feature flag and cannot remap a job kind to another queue.

## Preview and reserved features

A route marked preview or guarded by an unmet prerequisite must not be documented as generally available. AI Attribution remains omitted from the public task navigation until it is a supported destination. Context Fabric remains reserved for a later customer-task IA amendment.

## Failure behavior

Feature-off paths must fail closed at every producer, scheduler, reconciler, API, and webhook boundary that could create new work. Inspection and cleanup paths should remain available where they are needed to diagnose or safely disable the feature.
