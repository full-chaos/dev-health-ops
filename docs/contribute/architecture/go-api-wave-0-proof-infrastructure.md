---
page_id: con-go-api-wave-0-proof-infrastructure
summary: The effective-principal envelope contract and the operation rollout registry + proof ledger that Wave 0 of the Go API epic (CHAOS-4366/CHAOS-4352) builds before any GraphQL resolver is ported to Go.
content_type: architecture
owner: engineering
source_of_truth:
  - .github/docs-legacy/plans/go-api-epic.md (the epic plan; this page documents two of its pieces in the customer-nav-visible docs tree)
  - .github/docs-legacy/plans/chaos-4381-parity-rules-proposal.md (comparator parity rules, ACCEPTED 2026-08-27)
  - internal/goapiproof/compare.go (comparator implementation)
  - internal/queryapi/principal (Go envelope verifier)
  - internal/queryapi/routeswitch (reachability gate: catalog and class-decision switches)
  - internal/signingkey/signingkey.go (signing key loader)
  - internal/goapiproof/registry.go (registry + ledger schema)
  - internal/pgmigrate/baseline/head.json
  - contracts/graphql/v1/schema.graphql (canonical SDL pin)
applicability: current
lifecycle: active
---

# Go API Wave 0: proof infrastructure

No GraphQL resolver moves from Python to Go until this exists (plan §5,
§6). Wave 0 builds two pieces of durable infrastructure covered here: the
signed effective-principal envelope the Python edge issues to `query-api`,
and the operation rollout registry + proof ledger that will gate every
future cutover. It does not port any resolver, and nothing on a live
request path calls either piece yet.
{: .fc-page-lede }

> **Note:** The Python edge and the Python-reference mode that this page describes were removed with the Python api. This page is a record of that surface.

## Effective-principal envelope

`query-api` (Go) does not independently re-derive auth state from
Postgres/Valkey. chris's ruling (CHAOS-4379, 2026-08-27): the Python edge
issues a short-lived, audience-bound, SIGNED envelope that reproduces the
`graphql/authz.py` + `graphql/app.py` + `services/auth.py` contract —
disabled-user and token-version revocation, org-switch membership, active
impersonation, and tier fallback are all part of it, not a bare JWT
signature check.

```mermaid
sequenceDiagram
    participant Client
    participant Edge as Python edge (FastAPI)
    participant Auth as AuthService.authenticate_access_token<br/>(DB-backed: disabled, token_version)
    participant Envelope as principal_envelope.issue_effective_principal_envelope
    participant QueryAPI as query-api (Go)

    Client->>Edge: request + user access JWT
    Edge->>Auth: authenticate_access_token(token)
    Auth-->>Edge: AuthenticatedUser (or None: reject)
    Edge->>Envelope: issue_effective_principal_envelope(user, tier, licensed_features)
    Envelope-->>Edge: signed envelope (EdDSA/Ed25519, TTL default 60s, aud=query-api)
    Edge->>QueryAPI: proxied/compared request + envelope
    QueryAPI->>QueryAPI: principal.Verifier.Verify(token)
    Note over QueryAPI: keyFunc looks up kid in JWKS via<br/>dev-health-go authverify.Ed25519JWKSVerifier;<br/>jwt.WithValidMethods(["EdDSA"]) blocks alg confusion
    QueryAPI->>QueryAPI: check iss, aud, exp (WithExpirationRequired), v (schema version)
```

`internal/queryapi/principal` (`Verifier`, `Claims`) is this diagram's
Go half — verified end-to-end against a real Python-issued envelope, not
just self-consistent Go-only fixtures. It rejects: wrong audience, wrong
issuer, an expired or `exp`-less envelope, an unknown `kid`, a signature
from any key not in the JWKS, `alg` other than `EdDSA` (alg-confusion), and
a `v` this verifier was not written to handle (`ErrUnsupportedSchemaVersion`).

### Claim schema (versioned, `v`)

The envelope's `v` claim is bumped whenever a claim is added, removed, or
its meaning changes. A verifier must reject an envelope whose `v` it was
not written to handle — the semantics above are expected to evolve before
`query-api` ever verifies a real request.

**v1** (current):

| Claim | Type | Meaning |
|---|---|---|
| `v` | int | Claim schema version (`1`) |
| `sub` | string | User id |
| `org_id` | string | Active org for this request |
| `role` | string | User's role in `org_id` |
| `is_superuser` | bool | Platform superuser flag |
| `is_superuser_verified` | bool | Superuser bit re-verified against the DB this request (mirrors `AuthenticatedUser.is_superuser_verified`) |
| `permissions` | string[] | Full resolved permission set (`services.permissions.get_user_permissions` — impersonation-aware: if impersonating, this is the TARGET role's permissions, not the real user's) |
| `token_version` | int | The token-version value that passed revocation check this request |
| `tier` | string | Resolved license tier (`services.licensing.resolve_org_tier` — `OrgLicense.tier` wins, else `Organization.tier`, else community) |
| `licensed_features` | string[] | Feature keys the org currently has access to |
| `impersonated_by` | string \| null | Real user id, when an admin/superuser is impersonating |
| `impersonation_active` | bool | Whether impersonation is active for this request |
| `iss` | string | `dev-health-ops-edge` (env-overridable) |
| `aud` | string | `query-api` (env-overridable per verifier) |
| `iat` / `exp` | int (unix) | Issued-at / expiry — default TTL 60s |
| `jti` | string | Unique per envelope |

There is deliberately **no `disabled` claim**. A disabled/deactivated user
never reaches the issuer: `authenticate_access_token` already treats a
deactivated user as unauthenticated (returns `None`), so no envelope is
minted for them at all. Absence of a valid envelope IS the disabled
signal — the same shape the existing Python-only contract already uses.

### Key management

EdDSA/Ed25519, asymmetric, and **separate from** the user-facing
access-token HS256 secret (`JWT_SECRET_KEY`). The envelope crosses a
process and language boundary (Python edge → Go `query-api`), so it uses
the same JWKS-based verification shape `acr/internal/auth` already uses for
its own web-assertion verification — `query-api` never holds a secret
capable of forging a user session token, only the public key needed to
verify an envelope. `build_envelope_jwks()` returns the public JWKS
document; the key pair is two files written by `dho mint envelope-keys` (a
PEM, Ed25519, and the public JWKS). Ed25519, not RS256 (reconciled 2026-08-27 per
CHAOS-4377): the dev-health-go `authverify` package's JWKS verifier
(`Ed25519JWKSVerifier`) is Ed25519-only by design.

## Operation rollout registry + proof ledger

Three Postgres tables (alembic `0114`), keyed by
`(schema_digest, document_digest, selected_operation)`:

```mermaid
erDiagram
    CANDIDATE_BUILD {
        string schema_digest PK
        string document_digest PK
        string selected_operation PK
        string candidate_build PK
        timestamp registered_at
    }
    ROUTING_STATE {
        string schema_digest PK
        string document_digest PK
        string selected_operation PK
        string current_candidate_build FK
        string owner "python|go"
        string mode "python|shadow|canary|primary|disabled"
        string eligible_orgs
        int rollout_percentage
        timestamp updated_at
    }
    PROOF_RUN {
        uuid id PK
        string schema_digest FK
        string document_digest FK
        string selected_operation FK
        string candidate_build FK
        string request_identity
        string stage "dual_run|deployed_executed|shadow|canary|write_executed"
        string terminal_state "match|mismatch|auth_rejected|validation_rejected|dependency_failed|timeout|cancelled|resource_exhausted|fallback|unsupported|proof_failed"
        string data_watermark "required when stage=shadow"
        string side_effect_digest "required when stage=write_executed"
        string org_id
        timestamp observed_at
    }
    CANDIDATE_BUILD ||--o{ ROUTING_STATE : "one becomes current (4-col FK)"
    CANDIDATE_BUILD ||--o{ PROOF_RUN : "proven by exact 4-col tuple"
```

`CANDIDATE_BUILD` is immutable and append-only. `ROUTING_STATE` is the one
mutable row per operation triple a future request router reads on every
call — a rollback mutates `current_candidate_build` in place, never an
image rollback (plan §5). `PROOF_RUN` is pinned to the *exact* candidate
build it proved via a full 4-column composite foreign key, never a bare
`candidate_build` string match, so a proof can never be silently
reattributed to a later build (plan §8.3).

Go access layer: `internal/goapiproof/registry.go` (the Python access layer was removed with the Python api),
with the routing verbs in `internal/goapicli/routing/`,
instrumented with
(`devhealth_go_api_registry_lookup_total`,
`devhealth_go_api_candidate_build_registered_total`,
`devhealth_go_api_proof_run_recorded_total`).

### The two edge modes of `dho goapi prove`

`dho goapi prove` measures through the product GraphQL edge (`-edge-url`), and
it has two modes. The mode is a flag, never detected: each mode refuses the
other mode's edge by name, so a run always says which proof it is. The line
`go-api-prove: edge_mode=...` and `edge_mode` on the report summary are written
on every exit, including a run that is refused before it measures anything. A
Go-edge run also carries `edge_mode` on every outcome and in each receipt's
`review_evidence`. A command line that does not parse selected no mode, and
says `edge_mode=undetermined`.

**Python-reference mode (the default).** The edge has a Python plane behind it.
The run first asks the Python app who the credential is (`/api/v1/auth/me`),
and for every case it sends a control document, the registered text plus an
inert comment, which misses the document digest and is answered by the Python
plane. That answer is the reference: a real Python result is compared with the
Go result, and for an operation whose Python body is deleted (the go-only
class) it is the deletion error, so the candidate stands alone.

**Go-edge mode (`-go-edge`).** The edge is query-api itself, which answers
`/graphql` with no Python plane behind it (CHAOS-6263). There is no Python app
to ask and no Python answer to read.

What Go-edge mode proves:

- The edge is query-api alone. Before any case, and again for every case, the
  control document must be refused the way query-api refuses an unregistered
  document: HTTP 404, the `UNREGISTERED_DOCUMENT` error, `x-dev-health-plane:
  go`, and the serving build equal to the build the receipt names.
- The operation works on that build through that edge: the candidate answered
  2xx from plane go, with the serving build on the response, a JSON content
  type, no GraphQL error, and its own root present and non-empty.
- The caller is the org the run names, with no impersonation: every credential
  value is checked for its `org_id` claim before it is sent, and no leg may
  carry the `X-Impersonating` header.

What it does NOT prove: that the answer equals what the Python implementation
answered. No Python comparison happens in this mode. That comparison is the
frozen two-plane record each go-served ledger entry cites (its two-plane sha)
and the frozen venue oracles. So a Go-edge proof is always the go-only class:
the verdict is `PROVEN_GO_ONLY (go-edge mode: ...)`, the receipt is the
cited-mismatch arm with the ledger's own citation, and an operation the
go-served ledger does not name is refused, never proven by its candidate alone.
An operation that was Go-only from its first day has no two-plane record: its ledger entry
is the `unproven_reason` form, and it prints `GO_ONLY_UNPROVEN`. `TestEveryProofSpecOperationIsInTheLedgerOrAMutation`
fails for a proof-spec operation that is in neither the ledger nor the mutation list.
An unproven entry with `born_in_go: true` marks an operation that never had a Python counterpart. MCP and GraphQL
parity for such an operation, as for every MCP class root, is held by the CI step `TestMCPClassParityVenueOracle`
(CHAOS-9802): the per-root class proof is retired (D6024).

Go-edge mode refuses, each by its own name:

| Refusal | What the edge showed |
| -- | -- |
| `go_edge_control_answered_by_another_plane` | the control document was answered by plane python: a Python plane is behind the edge (run the Python-reference mode) |
| `go_edge_control_plane_unidentified` | the control answer carried no plane header |
| `go_edge_control_document_was_served` | the edge answered 2xx to the control document: something serves or forwards an unregistered document |
| `go_edge_control_not_refused_as_unregistered` | the control answer is not the 404 `UNREGISTERED_DOCUMENT` refusal |
| `go_edge_control_build_unbound`, `serving_build_is_not_the_named_build` | the refusal carried no serving build, or another build |
| `response_carried_no_plane_evidence`, `served_by_the_wrong_plane` | the candidate carried no plane header, or was not served by plane go |
| `go_edge_candidate_build_unbound`, `serving_build_is_not_the_named_build` | the candidate carried no serving build, or another build |
| `go_edge_candidate_content_type` | the candidate's content type is not a GraphQL JSON type (`application/json` or `application/graphql-response+json`) |
| `leg_was_served_under_an_impersonation_session` | a leg carried the impersonation stamp |
| `go_edge_operation_not_in_the_go_served_ledger` | the ledger names no two-plane record for the operation |
| `go_edge_mode_refused` (the run does not start) | the pre-run control probe was refused as above, or a credential is not bound to the run's org |

The Python-reference mode stays until the Python GraphQL path is deleted
(CHAOS-7300).

## Route switch (reachability gate)

Plan §6's "cited constructor is not proof of capability" lesson, applied
to route reachability: a registered handler in `query-api`'s `Mux` is not
proof an operation is reachable. Only `Switch.Enabled(operation)` being
true, checked on every dispatch, makes it reachable.

```mermaid
flowchart LR
    Client -->|dispatch operation| Mux[routeswitch.Mux]
    Mux -->|Enabled?| Switch{routeswitch.Switch}
    Switch -->|CatalogSwitch| Inventory[(registered-document inventory<br/>of the process)]
    Switch -->|ClassDecisionSwitch| Decisions[(go_api_class_decision<br/>one row per mcp:root)]
    Switch -->|StaticSwitch / DynamicSwitch| Memory[(in-memory map)]
    Switch -->|false| NotFound[404 -- identical to<br/>no handler registered]
    Switch -->|true| Handler[registered http.Handler]
```

There are two switches that decide serving, and neither reads a per-digest routing row (CHAOS-8702):

- **`CatalogSwitch`** (`internal/queryapi/routeswitch/catalog_switch.go`) is the switch `/query`, `/graphql` and the proof
  route serve registered documents through. An operation in the registered-document inventory of the process is served;
  one that is not is unreachable. No database is read, so a schema change, a missing row or a stale row cannot hold an
  operation dark. The Python api that a routing row used to choose between is deleted.
- **`ClassDecisionSwitch`** (`class_decision_switch.go`) is the switch of the MCP listener and the class-row gate. A class
  root is lit by ONE row in `go_api_class_decision`, keyed by `mcp:<root>`: `canary` or `primary` serves it, `shadow`
  serves only the measurement-only proof route, and `python`, `disabled` or no row keep it dark. A decision read that fails
  refuses. Proven against a real Postgres testcontainer (`go test -tags integration`), including the rollback direction:
  flipping `mode` away from `canary`/`primary` revokes reachability on the very next read, with no separate deploy
  (plan §5: "rollback is a registry change, not an image rollback").

A class decision has no `rollout_percentage` or `eligible_orgs`: `Enabled(operation)` takes no organisation, and the
delegated operations have no Python resolver for an organisation outside a cohort to fall back to, so a decision is *on
for every authenticated organisation, revocable only by mode*.

`go_api_routing_state` was read by nothing that serves or proves (CHAOS-8705), and migration
`0147_drop_go_api_routing_state` (CHAOS-8706) dropped the table (`internal/pgmigrate/archive/sql/0147_drop_go_api_routing_state.sql`).

## Canonical SDL pin

`contracts/graphql/v1/schema.graphql` is the Go plane's schema (gqlgen
generates `query-api` from it) and is never regenerated from Python — see
`contracts/graphql/v1/README.md` for how to change it and for how web
codegen consumes it. Two gates: the Python schema must be a subset of it
(`tests/api/graphql/test_schema_sdl_pinned.py`, removed with the Python api), and the schema baked into
the generated Go code must equal it byte for byte
(`TestGeneratedSchemaSourceIsTheCheckedInPin`). Its sha256 digest is
unchanged by which plane a member came from, so the routing key, the
pin and the history table below work exactly as before.

## When the schema digest moves

A schema change no longer un-routes anything (CHAOS-8702, CHAOS-8704, CHAOS-8735). query-api's `/query` and
`/graphql` serve every registered operation and read no routing row. An MCP class root is decided by ONE row in
`go_api_class_decision`, keyed by the operation alone (`mcp:<root>`), written by `seed`, `enable` (the operator's recorded
decision; the per-root class receipt that used to gate it is retired, D6024) and `disable`, and read by the class switch
and `status`: the digest cannot matter, and nothing has to move the row on a roll. `dho goapi routing carry`, the helm pre-upgrade carry hook and
the stale-rows alarm are gone.

The `repoint` verb is retired with the class proof (D6024): a class decision names the build `enable` read from
`/buildinfo`, and nothing re-points it after a roll. `dho goapi prove` of a document operation reads no routing row: it measures every registered operation through the edge
against the running build.

### After alembic 0129: every earlier proof reads UNPROVEN until re-proven

The enablement rule requires `build_binding = 'per_request'` on every
receipt, and rows written before 0129 carry `build_binding` NULL. So the
moment 0129 is applied, **every operation proven before it reads UNPROVEN**
on `dho goapi routing status` and on the migration-status page, and
`dho goapi routing enable` refuses it -- including operations whose old receipt was a
sound `match`. Nothing is lost from the table; the old receipts stay as
history. Re-run `go-api-prove` at the deployed build (JOB 6's re-prove step
does exactly this) and the new receipts, bound per request, restore the
proofs.

### The same procedure with the Go verbs (CHAOS-5486)

`dho goapi routing` (spec S1, CHAOS-6280 folded the standalone
`cmd/go-api-routing` binary into the `dho` operator binary's `goapi
routing` verb) is the Go implementation of the same contract, built
because the cutover rule forbids new Python compute on the critical path
of a rollout operation. The verbs `seed`, `enable` and `disable` take MCP class
operations only (`-operations mcp:<root>[,...]` or `all-mcp`) and refuse a catalog operation: query-api serves
every registered operation, so there is nothing to seed, enable or disable for it. `status` lists both.

```bash
# A typed -postgres-uri flag value reaches /proc/<pid>/cmdline and shell
# history, the same leak class this package's own bindPostgresURI guard
# closes for the usage TEXT -- so this recipe, the operator's document of
# record, follows the same rule. The binary already falls back to the
# POSTGRES_URI environment variable on its own (main.go) -- set it in the
# environment and omit the flag entirely.
export POSTGRES_URI=<dsn>

# 1. Never refuses, works with query-api down: the catalog operations against the
#    deployed registry, and the class decisions.
dho goapi routing status -registry-url http://query-api:8090/registry

# 2. Light a class root. NOTE the difference that matters: there is no
#    -candidate-build to type. The build is READ from the deployed
#    process's authenticated /buildinfo; -expect-build is a cross-check
#    that can only FAIL a run, never the source of what is written. The
#    credential is a platform admin's user access token in the 0600 file
#    GO_API_ROUTING_ACCESS_TOKEN_FILE names -- an env var, not a flag,
#    because a flag value reaches `ps` and shell history. No proof run is
#    needed first: MCP/GraphQL parity is the CI step TestMCPClassParityVenueOracle.
GO_API_ROUTING_ACCESS_TOKEN_FILE=<path> dho goapi routing enable \
  -registry-url  http://query-api:8090/registry \
  -buildinfo-url http://query-api:8090/buildinfo \
  -operations    mcp:hotspots \
  -mode          canary \
  -recorded-by   <who> \
  -review-evidence '<why>'

# 3. Roll back. Contacts NOTHING -- no registry, no buildinfo, no
#    credential -- because it has to work when the planes disagree and the
#    deployed process is down. -candidate-build here is a GUARD ("refuse
#    if somebody repointed this since I looked"), never written.
dho goapi routing disable \
  -operations all-mcp -mode python        # dry run, writes nothing
dho goapi routing disable \
  -operations all-mcp -mode python -apply \
  -recorded-by <who> -review-evidence '<why>'
```

This is every point where the Go verbs deliberately behave differently
from the Python ones. Every one is a tightening or an observability
improvement, never a silent behaviour change, and the rule stands:
anything else that differs from the Python verbs is a defect, not a
decision.

* **The candidate build cannot be typed.** `enable --candidate-build` in
  Python is documented "by CONVENTION, unverified"; the fifteen live rows
  carry a sha nothing ever checked. The Go verb reads it from
  `/buildinfo` and refuses when the process cannot identify its build.
* **`-recorded-by` and `-review-evidence` are required on every write.**
  Python derives `recorded_by` from `$DEV_HOPS_OPERATOR` / `$SUDO_USER` /
  `$USER` and falls back to the literal `unknown`, and it permits an
  absent reason for a proven enablement. A rollout decision attributed to
  `unknown` with no reason is the state this whole surface exists to end.
  This PR writes both durably on the current row's own provenance
  columns; an append-only audit row carrying the same two fields on every
  write, independent of the current row, arrives with CHAOS-5505 (the
  audit PR that follows this one).
* **`-candidate-build` passed as an explicitly empty value is refused**,
  not silently treated as "no guard" -- an empty value reads identically
  to the flag never being passed at all otherwise, which would apply an
  unguarded write when an operator's script meant to guard it (e.g. an
  interpolated but unset shell variable).
* **The write verbs' `-registry-url`/`-buildinfo-url` pair is resolved
  TOGETHER, not independently.** Naming one explicitly while the other
  falls back to `GO_API_QUERY_API_URL` (or nothing) can silently split a
  single preflight across two different processes; only both-explicit or
  neither is accepted.
* **`status` never refuses**, even on an UNUSABLE (not merely unset)
  `GO_API_QUERY_API_URL` inherited from the environment: it reports
  `go_plane_error` and still prints everything that needed no registry
  call (the local schema digest, the catalog operations).
* **`<verb> -h`/`-help` exits 0**, printing that verb's usage text, the
  same as this binary's own top-level `-h` and Python's argparse --  not a
  refusal (exit 2).
* **A dead database exits 1, matching Python.** Python's
  `disable`/`enable` against a dead database crash with an
  unhandled `ConnectionRefusedError`, exit 1; `connectPostgres`'s
  dial-failure path classifies the same way. A malformed DSN (a
  parse-time failure, the operator's own typo) is unaffected and stays
  exit 2.
* **`status -json`'s key names match Python's exactly**:
  `python_plane_schema_digest` and
  `python_plane_digest_error` (always `null` -- computing this value has
  no runtime failure mode in Go, present for key-set parity only), not
  the earlier `local_schema_digest` with no digest-error key at all.
  `catalog_error` remains a Go-only addition Python has no equivalent read for.

**Endpoint URLs are refused if they carry userinfo, a query or a fragment,
and what the command actually uses is rebuilt from scheme, host and path.**
`GET /registry` and `GET /buildinfo` are two fixed routes authenticated by
a header, so none of those components has a legitimate use — and
`goapiproof.FetchRegistry` interpolates the URL it is handed into its
error text, so anything carried in one is printed verbatim on a transport
failure. Three variants of that leak exist: userinfo; the no-`//` form,
where Go parses the *username* as the scheme and `url.Redacted()` returns
the password unchanged; and a query string -- so the check is an
allowlist over URL components rather than a list of shapes to reject.

The residual, stated rather than left implicit: **a credential placed in a
path segment is not distinguishable from the route itself** and would
still reach that error text. Do not put one there. It closes fully when
`internal/goapiproof` stops interpolating raw URLs, which is tracked
against the lane that owns that file.

`status` also keeps the per-digest **census** and the per-operation
**classification** as separate failures. They are separate reads, and
collapsing them meant a classification error printed "registry database
UNREACHABLE" and suppressed a census that had already succeeded — hiding
the one number that says whether anything is enabled at all.

The refusal exit code is 2 (a state the operator must resolve), on both
planes, with one exception. `classifyWriteError` in `main.go`
distinguishes a genuine, server-raised failure from a hand-authored
refusal at the one place `enable`/`disable` reach the database
write: a `*pgconn.PgError` -- a deadlock abort (SQLSTATE 40P01), a
trigger's `RAISE EXCEPTION`, any other
error the POSTGRES SERVER itself raised inside an already-open
transaction -- now exits **1**, via `errInternal`/`internal()`. Everything
else the binary can produce (a missing flag, a malformed DSN, a guard
mismatch, an unproven operation, `connectPostgres`'s own dial/auth
failures) is still an operator-actionable refusal and stays **2**. An
unrecovered Go panic still exits 2 by the runtime's own default, not 1 --
that gap is real and unclosed. A script written to "1 means the server
itself broke, 2 means fix your input" now reads a genuine deadlock
correctly; one written to "1 means crashed" still needs to know a panic is
the one exception.

Every Go routing write also appends to `go_api_routing_audits`
(CHAOS-5505, alembic 0130), in the SAME transaction as the routing write:
one row per operation, sharing a `correlation_id` per invocation. The
routing row's own `recorded_by` / `review_evidence` is overwritten by the
next write; this table is append-only, so it is where "who moved this, and
when" survives.

It is a dedicated table rather than a widening of `worker_operator_audits`.
chris ruled that one belongs to the sync → worker operator plane
("this column is definitely for syncs to pass to workers"), and its
`principal_type` is pinned to a credential class issued and validated
there. Borrowing a table because its column names happen to fit is how two
unrelated things become impossible to aggregate separately later.

| verb | `action` | `credential_class` | `principal_id` |
|---|---|---|---|
| `enable` (and `seed`) | `enable` | `user_access_token` (rows before revision 0164: `effective_principal_envelope`) | the token's `sub` |
| `repoint` (retired, D6024; its rows stay as history) | `repoint` | `effective_principal_envelope` | the envelope's `sub` |
| `disable` | `disable` | `operator_direct` | NULL |
| `status` | — writes no row — | | |

`credential_class` uses the **Auth Control Plane's** vocabulary
(`contracts/auth/v1/credential-classes.schema.json` is the closed
registry). `user_access_token` is the class of the platform admin's token
`enable` and `seed` present; earlier rows name `effective_principal_envelope`,
which the database still admits for them and no new row records. `disable` is `operator_direct` because it verifies no credential —
it contacts nothing by design — and recording a weaker claim accurately
beats recording a stronger one nothing checked.

`principal_id` and `recorded_by` answer **different questions** and both
are recorded. `principal_id` is who the *credential* says is acting: the
token's `sub`, a principal id, read only after `/buildinfo` has answered 200
— which is query-api's edge carrier accepting that exact token. This command
never verifies the token itself; one validator per credential class is
the Auth Control Plane's rule. `recorded_by` is what the operator typed about themselves,
verified by nothing, and required on every row. The pairing CHECK makes the
distinction structural: a `user_access_token` (or envelope) row MUST name a
subject, an `operator_direct` row MUST NOT.

Each row also carries the routing key (`schema_digest`, `document_digest`,
`selected_operation`) and the **before and after** of both
`candidate_build` and `mode`. That last pair is what turns two contracts
into something a reader can check rather than take on trust: a `repoint`
row (a retired verb; old rows stay) shows the same mode on both sides, and
a `disable` row shows the same candidate build on both sides (it changes
mode only).

Only rows that ACTUALLY moved are audited: a `disable`
naming a class root with no decision audits nothing for it. An entry for an
unchanged row would record a change that did not happen, in a table nothing
can later correct.

There is deliberately **no foreign key** from the audit table to the decision it
describes: the audit table must outlive the row it describes.

### How this is now detected

The silent death of CHAOS-5416 (a routing row at a dead digest holding an operation dark) cannot happen to a catalog
operation any more: nothing is keyed by the schema digest that serves. What remains is the pin itself:

| Signal | Where | Fires when |
|---|---|---|
| `TestSchemaDigestPinMatchesTheSDLAndIsInTheHistoryTable` (`internal/goapicli/routing`) | CI | The SDL moved without updating the pin and the table below |
| `dho goapi routing status` | operator | A catalog operation is `MISMATCH` or `UNREGISTERED` against the deployed registry, or a class root reads `MISSING` (dark) |

None of the above shortcuts the recovery procedure: a schema digest that happens to match a previously-proven build is NOT
grounds to carry a proof onto a new image without a fresh `go-api-prove` run: a proof is evidence for one immutable
`(schema_digest, document_digest, selected_operation, candidate_build)` tuple.

### Schema-digest history

Update this table in the SAME change that moves the SDL.
`TestSchemaDigestPinMatchesTheSDLAndIsInTheHistoryTable` fails if
`contracts/graphql/v1/schema-digest.json` names a digest that does not
appear here.

| Digest | In force from | Moved by | Notes |
|---|---|---|---|
| `sha256:67b87d38e46f767511b5d8435ffbfdd7dbe8aeab9dbe4073c7d7706de572f706` | before 2026-09-01 | superseded by `33b3f3f21d` | The twelve 2026-09-01 rows were seeded here and died the same day |
| `sha256:29d509cd414cd957a7bcd73a1c0e78a07f17dd8a8794893233954aaa87241b88` | 2026-09-01 | `33b3f3f21d` (#2065, widen `TimeseriesBucket.value` nullability) | superseded |
| `sha256:19485ec136d04de0935717dca8b4f5fd27dd0351fe96b854d40f433229468fd0` | 2026-09-11 | declaring the coverage split's three nullable fields on the Strawberry type, which regenerates this SDL | superseded |
| `sha256:898250a995e65f792e0383a07d7a683251894cbe51f426a4dcf520bcd82bf91e` | 2026-09-27 | removing the `Subscription` root type and the `MetricsUpdate`, `TaskStatus` and `SyncProgress` types from the SDL | superseded |
| `sha256:d5ba09b1f460953482518ae4f5653ba6350b085bdc39621c5888756741118117` | 2026-09-28 | CHAOS-6262, deleting the 8 `dev*` Ask Dev V1 GraphQL fields and their input/result types from the SDL | superseded |
| `sha256:c210117e47812bc75fbd11a88aa38ff6eaf63887ea13d9324335e913898d84c9` | 2026-09-29 | CHAOS-7070, growing `HomeResult` to the full home payload (freshness sources, constraint cards, events, scope entity refs, health state) and adding the `window` argument (`HomeWindowInput`: rangeDays, compareDays, startDate, endDate) to `home` in the Go-owned SDL; Python's `home` field is deleted | superseded |
| `sha256:dd83956f18b52a3acf89e73e1f25b0dcf25df706d90eca49c5b66f8b8994f779` | 2026-09-29 | CHAOS-7092, adding `degradedReason` to `FlowMatrixResult` in the Go-owned SDL | superseded |
| `sha256:330d0ebf0ea59fce8d0b1bb14887cad8e5b3f6971ad02618afa9844b6fac7a50` | 2026-10-02 | CHAOS-7624, adding `completionDistribution` (types `CapacityDistribution`, `CapacityDistributionBin`) to `CapacityForecast` in the Go-owned SDL | superseded |
| `sha256:c8f6a75c3c2ac376b292dc5a7f9182c36111f3bad47dd65e4a41a0353cef639e` | 2026-10-03 | CHAOS-7964, adding `teamIds: [String!]` to `CapacityForecastInput` in the Go-owned SDL (`teamId` stays identical to the Python schema; its deprecation waits for Python's removal) | superseded |
| `sha256:f71aa1d9a9dfc367910cc7f29f98508fca63f08a54ca2ad1e2b39bfd8b2e3888` | 2026-10-03 | CHAOS-7773, adding nullable `repoName` and `teamName` to `AiAttributedPr` in the Go-owned SDL (additive; Python never had them) | superseded |
| `sha256:fff119c64988e2f76442f2b41229a665a2bc6e32cac92e1dd125cf6c07728dab` | 2026-10-03 | CHAOS-7774, adding `day: Date!` to `AIImpactBucketRow` in the Go-owned SDL (additive; Python never had it) | superseded |
| `sha256:f12739c7f2b04df329e29404e80aae93308553b82fe3f35010e97ed8aa147ddc` | 2026-10-03 | CHAOS-7785, adding the optional `teamIds` argument to `ReviewEdgesInput` (team scope by repository ownership) in the Go-owned SDL | superseded |
| `sha256:09db2fee13f48e36a1d95bb5d77fb74d327aad851319843b473077891e4c71f4` | 2026-10-03 | CHAOS-7786, adding `truncated` and a real `totalCount` (the deduplicated row count before the cut) to `ReviewEdgesResult` in the Go-owned SDL | superseded |
| `sha256:af68e95261c6b9750aa3f9c15734c363797ea005eb2da1784806456aa2518ca5` | 2026-10-03 | CHAOS-7626, adding `value`, `threshold`, `unit` and `thresholdDirection` to `ImproveOpportunity` and the `ImproveOpportunityUnit` and `ThresholdDirection` enums in the Go-owned SDL (additive; Python does not declare them) | superseded |
| `sha256:c71f3c428b0de016a80cc8a40003a04d1b452d85f616ff31e1ff73dbec294cd6` | 2026-10-03 | CHAOS-8477, adding `runs: Int!`, `unfinishedRuns: Int` and `horizonDays: Int!` to `CapacityDistribution` and `cumulativeShare: Float!` to `CapacityDistributionBin` (the run total, the runs that did not finish inside the simulated horizon, the horizon in days, and the share of the simulation runs that finished on or before each value, from the same Monte Carlo distribution as the percentile days) in the Go-owned SDL (additive; Python never had the types) | superseded |
| `sha256:6e53d73cc690622e183d24c4024ca38ee508803c4fd250616e88a7d7ae3a21f4` | 2026-10-03 | CHAOS-8485, adding nullable `reviewerName` and `authorName` and the opaque `reviewerKey` and `authorKey` to `ReviewEdgeRow`, and deprecation notes on `reviewer` and `author`, in the Go-owned SDL (additive; Python never had them) | superseded |
| `sha256:2d5839ecc2f1352f4b64f812fc4a503976b36deafc5b89058080345a13437dd0` | 2026-10-03 | CHAOS-8114, adding nullable `repoName` and `teamName` to `AIOpportunity` (the catalogue names of the repository and the team an opportunity carries, never the id) in the Go-owned SDL (additive; Python never had them) | superseded |
| `sha256:b91a544c7a7bb1ca09f11ca568cb255dba7f1a2ea36d4d58322cfceb10ef0892` | 2026-10-03 | CHAOS-8113, adding nullable `displayName` and `nameExpected: Boolean!` to `AIWorkflowGraphNodeOut` (a pull request title, a deployment environment, an incident title and status, or a readable issue key, never an id that holds a UUID or an opaque hash; and whether the node type carries a name at all) in the Go-owned SDL (additive; Python never had them) | superseded |
| `sha256:fdff794c3fa3de956e07061645b7494cca33ed760f9405d405c912ae01d3e34b` | 2026-10-03 | CHAOS-8115, adding `hasData: Boolean!` to `OperatingReviewMetric` and `hasPriorData: Boolean!` to `OperatingReviewDelta` (whether each week holds a stored value for the metric, so a stored zero and a missing week differ) in the Go-owned SDL (additive; Python never had them) | superseded |
| `sha256:17ee55f4bbc25e2457d30871714eb8221028eec1f4c22b0a2a3d23187e2f5ebc` | 2026-10-04 | CHAOS-8513, adding the root field `testopsJobFailures` with `TestOpsJobFailuresInput`, `TestOpsJobFailuresResult` and `TestOpsJobFailureGroup` (CI job names that failed in a window, by workflow and job name, with runs, failed runs and the failure rate as a share) in the Go-owned SDL (additive; Python never had it) | superseded |
| `sha256:295e14b15e3f83eeb820fb3cf68c17fccea2fae25098e31418001c396bb0ecd0` | 2026-10-04 | CHAOS-8104, adding optional `evidenceQualityGroupBy` and `evidenceQualityByGroup` with `EvidenceQualityGroup`, the persisted-work-unit group aggregate for theme, subcategory, or work type | superseded |
| `sha256:f00958898f126da77fb5e1d272a92879edabaffb92f0ae1d102e94bbfd0bd7ac` | 2026-10-04 | CHAOS-8497, adding optional exact `keys` to `BreakdownRequestInput`, so related measures can request the same dimension-key set without independent topN cuts | superseded |
| `sha256:e931b3c76732183f508561100c42c8188d160e2bd0d1593e5087f9ebee8ce44c` | 2026-10-05 | CHAOS-8111, adding the root field `coverageBaselines` with `RepoCoverageBaseline` (each repository's own historic coverage baseline, with its measured-day counts) in the Go-owned SDL (additive; Python never had it) | superseded |
| `sha256:eedd1cd00de75fd9bab0e82248261ec10ad219be9b9156359f9af4131eaf140a` | 2026-10-03 | CHAOS-8111, adding the root field `coverageBaselines` and `RepoCoverageBaseline` (each repository mean line and branch coverage over the 30 days before a day, null below 7 days with a value, with the number of days used) in the Go-owned SDL (additive; Python never had it) | superseded |
| `sha256:f06d06c0882b90d27a4d8c16dd0f62754d68c8689c3263671a31d346be611f62` | 2026-10-04 | CHAOS-8541, adding the root field `coverageScopeBaseline` and `ScopeCoverageBaseline` (the coverage baseline of a whole scope: the mean over the 30 days before a day of the mean coverage of the scope repositories of each day, null below 7 days with a value, with the number of days used) in the Go-owned SDL (additive; Python never had it) | superseded by the later Scope SDL byte form |
| `sha256:3a6c671c321e3c56790ee0629a3e22a194dcfea7d29493ec09a2730ac485aa38` | 2026-10-05 | CHAOS-8104, adding optional `evidenceQualityGroupBy` and `evidenceQualityByGroup` with `EvidenceQualityGroup`, the persisted-work-unit group aggregate for theme, subcategory, or work type | superseded by the first combined SDL digest below |
| `sha256:ef3d81523579ddd2a2ac68b5a6052baa599f08ef20e4ef0116038e28fd59d3a8` | 2026-10-05 | CHAOS-8541, retaining `coverageScopeBaseline` while preserving the then-current upstream SDL byte form, including its terminal newline | superseded by the first combined SDL digest below |
| `sha256:5540a56f8a44562174379ccd06cef5c0befe7cb2c3cbb1d96f14f7b43447fd6c` | 2026-10-06 | CHAOS-8104 / CHAOS-8541 union, retaining grouped evidence quality and adding `coverageScopeBaseline` / `ScopeCoverageBaseline` | superseded by the combined Home nullable-coverage SDL digest below |
| `sha256:6718c90eef38eff9f6e0dca83d27395d058dd4256cbb779205f8407879de22e5` | 2026-10-06 | CHAOS-8104 and CHAOS-8497, reconciling the persisted-work-unit Evidence Quality group fields and optional exact `BreakdownRequestInput.keys` with the current TestOps and coverage-baseline SDL | superseded |
| `sha256:37290ae789b51c6478dac1e7ab2df89359b09186a8b08c645e11acd7fbaca3a2` | 2026-10-06 | CHAOS-8104 / CHAOS-8541 / CHAOS-8497 union, retaining grouped Evidence Quality and `coverageScopeBaseline` / `ScopeCoverageBaseline` while adding exact `BreakdownRequestInput.keys` | superseded by the final combined SDL digest below |
| `sha256:5b10829e27fa4521e1d71692da7a422b15ceeb7f34e6aa633415365cabe7a776` | 2026-10-05 | CHAOS-8169, stacked on CHAOS-8541 and adding `MetricDelta.hasData`, `MetricDelta.hasPriorData`, and nullable `HomeResult.constraint` for an empty current window | Superseded by `sha256:da49869e2f628dc7e1a3eb348bbae7a1dd83d98c560120a83bc13ab6997d6343` after CHAOS-8107 added scope confidence. |
| `sha256:da49869e2f628dc7e1a3eb348bbae7a1dd83d98c560120a83bc13ab6997d6343` | 2026-10-05 | CHAOS-8107, adding `HomeScopeDataConfidence` and `HomeResult.scopeDataConfidence` for selected repository-scope coverage and metric-ingestion confidence | Superseded by `sha256:6094c5748d7dfc8a37d0b00604212a0c69b6a30b897af59a0ce91b4a1fccd0b0` after CHAOS-8509 settled nullable Coverage fields. |
| `sha256:6094c5748d7dfc8a37d0b00604212a0c69b6a30b897af59a0ce91b4a1fccd0b0` | 2026-10-05 | CHAOS-8509, making the three `Coverage` percentages nullable when their own denominator is absent while preserving observed numeric zero | superseded by the combined SDL digest below. |
| `sha256:7c25381f53686cb56a5d2ed824ce51d23aa6b0f58b3cf5eeb3fc30de39799696` | 2026-10-06 | CHAOS-8104 / CHAOS-8169 / CHAOS-8107 / CHAOS-8509 reconciliation, retaining grouped evidence quality and the Home nullable-coverage contract | superseded by the final combined SDL digest below. |
| `sha256:dacfd37dbf6949ebe7a3f382180969f924e0e90cc08ae83ce88eb1e650ce4450` | 2026-10-06 | CHAOS-8169, retaining the current grouped evidence-quality and scoped coverage-baseline contract while adding `MetricDelta.hasData`, `MetricDelta.hasPriorData`, and nullable `HomeResult.constraint` for an empty current window | superseded by the scope-confidence union below |
| `sha256:d89f705b9445b9ba6d39de68e5f93f1b08c447758bfb71bd93691cd97593eff9` | 2026-10-06 | CHAOS-8107, retaining the grouped evidence-quality, scoped coverage-baseline, and Home no-data contract while adding `HomeScopeDataConfidence` and `HomeResult.scopeDataConfidence` for selected repository-scope coverage and metric-ingestion confidence | superseded by the final combined SDL digest below |
| `sha256:3f7890a86dafcd403ce87d686ae84187f63d2cef96123c131989bad79c929ce5` | 2026-10-06 | CHAOS-8169 and CHAOS-8497 union, retaining exact `BreakdownRequestInput.keys`, grouped evidence quality, and scoped coverage baseline while adding Home no-data fields | superseded by the scope-confidence union below |
| `sha256:20165b2ec92a2463b420e8060ac4611c5652068701df1bac6f2dc9bace390934` | 2026-10-06 | CHAOS-8107 and CHAOS-8497 union, retaining exact `BreakdownRequestInput.keys`, grouped evidence quality, scoped coverage baseline, and Home no-data fields while adding `HomeScopeDataConfidence` and `HomeResult.scopeDataConfidence` for selected repository-scope coverage and metric-ingestion confidence | superseded by the final combined SDL digest below |
| `sha256:2ee08729ba5ca419c5d54854791bb6e846ee026a9bfec118e0602a9b25cc4f6c` | 2026-10-06 | CHAOS-8513 / CHAOS-8104 / CHAOS-8497 / CHAOS-8169 / CHAOS-8107 / CHAOS-8509 reconciliation, retaining TestOps, grouped Evidence Quality, exact Breakdown keys, Scope, and the Home nullable-coverage contract | superseded by the CHAOS-8102 Home signal-attribution SDL digest below |
| `sha256:04e00d688739d2b0c71b95133ede095955febec1533261b84350ff07de9a9f01` | 2026-10-06 | CHAOS-8516, adding `teamIds: [String!]` to `OperatingReviewInput` and `scope: OperatingReviewMetricScope!` to each served metric | superseded by the combined Operating Review and Breakdown SDL below |
| `sha256:caa469fa462d87008cee7188ed1e723ae4cc37834ff8accdf54791abde0ff298` | 2026-10-06 | CHAOS-8104 / CHAOS-8497 / CHAOS-8516 union, retaining grouped Evidence Quality, `coverageScopeBaseline`, and exact Breakdown keys while adding the Operating Review team-set and metric-scope contract | superseded by the final Home union below |
| `sha256:358ec58640bd6df4e202fc67e958029f67dc0f943cf1957a96c7afef458b4210` | 2026-10-06 | CHAOS-8102, adding nullable `HomeSignal.attribution` with source and confidence distributions for in-window work-item metrics, while retaining TestOps, grouped Evidence Quality, exact Breakdown keys, Scope, Home no-data, scope confidence, and nullable coverage | superseded by the final Home and Operating Review union below |
| `sha256:4870fac23a76a01dba146dc05ad9aadbd0efcc64e81b8a402ab7b962e256d6fa` | 2026-10-06 | CHAOS-8102 / CHAOS-8516 union, retaining Home signal-attribution, TestOps, grouped Evidence Quality, exact Breakdown keys, Scope, Home no-data, scope confidence, and nullable coverage while adding Operating Review `teamIds: [String!]` and per-metric `scope: OperatingReviewMetricScope!` | superseded by CHAOS-8488 below. Was current: Rebuild query-api from these raw SDL bytes and refresh registered documents and captures before candidate proof. Catalog operations are served by `routeswitch.NewCatalogSwitch`; no per-operation routing row is written. |
| `sha256:519fc72f869c52e2cdaabd7eba4dcf59e72a1b7924d35014d9fddde688a5d373` | 2026-10-08 | CHAOS-8488, adding `repos: [RepoHotspot!]!` to `HotspotsResult` and the `RepoHotspot` type (`repoId`, `repoName`, `topFilePath`, `topRiskScore`, `evidenceUrl`: each repository's highest-risk file, read at request time; additive, no table) | superseded by the CHAOS-8906 source-health union below |
| `sha256:6008f0bc1de58a75d49c55c58d4f436fad1fe0fef4ee091d1a22196c079dad18` | 2026-10-08 | CHAOS-8906, adding the root field `sourceHealth(orgId: String!): [SourceHealth!]!` with `SourceHealth` and `SourceHealthFailure` (a member-level read of the sync health of the caller's own org: provider, scope, last successful sync time, last failure time and stage code, no error text) while retaining the `519fc72f` SDL (CHAOS-8488 `RepoHotspot`) | superseded by the CHAOS-8906 description fix below (branch only, never on main) |
| `sha256:582ce15ff42fc8b94c7ccfbb7cf4aa6315ed40e8fcce52901c5fd28ad679654c` | 2026-10-08 | CHAOS-8906, the `6008f0bc` SDL with the `SourceHealth` type description corrected (a row per configuration that is active or carries a failure newer than its last successful sync; every integration with an active configuration shows at least one row). Description text only: no field, argument or type changes | superseded by the CHAOS-8906 root description fix below (branch only, never on main) |
| `sha256:54a0f7d6ee428bc2f8c8ef6329680c8efeb4be94a7b41bdc12655006069335e4` | this revision | CHAOS-8906, the `582ce15f` SDL with the `Query.sourceHealth` description corrected (a row per configuration that is active or carries a current failure; provider is a platform provider or `other`). Description text only: no field, argument or type changes | superseded by CHAOS-8954. Additive: no existing field changes. Rebuild query-api from these raw SDL bytes and refresh registered documents and captures before candidate proof. Catalog operations are served by `routeswitch.NewCatalogSwitch`; the MCP class gains the root `sourceHealth` (enablement is per root, by class routing row). |
| `sha256:340709af6f7b8f1609ea8cb34c676a2882a1fd1b791b75007c08e3834ccf1d5a` | this revision | CHAOS-8954, adding nullable name fields where a payload carried only an id: `repoName`, `teamName`, `subjectTitle` on `AIAttributionEvidenceRow` and `AIGovernanceViolationRow`, `ruleName` on `AIGovernanceViolationRow`, `AliasSuggestion.suggestedCanonicalName`, `TestOpsRiskQuadrantPoint.name`, `ImproveOpportunity.entityDisplayName` (Go-owned SDL; Python never had them; a field with no stored name is null, never the id) | superseded by CHAOS-8981. Additive: no existing field changes. One served-digest move for the whole change: acr re-vendors this digest first; the routing rows key on the schema/class, so carry them over before the roll. |
| `sha256:1300e1b849e1f24d84fd42b940828472707935063d2f93836594bbdd2faffd1a` | 2026-10-09 | CHAOS-8981, adding the nullable field `rateState: String` to `MetricDelta` and to `OperatingReviewMetric`: why change failure rate has a value or not (`measured`, `unknown_no_incident_evidence`, `not_applicable_no_deployments`; null when the window holds no stored counts and for every other metric). Go-owned SDL | Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The change is additive, so it needs nothing on a roll (see the two cases below this table). The web copy of the SDL and the web rendering of the state follow in the web ticket. |
| `sha256:608a6270255afcbd86fde5889e67102b3cb22b49280c77a53102269e6f2d60a6` | 2026-10-10 | CHAOS-9063, making the field `deltaPct` of `MetricDelta` nullable (`Float!` to `Float`): it is null when the prior window holds a measured 0 and the current value is not 0, because a percent change against zero is undefined. | Not additive for a typed client: a client that decodes `deltaPct` as a non-null number must accept null. The registered `home` documents are unchanged. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:680ab72b8311d47aeaf3ce503b43ddb6d27379b0e853302290dbe4085c5d46b5` | this revision | CHAOS-9072, adding the nullable field `rateCoverage: Float` to `MetricDelta`: the coverage of the pull request rework ratio, from 0 to 1 (the merged pull requests with review data from a provider that stores a changes-requested review, over all merged pull requests with stored counts; 0 when none has such review data; null when no pull request merged, when the window holds no stored counts, and for every other metric). Go-owned SDL | Current. Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The registered `home` document gains the field and the earlier text stays registered as a legacy text, so a client built against either is served. The change is additive, so it needs nothing on a roll (see the two cases below this table). The web copy of the SDL and the web rendering of the coverage follow in the web ticket. |
| `sha256:5e786cbcd6d7d92de86d30ea4880d56499eb95adce3eb907a73ef6aafbf8e953` | this revision | CHAOS-6545, adding the nullable field `coverage: Float` to `CompoundingRiskPoint` and to `HomeSignal` (the Home risk signal): the share of the score's weight that was present (the score is now the weighted mean over the inputs that have data, null only when none has). Go-owned SDL, additive; Python never had it. | current |
| `sha256:0faa6eb033aa32c7793dc547a778649379afb75db53606d37637e0bac46938a0` | this revision | CHAOS-9093, adding the nullable field `repoFilterApplied: Boolean` to `MetricDelta` and to `HomeSignal`: whether the request's repository filter (a repo-level scope, or what.repos) narrows the metric (false only for a team-keyed metric; a repository metric whose named repositories resolve to nothing is true and has no data); null when the request names no repository. | Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The registered `home` document gains the two lines; the previous text stays registered as a legacy text. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:dfe2aa7e7e5754a4c5c3b7dc7aa44b42cece35629bcebec0ec0173c56e27ceb5` | this revision | CHAOS-9072, the description of `MetricDelta.rateCoverage` and what the field serves: the denominator is the merged pull requests of EVERY stored day of the window (a day stored before the review counts existed is in the denominator only), no longer those of the days that hold counts. No field, argument or type changes. | Current. A client reads a lower value for a window that is partly not counted, which is the purpose. The registered `home` documents are unchanged. The change is additive, so it needs nothing on a roll (see the two cases below this table). The web copy of the SDL follows in the web ticket. |
| `sha256:61c070f047a846451df142bd38fe7bea4850a21b05d5ce98a2aa998df9521189` | this revision | CHAOS-9111, descriptions only: `MetricDelta.deltaPct` is null whenever a percent has no meaning, which now includes a window with no stored value (it was 0), and the same for `OperatingReviewDelta.percent` (`hasPriorData` description). No field is added or removed, no type changes. | Description only |
| `sha256:a5bb8eca55047d939f39fc3317e0bb016a485fb79d5f42b0c440786cfa8ac45b` | this revision | CHAOS-9094, adding the nullable fields `repoLinkState`, `repoLinkBasis`, `repoLinkMultiRepoItems` and `repoLinkCoverage` to `MetricDelta` (and the types `RepoLinkBasis` and `RepoLinkCoverage`): how cycle_time, throughput, wip_saturation and blocked_work were served under a repository filter, through the items linked to the repository's pull requests; `repoFilterApplied` description updated. | Additive |
| `sha256:c00c3c65aa6bdbe476b515549be17868f5a39f5e41aa2f106b08cc9f9cb4b462` | this revision | CHAOS-9098, adding the nullable field `filterEmptyReason: String` to `HomeResult`: why the repositories the request names (a repo-level scope's ids, or what.repos) matched nothing, one value for the whole answer: `repository_not_in_team` (every named repository exists and none is held by the selected teams) or `repository_not_found` (a named repository resolved to nothing and no named repository matched); null when the request names no repository and whenever something matched (also when only part of the named repositories is in the team or resolves, and when the window has no rows). | Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The registered `home` document gains the line; the previous text stays registered as a legacy text (V9). The same values are served by the REST Home answer as `filter_empty_reason`, after the frozen fields. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:6274c9d9d153ae81c635c5e2843148d4753f42d559ecf047f89303c49dc2ff79` | this revision | CHAOS-9630, adding the nullable field `changeFailureEvidence: ChangeFailureEvidence` to `MetricDelta` (Home) and to `OperatingReviewMetric`, and the type `ChangeFailureEvidence` (`basis`, `deployments`, `deploymentsWithStatus`, `coverage`, `unknownReason`): what a change failure rate stands on, from the rule of CHAOS-9621: the evidence basis (`status`, `incident` or `both`), the deployments D, the deployments with a final status K, their coverage K / D and, when there is no rate, the unknown reason (`not_collected`, `no_deployments_in_window` or `deployments_without_outcome`). Served for change failure rate whatever its state; null for every other metric. | Current. Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The registered `home` and `operatingReview` documents gain the selection; the previous texts stay registered as legacy texts (Home V10, OperatingReview V4). The REST Home and `/explain` bodies are unchanged. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:adc182efbdd7656456b59fb2863b2671865ac88137aff2e762e88591fd0798e8` | 2026-10-14 | CHAOS-9604, changing the count fields of the AI impact types from `Int!` to `Float!` (`AIComparisonSide`, `AIImpactBucketRow`, `AIImpactBucketTotals`, `AIImpactScopeRollupRow`, `AIImpactSummary`, `AIReviewLoadRow`, `AIRiskBreakdownRow`): a co-owning team holds a share of a repository's pull requests (D5988), so a count can be a fraction. No field is added or removed. | superseded |
| `sha256:61c902ddf9d1ba635cb381080f7af036eef0274260362a2e485ff4753d1378dd` | this revision | CHAOS-9695, removing the `LOC` value of the `SankeyValueUnit` enum (the Sankey unit is `WORK_UNITS` only; the Investment contract offers no lines of code). No field is added; one enum value is removed. | A client that sends or reads `SankeyValueUnit` `LOC` must stop (web follows in its own change). |
| `sha256:01da073a54d964e5fae38b3760b5ed01755030be4a06add78b380fcb828089bf` | 2026-10-15 | CHAOS-9736, adding the enum `TimeseriesScope` (DIMENSION, ORG) and the non-null field `TimeseriesResult.scope`: DIMENSION for a series of the requested dimension, ORG for the one org-level series of PIPELINE_SUCCESS_RATE and COVERAGE_LINE_PCT (non-investment path), a true org rate from the stored counts over all repositories of the org. | Additive: a client that does not select `scope` is not affected, so nothing changes for it: the ORG series is served only to an operation that selects `scope`. Such an operation is a new document text, and query-api's registered-document map (`query_route.go`, digestByOperation) must carry it before the web sends it: an unregistered text is refused with 404. The web copy of the SDL follows in the web ticket. |
| `sha256:6bcbab244bdc79378cb8e4d0348be513467883a9e7fc7ca0c41e1d3112630885` | 2026-10-15 | CHAOS-9817, adding the nullable field `priorValue: Float` to `MetricDelta` (Home): the value the comparison window stored, in the unit and scale of `value`, read by the query that sets `hasPriorData`. Null exactly when `hasPriorData` is false; a stored zero is 0. | Superseded. Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The registered `home` document gains the selection right after `hasPriorData`; the previous text stays registered as a legacy text (Home V11). The Home signal's `priorValue` string is now this measured value too (it was back-solved from the current value and the percent, so it was missing at -100 % and could carry float drift). The REST Home body is unchanged. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:f6b76a374d63fe33897da78b25dd3c054d142977356919e7c26d41885279eeb8` | 2026-10-15 | CHAOS-9619, adding the `MeasureInput` value `ISSUE_SIZE` (Investment measured by work-unit issue size, D5999: the sum of the story points of a unit's issues, an unsized unit counts 1, lines of code never), the `SankeyValueUnit` value `ISSUE_SIZE` (the unit of a Sankey read in `ISSUE_SIZE`), and the nullable fields `SankeyCoverage.sizingCoverage` (share of the window's work units that carry a size) and `SankeyCoverage.unsizedUnitCount`. | Current. Additive: a client that sends `COUNT` and selects neither new field is not affected. The web's new `InvestmentFull` text (selecting the two coverage fields) is registered; the previous text stays registered as legacy. |
| `sha256:13ebac7fb0c2f1281354b100f8ed8bc098b60e6997d0268be688dc4a58e6fa4a` | this revision | CHAOS-9797, changing only the description of `TimeseriesResult.scope` (ORG): it now names TEST_FLAKE_RATE with PIPELINE_SUCCESS_RATE and COVERAGE_LINE_PCT, which already serve an ORG series (`internal/queryapi/analytics/timeseries.go` `orgRateTerms`). No field, enum value or type changes; clients are not affected, the text is documentation in introspection only. | Description only: a client reading the schema text sees the corrected list; no operation or response changes. |
| `sha256:742865f7b26158649c84e2b56290a12c377dea7f3774c1dc882ee6c2f1714b13` | 2026-10-16 | CHAOS-8573, adding the nullable field `driver: String` to `HomeSignal`: one sentence on where the signal's move appears largest ("<Metric> appears to have moved most in A, B and C."), built from the display names of the top three drivers of a metric signal with a stated, non-zero move, with one hedge word; null on any other signal and when no driver has a name. | Superseded. Additive: no existing field, argument or type changes; a client that does not select the field is not affected. The registered `home` document gains the selection right after `repoFilterApplied` in `signals`; the previous text stays registered as a legacy text (Home V12). The REST Home body is unchanged. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:a4f3994c2c17cc89af006eaf7d8750a717764ebae1d27192357097540eb67892` | this revision | CHAOS-9624, adding to `ReworkThemeAllocation` (the Home investment tile) the non-null `measure: SankeyValueUnit!` (`WORK_UNITS` for COUNT, `ISSUE_SIZE`), the non-null `denominator: Float!` (the total `allocationPct` divides by; `allocation` is the numerator) and the nullable `sizingCoverage: Float`, `unsizedUnitCount: Int`, `workUnitCount: Int` (the sizing of the work units behind the tile; null unless `measure` is `ISSUE_SIZE`, and null when the window holds no unit: not measured, never 0). | Additive: a client that selects none of the new fields is not affected. The registered `home` document gains the five selections right after `churnLoc`; the previous text stays registered as a legacy text (Home V13). The REST Home body is unchanged. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:70c727ac76a2203a8f5a48378f9d9911bbd1275d52db2a6f625ceed2ee72c821` | 2026-10-23 | CHAOS-9873, adding the type `OperatingReviewSizing` (`measure`, `sizingCoverage`, `unsizedUnitCount`, `workUnitCount`) and the nullable field `sizing: OperatingReviewSizing` to `OperatingReviewSection`: the measure the Investment section is read in and how much of it is sized (D6027, D6032). ISSUE_SIZE weighs each work unit by its issue size, an unsized unit counts 1 (D5999); the sizing fields are read over the week's units and are null unless the measure is ISSUE_SIZE and the week holds a unit (not measured, never 0). | Current. Additive: a client that does not select the field is not affected. The registered `operatingReview` document gains the selection right after `worsened`; the previous text stays registered as a legacy text (OperatingReview V5). Only a document that selects the measure and the whole sizing reads the investment section in ISSUE_SIZE (metric unit "issue size"); every other text reads it in work units, unchanged in value. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:6d40791c0e2a28c2e0284a3330d1b30ddc3e9b24d397d9ceb237c398d4cd106c` | before 2026-11-04 | CHAOS-10351, adding the nullable field `uncategorizedCount: Int` to `EvidenceQualityStats`: the units of the window under the evidence gate (too little text), which the theme and subcategory mix leaves out while `total` still counts them; null when the window has no unit. | superseded |
| `sha256:57fc443d803a7da9dace1631e28b84d783d8d7df4de33ac79016e5dc3298218c` | before 2026-11-14 | CHAOS-12999, adding the nullable field `sizedUnitCount: Int` to `EvidenceQualityStats`: the categorized units of the window (not under the evidence gate) that carry a positive issue size; null when the window has no unit. | Additive: no field is removed or retyped, so no consumer breaks. The change is additive, so it needs nothing on a roll (see the two cases below this table). acr vendors the schema: its catalogue refresh follows. |
| `sha256:618a161ac9944700f79a06cfe3cd3b53d977341fe2eaa4375b3009293f8d1ac5` | 2026-11-14 | CHAOS-13707, the description of `HomeResult.filterEmptyReason` only: an unresolved service or developer scope (its ids name nothing) answers no rows and says `service_not_found` or `developer_not_found`; the repository values and the null cases are unchanged. The previous text (the CHAOS-9098 description, which ended at "Filters AND and never widen.") stays registered as a legacy text. The same two values are served as `filter_empty_reason` by the REST Home answer (both) and the REST heatmap answer (`service_not_found`; the individual heatmap keeps its 404). | Descriptions only: no field, argument or type changes, and the field stays a nullable String; a client that has no text for a new value shows its neutral fallback (web #1984, live in web b540a244). The change is additive, so it needs nothing on a roll (see the two cases below this table). acr vendors the schema: its catalogue refresh follows. |
| `sha256:eb5eaa4723c2d4ce06e3b631c18fd5a01ad7d3cdd86aaf72302f2e55df4c7707` | 2026-11-15 | CHAOS-13773, adding the root field `testopsTestWindow` with `TestOpsTestWindowInput`, `TestOpsTestWindowResult`, `TestOpsTestCoverage` and `TestOpsTestCaseCounts` (the share of completed CI runs that report tests, and the weighted pass, failure and flake rates of a window) in the Go-owned SDL (additive; Python never had it). | Additive: one new root field and four new types; no field is removed or retyped. The change is additive, so it needs nothing on a roll (see the two cases below this table). acr vendors a curated catalogue and does not list the field, so Ask Dev cannot read it until a catalogue edit. |
| `sha256:76218f99d03ba1ca80c91c8d45c1ecf38570f2c139d27593415734c096fb6ec7` | 2026-11-15 | CHAOS-13868, adding the nullable field `filterEmptyReason: String` to `AnalyticsResult`, `TestOpsTestWindowResult` and `TestOpsJobFailuresResult`: the reason of an empty answer for a team scope, set by the server (`team_owns_no_repository`: the selected teams own no repository); and the description of `TimeseriesScope` only: it names the ten measures that carry an ORG series after the pooled P95 and queue-time series (the text before listed three). | Additive: three new nullable fields; no field is removed or retyped. The change is additive, so it needs nothing on a roll (see the two cases below this table). The four TestOps web documents (pipeline, coverage, job failures, test window) gain a registered text that selects the field; the texts before stay accepted as legacy texts. acr vendors a curated catalogue and does not list these fields. |
| `sha256:5eb400e85c4c138499225758666609301e9ae8dcf75ddb33b210c6d9f83c8134` | 2026-11-18 | CHAOS-13977, adding the nullable field `degradedReason: String` to `OperatingReviewMetric` and to `OperatingReviewDelta`: READ_FAILED when a read the week's value depends on failed (hasData / hasPriorData false, a 0 placeholder, no partial value of a two-read metric), null otherwise; a cancelled request is not a failed read. The descriptions of `OperatingReviewMetric.hasData` name the field. | Additive: two new nullable fields; no field is removed or retyped. The registered `operatingReview` document gains `degradedReason` after `changeFailureEvidence` in `metrics` and after `hasPriorData` in `delta`; the previous text stays registered as a legacy text (OperatingReview V6). The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:a40389d46ba8a93df4f9fc5567a99f4fea88417043e349592d663b40be6e4b6f` | 2026-11-18 | CHAOS-8167 and CHAOS-8172, adding the enum `ThroughputBacklogState` (MEASURED, STALE, NO_ROWS, SUPPLIED), the field `backlogState: ThroughputBacklogState!` and the nullable field `backlogAsOfDay: Date` to `ThroughputForecast`, and `grainCount: Int!` to `ThroughputEstimateCoverage`: how a backlog was found (STALE when the newest work-item day of a key is before the window start, today minus historyWeeks weeks; the sum is kept) and how many coverage grains a coverage answer is read from (0 = no coverage row). | Additive: one new enum and three new fields; no field is removed, retyped or changes value. The registered `throughputForecast` document gains `backlogState` and `backlogAsOfDay` after `backlogSize` and `grainCount` after `estimateCoverage.backlogSize`; the previous text stays registered as a legacy text (ThroughputForecast V1). The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:43e6945c1138408e7d97be2b185ec818f98765acac7b06798820e8df42b62e20` | 2026-11-18 | CHAOS-14001, adding the field `qualityDragPartial: Boolean!` to `TestOpsRiskResult`: true when any repository row of the latest quality-drag day has a failure-rework, flake-investigation, queue-wait or retry-overhead part that was not measured. | Additive: one new field; no field is removed or retyped. The registered `testopsRisk` document gains `qualityDragPartial` after `qualityDragBreakdown`; the text it had before stays registered as a legacy text, so a web build still sending it keeps working. A web build that sends the new text needs a query-api that serves it: roll query-api first. |
| `sha256:c3340e3a18800084eb8eccee7c7bb916153cc5ef6a6c4ae07ce35e85d0c8a4d7` | this revision | CHAOS-14142, adding the nullable field `degradedReason: String` to `ThroughputForecast`: STALE or NO_ROWS when the backlog read is stale or found no work-item row (the `backlogState` value), null when `backlogState` is MEASURED or SUPPLIED, so a client discloses a partial answer from one served reason field. | Additive: one new nullable field; no field is removed or retyped. The registered `throughputForecast` document gains `degradedReason` after `backlogAsOfDay`; the previous text stays registered as a legacy text (ThroughputForecast V2), and V1 stays accepted. The change is additive, so it needs nothing on a roll (see the two cases below this table). |
| `sha256:27f44e2691489a7432b7e5deab394fe6ff76e8fbf1910437f5bcfa38fd9c1244` | this revision | TestOps report completeness, adding the type `TestOpsReportCompleteness` (`reportRuns`, `partialRuns`, `unmarkedRuns`, `unmeasuredDays`, all `Int!`) and the field `reportCompleteness: TestOpsReportCompleteness!` to `TestOpsTestWindowResult`: of the runs behind the window's case counts, summed over its measured repository days, the runs read as partial (a counted or the newest attempt has a completeness row that names a lost report) and the runs with no completeness mark, and the repository days stored before the counts (not measured, never read as complete). | Additive: one new type and one new field; no field is removed or retyped. The registered `testopsTestWindow` document gains `reportCompleteness` after `filterEmptyReason`; the text it had before stays registered as a legacy text (TestOpsTestWindow V2), so a web build still sending it keeps working. A web build that sends the new text needs a query-api that serves it: roll query-api first. |
| `sha256:7f8167568a634f87d77d4c28e9fb34efa17078cbff1b5d950b5e0e334d4f26b3` | this revision | Coverage baselines, text only: the descriptions of `lineBaselinePct` and `lineDays` on `RepoCoverageBaseline` and `ScopeCoverageBaseline` say that line coverage is pooled (covered lines over total lines of the counted days; a day with a percent but no line counts is in neither sum; the scope value is one ratio over every counted repository day, and its days are the days with at least one counted repository day), and the `branchBaselinePct` descriptions state the branch mean rule in their own words instead of pointing at the line rule. | Description text only: no type, field, argument or nullability changes, and no registered document text changes, so it needs nothing on a roll. The served line values change with the same build (pooled instead of a mean of day percents); the field shapes do not. |
| `sha256:963a889d2e612b923be407d9191aed05ef5b9bc9d5d6dd758e5a238e20185667` | this revision | CHAOS-14219, description text only: the `branchBaselinePct` and `branchDays` descriptions of `RepoCoverageBaseline` and `ScopeCoverageBaseline` say the branch baseline is pooled over the stored branch counts (branches covered over branches total), no longer a mean of stored percentages. | No field, type or argument is added, removed or retyped; only description text changes. The registered documents are unchanged, so no legacy text is needed. The served value of the branch baselines changes (pooled over counts; null until counts are stored). |
| `sha256:014c359b3821338f2cf9daa3410fe228ad416510e9357e19a40077b544a7520e` | this revision | Newest-day fields of the forecasts: the enum `NewestDayState` (MEASURED, STALE, NO_ROWS); `state: NewestDayState!`, `asOfDay: Date!` and `grainCount: Int!` on `ThroughputStaleWip`; `state: NewestDayState!` and `asOfDay: Date` on `ThroughputEstimateCoverage`; `wipCongestionState: NewestDayState!`, `wipCongestionAsOfDay: Date` and `wipCongestionGrainCount: Int!` on `ThroughputForecast`; `backlogState: NewestDayState` and `backlogAsOfDay: Date` on `CapacityForecast`; and descriptions on `ThroughputStaleWip.p50AgeHours`/`p90AgeHours`, `ThroughputEstimateCoverage`, `ThroughputForecast.wipCongestion` and `CapacityForecast.backlogSize`. A value read from each key's newest day now says how those days stand against the window start (STALE when a key's newest day is before it) and which day is the oldest of them. | Additive: one new enum and twelve new fields; no field is removed or retyped and no served value changes. Stored capacity forecasts serve null for the two capacity fields. The registered `throughputForecast`, `capacityForecast` and `capacityForecasts` documents gain the new selections; the previous texts stay registered as legacy texts (ThroughputForecast V3, CapacityForecast V3, CapacityForecasts V1). query-api serves every registered operation at any digest, so nothing has to be carried on a roll. acr vendors the schema: its catalogue refresh follows. |
| `sha256:2d27e3b65eb7a8dd3629ed38fa4b32a92e56138083357f80cb240dfb468dd7aa` | this revision | CHAOS-13814, adding the optional fields `repoIds: [String!]` and `teamIds: [String!]` to the input `TestOpsRiskInput`, in the form of `TestOpsTestWindowInput`: the repositories (by id or full name) and the repositories these teams own (`team_repo_ownership`, as of now) that `testopsRisk` is read over. | Additive: both fields default to null, so a document that sends neither is served as before, with the same SQL. The registered `testopsRisk` document sends `$input` whole, so its text and digest are unchanged and no legacy text is needed. |
| `sha256:89d6994d1bc637fabfa6ea56a499d3bf6b896584a686856851e25a7b73d8753c` | this revision | Merge of two additive changes, no schema change of its own: the optional input fields `repoIds` and `teamIds` of `TestOpsRiskInput` and the newest-day fields of the forecasts (the two rows above). | Additive on both sides; no field is removed or retyped, no registered document changes. |
| `sha256:b7f058e4632396698088646723a3125f33c7349f306b2978da3aae73d1d47202` | this revision | CHAOS-14629, adding `reviewBottleneckState: NewestDayState!` and `incidentLoadState: NewestDayState!` to `ThroughputForecast`, beside `reviewBottleneck` and `incidentLoad`: MEASURED when the read found a row in the window, NO_ROWS when it found none (or no throughput history ran), so the served value 0 of an overlay is told apart from a measured 0. Never STALE. | Additive: two new non-null fields; no field is removed or retyped (`ThroughputRiskOverlay.value` stays `Float!`) and no served value changes. The registered `throughputForecast` document gains the two selections; the previous text stays registered as a legacy text (ThroughputForecast V4). query-api serves every registered operation at any digest, so nothing has to be carried on a roll. acr vendors the schema: its catalogue refresh follows; its registry and operation pins keep working. |
| `sha256:66526bc8c1838e84fab3217f2dc0c6c59bf9e2d1361e0890061afa4f5ec37138` | this revision | CHAOS-14628, adding the field `developerState: NewestDayState!` to `CognitiveLoadSignal`: one state for the three developer fields of that day (`prInterruptionLoad`, `contextSpreadCount`, `reviewRequestLoad`). MEASURED when a developer row exists that day (a 0 is a measured 0); NO_ROWS for a day with team rows only, whose 0 values are not a measurement. STALE is not used for this field. | Additive: one new field; no field is removed or retyped and no served value changes (the three developer fields stay `Float!`, 0 on a team-only day). The registered `cognitiveLoad` document gains the selection `developerState`; the previous text (web's `COGNITIVE_LOAD_QUERY` and acr's catalogue document, digest `dcdfb269…`) stays registered as a legacy text, so web and acr keep working while they roll. query-api serves every registered operation at any digest, so nothing has to be carried on a roll. acr's own operation catalogue is not changed; its vendored schema refresh follows. |
| `sha256:d52f47a3292331724ae9038bf95b2efb301cfa820718c12848d3eb0357d1d0d0` | this revision | CHAOS-14638, adding the nullable `day: String` to `AIReviewLoadRow` in the Go-owned SDL: the calendar day of each `aiReviewLoad.daily` row; `byBucket` rows leave it null. | Additive; no field is removed or retyped. The registered `aiReviewLoad` document now selects `daily.day`; the old text stays accepted as a legacy digest. |
| `sha256:ec82d672ec74bdcf6a105fba75f1a2fa6a9f51249bb76063b31c69ea2c34d369` | this revision | CHAOS-14644, `Query.dataHealth(team: ID!)` becomes `dataHealth(team: ID)`: the team is optional. No team is org-wide; an id that is not an active team of the org is refused with BAD_USER_INPUT. | Additive: a document that sends `$team: ID!` stays valid. The four dataHealth documents are registered again without the team (CHAOS-14645 wire form); the texts that sent a team stay registered as legacy texts. |
| `sha256:ea378e8d0d5ca23776a88585d7f9bdbcffdd257f872d36b4d8a54ee364088a0d` | this revision | CHAOS-13870, the description of `HomeResult.filterEmptyReason` only: a team scope that names no repository and whose teams own no repository (`team_repo_ownership`, as of now) says `team_owns_no_repository`, the TestOps word; every repository metric is then empty, and the work-item metrics (stored team column) are not changed by it. The other values and null cases are unchanged. The same value is served as `filter_empty_reason` by the REST Home answer, the REST quadrant answer at the repository grain and the REST heatmap answer for the repository-keyed metrics. | Descriptions only: no field, argument or type changes, and the field stays a nullable String; a client with no text for the value shows its neutral fallback. The registered documents are unchanged, so no legacy text is needed. query-api serves every registered operation at any digest, so nothing has to be carried on a roll. acr vendors the schema: its catalogue refresh follows. |
| `sha256:f1b1c6931b9c75905e19ca8e184f5d66fae1d19ea4ff1da98c941a0161299ac6` | this revision | CHAOS-9400, adding the nullable fields `mergedPrs30d: Float`, `reviewedPrs30d: Float` and `reviewShare30d: Float` to `CompoundingRiskComponents`: the stored 30-day review window behind `reviewLatencyP90h` (pull requests merged, of them with a first review, and reviewed over merged). Null when the row holds no window; the share is also null when nothing merged. A team row's counts can be fractional (owner share). | Additive: no field is removed or retyped and no served value changes. The registered `compoundingRisk` document gains the three selections; the previous text stays registered as a legacy text (CompoundingRisk V2, digest `6bb6a6de…`, the text the web and acr's catalogue send), so both keep working while they roll. query-api serves every registered operation at any digest, so nothing has to be carried on a roll. The web schema copy and wire text follow in the web sync change. |
| `sha256:003af269778a1797112ee59b98a5b7a70506b3b85aff7384e76e27abb96ea5fa` | this revision | CHAOS-14502, adding the nullable field `filterEmptyReason: String` to `TestOpsRiskResult`, as on `testopsTestWindow` and `testopsJobFailures`: `team_owns_no_repository` when `teamIds` selects teams that together own no repository (`team_repo_ownership`, as of now); null with no team scope and when the selected teams own a repository. Its one ownership statement is sent only when the operation selects the field. | Additive: one new nullable field; no field is removed or retyped. The registered `testopsRisk` document gains `filterEmptyReason`; the text before stays registered as a legacy text (TestOpsRisk V3), so a web build still sending it keeps working. query-api serves every registered operation at any digest, so nothing has to be carried on a roll. acr vendors the schema: its catalogue refresh follows. |
| `sha256:6d9c1c9546682d8aeecce34002a66f5fc10651606e76da9bc625bba7de9d51ec` | this revision | CHAOS-14020, adding five values to the enum `MeasureInput`: `PIPELINE_COMPLETED_RUNS` (succeeded + failed), `PIPELINE_CANCELLED_RUNS`, `PIPELINE_SKIPPED_RUNS`, `PIPELINE_UNFINISHED_RUNS` and `PIPELINE_UNFINISHED_STALE_RUNS`: pipeline run counts summed over the newest daily row of each repository-day of `testops_pipeline_metrics_daily`; a bucket with a row stored without the count (before ClickHouse migration 155, not yet recomputed) is null for the skipped, unfinished and stale counts, never 0. Each has an ORG series (the org's sum); the `TimeseriesScope` description names them. | Additive for a client that sends: no field, argument or type is removed or retyped, and no registered document text changes (the measures travel in variables). A client that reads `MeasureInput` by introspection or vendors the schema sees five more values: acr re-pins its ops contract (operation policy measure list, MCP operation catalogue), and web copies the schema, runs codegen and widens its measure enum (CHAOS-14021). The values are served only after the query-api roll. |
| `sha256:262ca0083284bfd33cef612f945d2bbfd97ac0957f600cc5998c0c3f7249bd0c` | this revision | Adding the nullable field `doublySeen: [DoublySeenDay!]` to `CapacityForecast` and `ThroughputForecast`, and the type `DoublySeenDay` (`day: Date!`, `items: Int!`): per day of the throughput history of a team set (two or more teams), the completed items that two or more teams of the set own; a day read before the team-set rows were stored has no entry. Null for one team, for no team and on a stored forecast (`capacityForecasts`). | Additive: no field is removed or retyped, and no registered document text changes (no document selects the field). The web schema copy and generated types follow in the web sync change; acr vendors the schema: its catalogue refresh follows. query-api serves every registered operation at any digest, so nothing has to be carried on a roll. |
| `sha256:5395e5d4c96093bcecf1e7bcc19c343415167b3abb75f8210260c84f1bfb3a47` | this revision | CHAOS-14387, adding the field `releaseConfidencePartial: Boolean!` and the field `releaseConfidenceUnknownFactors: [String!]!` to `TestOpsRiskResult`: which of the factors coverage, flake, pipeline and tests the release confidence was built without (unknown in at least one repository row of the latest day with a value). | Additive: two new fields; no field is removed or retyped. The `testopsRisk` registered document selects both, so the text web sent before becomes a legacy text and stays accepted. The web schema copy and generated types follow in the web sync change; the web query text follows only after the query-api roll. acr vendors the schema: its catalogue refresh follows. |
| `sha256:0193f1f28e733fa9c3eea8650d6672759791ba10fc5890a4e623ccebc1e6e6aa` | this revision | CHAOS-14847, adding the field `testReportCompleteness: TestOpsReportCompleteness!` to `TestOpsRiskResult` (the type of `testopsTestWindow`): the runs behind the test pass rate of the release confidence, summed over the live repository rows of the latest day that has one. `partialRuns` and `unmarkedRuns` are of `reportRuns`; `unmeasuredDays` counts the repository rows of that day with a test pass rate and no counts (stored before them), which are not measured and add no run. All 0 when there is no release confidence. | Additive: one new field; no field is removed or retyped. The `testopsRisk` registered document selects it after `filterEmptyReason`; the text before (V5) stays accepted as a legacy text. Roll: query-api only. Rows stored before the counts read as unmeasured until their day is recomputed. |
| `sha256:bd925a74112ad8816ff0463df589904e6cb1647576b90eddf2af9c5e2040bbd5` | this revision | CHAOS-14845, adding the nullable field `reportCompleteness: TestOpsReportCompleteness` to `TimeseriesBucket`: for TEST_PASS_RATE, TEST_FAILURE_RATE, TEST_FLAKE_RATE and TEST_SUITE_DURATION_P95 on the non-investment path, the partial runs, unmarked runs and unmeasured repository days of the bucket's live repository days of `testops_test_metrics_daily` that the series covers; null for every other measure (not applicable). The descriptions of `TestOpsReportCompleteness` and its `unmeasuredDays` now name a bucket as well as a window. | Additive: one new nullable field; no field is removed or retyped. No registered document selects it yet (the web and acr TestOps documents select `date` and `value`), so nothing changes for a client on a roll. Roll: query-api only. |
| `sha256:01a418c4f31a5c659e7ed5e52ac6dfb646bbbbebd9026e1e340b019a820c3cd9` | this revision | CHAOS-14866, adding the nullable field `reportCompleteness: TestOpsReportCompleteness` to `BreakdownItem`: for TEST_PASS_RATE, TEST_FAILURE_RATE, TEST_FLAKE_RATE and TEST_SUITE_DURATION_P95 on the non-investment path, the partial runs, unmarked runs and unmeasured repository days of the item's live repository days of `testops_test_metrics_daily` in the window; null for every other measure (not applicable). The descriptions of `TestOpsReportCompleteness` and its `unmeasuredDays` now name an item as well. | Additive: one new nullable field; no field is removed or retyped. No registered document selects it yet (the web and acr TestOps documents select `key`, `value` and `label`), so nothing changes for a client on a roll. Roll: query-api only. |

On a roll, query-api serves an operation only for a document text it has registered: the registered current text and the legacy texts in `legacyDigestsByOperation`. It matches the digest of the sent text exactly (`operationForDocument`, `internal/queryapi/server/query_route.go:7608`). Any other text is not registered and gets 404 (`query_route.go:7386-7391`), and the client falls back silently. So there are two cases:

- An additive schema change that the clients do not select needs nothing on a roll.
- A changed client document must be registered first, current text plus legacy texts, in ops, and must roll before the web or acr client that sends it merges.


## Tools pod (operator image)

`ghcr.io/full-chaos/dev-health-go-api-tools` (`docker/go-api-tools.Dockerfile`)
carries the `dho` operator binary on `PATH` (spec S1, CHAOS-6280 folded
`go-api-routing`, `go-api-prove` and
`mint-edge-token` into its `goapi` and `mint` verbs), the registrydump
documents dump generated from the SAME commit at build time
(`/app/go-api/documents.json`), and the checked-in operation catalog at its
`DefaultCatalogPath` relative to the image's working directory
(`/app/go-api/contracts/graphql/v1/go_api_operations.json`) --
`dho goapi routing`'s `-catalog` flag needs no override, and neither does
`carry`'s `-documents` flag, whose default is that same baked-in dump,
**when run from the image's own WORKDIR (`/app/go-api`)**. `bigboy-cut.sh`
runs the tools image through `venue-tools`, whose compose service
overrides `working_dir` to `/work` (a host-mounted scratch dir, always
empty), so those relative defaults never resolve there -- `CARRY_ARGS`
points `-catalog`/`-documents` at the same files by their absolute,
image-baked path instead (still the tools image's own catalog/documents,
never a separately fetched copy). Either way, the image's own binary is what says
which documents the deployment it was built from will register.

The runtime base is a small Debian, not distroless: this image doubles as
the operator's one-off Pod for running both binaries by hand, and a
distroless runtime has no shell to `kubectl exec` into. The image sets no
`ENTRYPOINT` and defaults `CMD` to `sleep infinity`, so a plain
`kubectl run` keeps the Pod alive and a command after `--` replaces `CMD`
outright instead of trailing a fixed entrypoint binary:

```bash
kubectl run dev-health-go-api-tools-oneoff \
  --image=ghcr.io/full-chaos/dev-health-go-api-tools:sha-<COMMIT> \
  --restart=Never \
  --overrides='{"spec":{"containers":[{"name":"dev-health-go-api-tools-oneoff","image":"ghcr.io/full-chaos/dev-health-go-api-tools:sha-<COMMIT>","command":["sleep","86400"],"env":[{"name":"GO_API_ENVELOPE_PRIVATE_KEY","valueFrom":{"secretKeyRef":{"name":"dev-health-ops","key":"GO_API_ENVELOPE_PRIVATE_KEY"}}},{"name":"JWT_SECRET_KEY","valueFrom":{"secretKeyRef":{"name":"dev-health-hs256","key":"JWT_SECRET_KEY"}}},{"name":"POSTGRES_URI","valueFrom":{"secretKeyRef":{"name":"dev-health-ops","key":"POSTGRES_URI"}}}]}]}}'

kubectl exec dev-health-go-api-tools-oneoff -- \
  dho goapi routing status -registry-url http://query-api:8090/registry

kubectl exec dev-health-go-api-tools-oneoff -- \
  dho goapi prove -documents /app/go-api/documents.json -org <org> \
  -recorded-by <who> -review-evidence '<why>' -artifact-dir /tmp/proof

kubectl delete pod dev-health-go-api-tools-oneoff
```

`dho goapi routing` and `dho goapi prove` present no envelope: they read a
platform admin's user access token from a file
(`GO_API_ROUTING_ACCESS_TOKEN_FILE`, `-proof-access-token-file`). No Go service
or tool mints the effective-principal envelope any more: the minter and its
verb are removed, and query-api refuses the class on every row. The signing key files that the envelope issuer used are still generated by
`dho mint envelope-keys` (`internal/signingkey`) and are read by the edge-token
signer. The key is never copied into the image and never passed as a flag value
(which would land on argv/`/proc/<pid>/cmdline`).

`dho goapi prove` mints its edge-plane credential the same way, calling
`internal/mintcli/edgetoken` (the same package `dho mint edge-token`
calls for outside callers) in process. It mints the other bearer, the
edge **access token** the Python edge checks on every request, the same
way the envelope is minted: locally, in this Pod, from the key the api
Pod's environment already holds (`JWT_SECRET_KEY`, by `secretKeyRef` to the
`dev-health-hs256` Secret, as the `--overrides` above shows). The edge bearer check is unchanged; there
is no in-cluster trust bypass.

The token is for a **dedicated proof service principal**, never a human
user: the `users` row with the fixed id `00000000-0000-4000-8000-00000000e0e1`,
created by the application schema migration (alembic `0133`) with
`auth_provider = 'service'`, no password, active, not a superuser, and **no
membership**. Until an operator grants it a read-role membership in the
org being proven, `dho mint edge-token` refuses by name. The grant is one
idempotent statement per org, kept in the prod-proof step of the
[query-api bootstrap runbook](../../operate/runbooks/query-api-bootstrap.md)
rather than in the migration.

Before signing, `dho mint edge-token` reads that row and its membership
through `POSTGRES_URI` and refuses unless the row is a service identity
(`auth_provider = 'service'`, no password hash), is active, is not a
superuser, and holds a `viewer` or `member` membership in the requested
org. The token carries the row's current `token_version`, lives 10 minutes
by default (30 at most), and `dho goapi prove` re-mints in process every
four minutes, so no token outlives one run by more than its TTL. Revoke
with `is_active = false` on the row; bumping `token_version` ends every
token already minted. `internal/mintcli/edgetoken` reads the key and the
DSN by env var name only, never from a flag. In-process minting is the
only source for `dho goapi prove`'s edge credential; the earlier
hand-minted static bearer, and the older subprocess-exec path before it,
are both retired.

### The org-admin proof principal

Proofs of org-admin routes need a principal with the `admin` membership, and
the principal above is read-level on purpose: every existing proof depends
on it. So there is a **second** dedicated service principal, never a
promotion of the first: the `users` row with the fixed id
`00000000-0000-4000-8000-00000000e0e2`, selected with `dho mint edge-token
-principal admin-proof` (the default, `-principal proof`, is the read-level
principal, so every current caller is unchanged). It is a service identity
under the same rules (`auth_provider = 'service'`, no password, active, not a
superuser) and must hold **exactly the `admin` role** in the requested org;
a `viewer`, `member` or `owner` row for it is refused. The minter's role
check is per principal: `admin` can be minted for that one id only, so the
read-level principal and every other user id are refused it. The row and its
one Admin membership are not created by a migration: an operator bootstraps
them per environment (values never recorded), and the proof org's read-back
shows ids only. Platform superadmin proofs are a different principal and are
not covered here.

## Float comparison: engine nondeterminism and the Tier-B rule

ClickHouse merges partial aggregate states in thread-completion order and
float addition is non-associative, so the same aggregate over the same
rows returns different last-bit values run to run — on BOTH planes. Over
5,000,000 `Float64` rows (CH 26.7.6.57): 20 identical `stddevPop` runs gave
9 distinct values, `avg` gave 4, `max_threads=1` gave 1. Evidence:
`lane-scratch/lane-goapi-parity/5451/ch-float-aggregate-nondeterminism.txt`.
Comparing such a field exactly manufactures a mismatch on a correct pair of
planes — which the 2026-09-07 enablement harness did — and is not a flake.

CHAOS-4381 parity rule 3 is therefore a committed per-operation Tier-B
table (`internal/goapiproof/operations.go`, beside `volatile_fields`): a
leaf deriving from a ClickHouse FLOAT aggregate compares at 1e-9 relative;
integer aggregates, constants and stored columns stay Tier A (exact); an
entry matching no compared field **fails the run**.

## Status

As of 2026-08-27, every Wave 0 deliverable exists and is tested: the
envelope issuer and its Go verifier (`principal.Verifier`, cross-checked
against a real Python-issued envelope), the registry/ledger schema and its
switch readers (the per-row `PostgresSwitch` of that wave is gone, CHAOS-8702), the SDL pin, the switch-gated-reachability empty
scaffold, and the comparator (CHAOS-4366 deliverable 5, CHAOS-4381 signed
off 2026-08-27 19:44 PT). None of these is wired into a live request
path yet — that is a later wave, per plan §6's Wave-0 scope ("no
user-facing porting").

## Envelope signing key custody

One contract for signing-key files across the platform (web `readPrivateKey`, `internal/auth/keystore`, `internal/signingkey`): opened `O_NOFOLLOW`, a regular file, 1 byte to a size bound (16 KiB here), no group or other permission bits (0600 or stricter), and it must parse as Ed25519 or the load fails. The envelope key is supplied as `GO_API_ENVELOPE_PRIVATE_KEY_FILE` (a path). The raw `GO_API_ENVELOPE_PRIVATE_KEY` value is deprecated: it still works, logs a warning that names only the variable, and loses to the file when both are set. The key-file loader follows the same contract. Mounted Secret files need `defaultMode: 0400`.
