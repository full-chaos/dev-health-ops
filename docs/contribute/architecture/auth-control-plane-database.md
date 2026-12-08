---
page_id: con-auth-cp-database
summary: Who owns what in the Auth Control Plane database - the auth schema, the separate migration lineage (ACP-ADR-04), the migration and runtime logins, the runtime privilege manifest, how to check and apply migrations, and what a backup and restore must cover.
content_type: architecture
owner: engineering
source_of_truth:
  - internal/storage/postgres/authschema/authschema.go
  - internal/storage/postgres/authschema/apply.go
  - internal/storage/postgres/authschema/grants.go
  - internal/storage/postgres/authschema/state.go
  - internal/storage/postgres/authschema/migrations
  - cmd/auth-migrate/main.go
applicability: current
lifecycle: active
---

# Auth Control Plane database: roles, migrations and backup

The Auth Control Plane owns one PostgreSQL **schema** (default `auth`,
`AUTH_DATABASE_SCHEMA`) in the same PostgreSQL instance as the platform, not a
separate cluster. Sharing the instance is what lets a security mutation and its
outbox event commit in one transaction ([ACP-ADR-04](auth-control-plane-adrs.md)).
{: .fc-page-lede }

## Two logins, one rule

| Login | Used by | May do |
| --- | --- | --- |
| **Migration** (`AUTH_MIGRATION_DATABASE_URI`) | `auth-migrate` only | DDL. A `NOSUPERUSER` login that owns the auth schema and every object in it (`AUTH_SCHEMA_OWNER_ROLE` pins that). Its privileges on the ops tables are exactly those of the grants pass, `WITH GRANT OPTION`, plus `REFERENCES`. |
| **Runtime** (`AUTH_DATABASE_URI`) | `auth-service` | The DML listed in the manifest below, and nothing else. It owns no DDL. |

`auth-migrate` refuses a connection that authenticates **as** the runtime role
(`authschema.Apply`), because that would make the runtime role the owner of the
schema and the permanent holder of DDL: the posture the ADR forbids, reached by
a run that otherwise looks successful. `auth-service` has no migration code
path; readiness only observes that the schema is visible.

## A second migration lineage

ACP-ADR-04 left open whether to extend the ops alembic lineage. It was ruled on
2026-09-02 in favour of a **second, independent lineage**: the alembic lineage
has head revisions pinned as literals across many test files, so sharing it
would turn every auth migration into a cross-cutting change. The auth lineage
lives in `internal/storage/postgres/authschema/migrations/` as embedded SQL
named `NNNN_description.sql`, applied in order with its own version table,
`<schema>.schema_migrations`. A malformed name, a duplicate ordinal or a gap
fails at load, before anything is applied.

| Migration | Adds |
| --- | --- |
| `0001` | Principals, users, external identities. |
| `0002` | Organizations, memberships, service accounts, workloads. |
| `0003` | Sessions, refresh credentials, signing-key metadata, credential registry (hashes and references only, never a bearer value). |
| `0004` | The authorization model: actions, roles, grants, policy revisions, entitlement snapshots. |
| `0005` | `security_audit_events` and `auth_outbox_events`. |
| `0006` | The commit guard: a trigger that refuses a write to a guarded table outside a transaction armed by `internal/audit`. See [audit and outbox](auth-control-plane-audit-outbox.md). |
| `0007` | The remaining credential registry columns. |

The migrations are **additive only** (a test over the embedded SQL enforces
it): no existing row moves, no writer changes, no drops.

## Applying and checking

```text
auth-migrate                 # apply pending migrations, then grant the runtime role
auth-migrate --check         # report the lineage position; issues no DDL
auth-migrate --version
```

Required: `AUTH_MIGRATION_DATABASE_URI` (or `_FILE`) and, to apply,
`AUTH_RUNTIME_DATABASE_ROLE`; optional `AUTH_DATABASE_SCHEMA`. A run takes a
PostgreSQL advisory lock for its whole duration, so two migrators cannot race,
and is bounded by a five-minute budget. Each migration's transaction sets
`lock_timeout` to 5 s for that transaction only. A migration that needs a strong
table lock (0037's `ALTER TABLE credential_registry` takes ACCESS EXCLUSIVE)
waits behind every open transaction on the table, and every new reader of the
table queues behind that wait. So the attempt gives up after 5 s, which lets the
queued readers through, and the migration is tried again after a 5 s pause, 3
attempts in all. Each timed-out attempt logs a warning
(`auth migration lock wait timed out`, with `version`, `attempt`, `attempts`,
`lock_timeout` and `outcome` `retrying` or `giving_up`). The last one fails the
run with `could not take its locks in time`, and the version table stays at the
last migration that committed: run `auth-migrate` again when the open
transaction ends. The timeout is not set on the session, so a second
`auth-migrate` still waits for the first one's advisory lock.
`--check` prints
`auth schema current at version N` and exits 0, or reports the current and head
versions and exits 1; it never creates the schema or the version table. Run the
check as a deployment gate. In Compose and Helm the migration runs as a
one-shot service and a pre-install/pre-upgrade hook; see
[deployment](auth-control-plane-deployment.md).

## The runtime privilege manifest

`authschema.RuntimePosture()` is data, not a sequence of GRANTs, so what
`auth-migrate` grants, what the posture test asserts the role holds, and what a
reader audits cannot drift apart. `ApplyRuntimeGrants` revokes everything and
grants back exactly the manifest. Highlights:

- `security_audit_events`, `policy_revisions` and `entitlement_snapshots` are
  **insert and select only**: an audit row the runtime can edit is not an audit
  row.
- `signing_keys`, `actions`, `roles` and `role_actions` are **select only**: the
  service cannot mint itself a key or widen its own authority.
- `platform_role_assignments` has no update: an elevation changes by revoke then
  grant, leaving two audit rows.
- There is no field in the manifest type for a DDL privilege.
- `sso_domain_proofs` (migration 0060) holds the per-domain DNS TXT proof record of the SSO domain-proof gate:
  select, insert, update and delete for the runtime role, written only inside `audit.Commit`. The row keeps the
  SHA-256 hex digest of the proof token, never the token. Its one writer and reader is `ssodomainproof.Store`
  (`internal/auth/ssodomainproof/store.go`), behind the dark SSO domain proof routes (`AUTH_SSO_DOMAIN_PROOFS`, off by
  default; see the auth configuration reference). Each write has one audit row (`auth.sso_domain_proof.issued`,
  `checked`, `verified`, `lapsed` or `deleted`) and no outbox event. Migration 0061 adds the unique partial index
  `sso_domain_proofs_verified_domain_key` on `domain` where the state is verified: one verified organization per
  domain, any number pending. A pending token lapses 7 days after its issue; a verified proof counts for 365 days from
  its last check, and a check that finds the record gone lapses it to pending. The index has no time term, so a verify
  first moves another organization's verified proof past its 365 days back to pending, with a `lapsed` audit row of
  that organization, in the same transaction. No sign-in reads the table yet, so it
  is excluded from the restore fence; the restore-fence tripwire fails if any other production file names it.
- In the ops (`public`) schema the role reads the columns of
  `authschema.PublicReadColumns()` and nothing else. It holds no privilege on
  go-api's `refresh_tokens`: each grants pass revokes the column grant the
  retired one-time legacy refresh exchange used, and the posture reports any
  privilege on that table.
- Every session row stores `legacy_token_version` (migration 0016), the
  user's `public.users.token_version` when the session was created. A refresh
  of a session whose pin differs from the current version is revoked and
  refused (`revision_stale`), so a go-api password reset ends auth-service
  sessions too. A session row without a pin is refused and left as it is.

Live tests (`posture_integration_test.go`) prove the role holds exactly this and
cannot escalate (for example by `SET ROLE` to the schema owner).

## Backup and restore ownership

- The auth schema is part of the platform PostgreSQL instance: a backup of the
  instance covers it, and a restore brings back the `schema_migrations` row with
  the data, so `auth-migrate --check` after a restore tells you whether the
  restored database matches the binary.
- The **signing key is not in the database.** `signing_keys` holds metadata
  only. Back up the key file with the secret store that holds it, not with the
  database, and do not restore a database without the key that its `kid` rows
  name.
- Restoring the database to an older lineage position then running a newer
  `auth-migrate` re-applies the later migrations in order; never edit
  `schema_migrations` by hand.
- Owner: the platform operators own the instance, the logins and the backups;
  the lineage is owned by this repository and changes only through a migration.

## Verified against

- `internal/storage/postgres/authschema/authschema.go` (package comment: second lineage, ownership, additive only), `apply.go` (`advisoryLockKey`, `versionTable`, role-equality refusal), `state.go` (`Check`).
- `internal/storage/postgres/authschema/grants.go` (`RuntimePosture`, `ApplyRuntimeGrants`).
- `cmd/auth-migrate/main.go`: flags `--check` and `--version`, `AUTH_MIGRATION_DATABASE_URI`, `AUTH_RUNTIME_DATABASE_ROLE`, `AUTH_DATABASE_SCHEMA`, `AUTH_SESSION_READER_ROLES`, `runBudget`.
- `internal/storage/postgres/authschema/session_readers.go`: the session reader roles' grant (`SessionReaderReads`: the sessions columns and the users password stamp the session rule's revoke reads) and its posture check. go-api and query-api (`internal/api/policy` `PGStore.SessionState`) read a session to end an access token that carries `sid` once the session is revoked (`sessionrule.Revocation`).
- `internal/storage/postgres/authschema/migrations/0001` to `0007`.
