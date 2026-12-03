---
page_id: ref-auth-principal-envelope
summary: The retired effective-principal envelope - claim schema, what query-api answers it with, signing-key management and key-file custody.
content_type: reference
owner: engineering
source_of_truth:
  - internal/queryapi/principal
  - internal/signingkey
applicability: current
lifecycle: active
---

# Effective-principal envelope reference

The envelope class is retired: no `query-api` route accepts it, and a validly signed envelope gets the answer of an unaccepted bearer. query-api has no verifier for it. This page describes the claim schema and the signing keys that remain until their removal.

`query-api` does not re-derive auth state from Postgres or Valkey. The edge issues a short-lived, audience-bound, signed envelope that carries the effective principal for one request. Disabled-user and token-version revocation, org-switch membership, active impersonation and tier fallback are all part of it. It is not a bare JWT signature check.
{: .fc-page-lede }

## Verification

None. The query-api envelope verifier, its JWKS readiness check and its `GO_API_ENVELOPE_JWKS_PATH`, `GO_API_ENVELOPE_ISSUER` and `GO_API_ENVELOPE_AUDIENCE` settings are removed. A validly signed envelope gets the answer of an unaccepted bearer on every route, and a pod that still sets those settings starts and answers the same way.

## Claim schema

The `v` claim changes whenever a claim is added, removed, or changes meaning. A verifier must reject an envelope whose `v` it does not handle.

**v1** (current):

| Claim | Type | Meaning |
|---|---|---|
| `v` | int | Claim schema version (`1`) |
| `sub` | string | User id |
| `org_id` | string | Active org for this request |
| `role` | string | User's role in `org_id` |
| `is_superuser` | bool | Platform superuser flag |
| `is_superuser_verified` | bool | Superuser bit re-verified against the database for this request |
| `permissions` | string[] | Full resolved permission set. During impersonation this is the permission set of the target role, not of the real user. |
| `token_version` | int | The token-version value that passed the revocation check for this request |
| `tier` | string | Resolved license tier: the org license tier if set, else the organization tier, else community |
| `licensed_features` | string[] | Feature keys the org currently has access to |
| `impersonated_by` | string \| null | Real user id, when an admin or superuser is impersonating |
| `impersonation_active` | bool | Whether impersonation is active for this request |
| `iss` | string | `dev-health-ops-edge` (overridable by environment) |
| `aud` | string | `query-api` (overridable per verifier) |
| `iat` / `exp` | int (unix) | Issued-at and expiry. The default TTL is 60 seconds. |
| `jti` | string | Unique per envelope |

There is no `disabled` claim. A disabled or deactivated user is treated as unauthenticated, so no envelope is issued for that user. The absence of a valid envelope is the disabled signal.

## Key management

The envelope uses EdDSA (Ed25519), an asymmetric algorithm. The signing key is separate from auth-service's access-token signing key. `query-api` holds no key for it.

The key pair is generated as two files by `dho mint envelope-keys` (a PKCS#8 Ed25519 PEM and the public JWKS). No Go tool mints the envelope any more, and no Go service verifies it.

## Signing key custody

One contract applies to signing-key files across the platform (the web `readPrivateKey`, `internal/auth/keystore` and `internal/signingkey`). The file must:

- open with `O_NOFOLLOW`;
- be a regular file of 1 byte up to a size bound (16 KiB here);
- have no group or other permission bits (0600 or stricter);
- parse as Ed25519, or the load fails.

Supply the key as `GO_API_ENVELOPE_PRIVATE_KEY_FILE` (a path). The Go key loader reads the file only; a raw `GO_API_ENVELOPE_PRIVATE_KEY` value is not read by it. Mounted Secret files need `defaultMode: 0400`.
