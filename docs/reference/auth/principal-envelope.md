---
page_id: ref-auth-principal-envelope
summary: The deleted effective-principal envelope - what query-api answers it with, signing-key management and key-file custody.
content_type: reference
owner: engineering
source_of_truth:
  - internal/signingkey
applicability: current
lifecycle: active
---

# Effective-principal envelope reference

The envelope class is deleted: no `query-api` route accepts it, and a validly signed envelope gets the answer of an unaccepted bearer. query-api has no verifier for it. This page describes the signing keys that remain until their removal.

`query-api` does not re-derive auth state from Postgres or Valkey. The edge issues a short-lived, audience-bound, signed envelope that carries the effective principal for one request. Disabled-user and token-version revocation, org-switch membership, active impersonation and tier fallback are all part of it. It is not a bare JWT signature check.
{: .fc-page-lede }

## Verification

None. The query-api envelope verifier, its JWKS readiness check and its `GO_API_ENVELOPE_JWKS_PATH`, `GO_API_ENVELOPE_ISSUER` and `GO_API_ENVELOPE_AUDIENCE` settings are removed. A validly signed envelope gets the answer of an unaccepted bearer on every route, and a pod that still sets those settings starts and answers the same way.

## Claim schema

None. The class and its claim schema are deleted: no credential class, wire schema or Go type names them. A token that still carries the old claims, `tier` and `licensed_features` included, gets the answer of an unaccepted bearer.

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
