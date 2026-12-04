-- 0060 sso_domain_proofs: the per-domain DNS TXT proof record of the SSO domain-proof gate (CHAOS-14876, part of
-- CHAOS-14499). ADDITIVE ONLY: one new table. Dark: no writer, no reader and no route use it yet.
--
-- A row says: organization X must publish a TXT proof for domain D. The row holds the SHA-256 hex digest of the proof
-- token, never the token, so a read of the table does not yield a usable proof. The state is 'pending' until a check
-- finds a record that matches the digest, then 'verified' (with verified_at). A lookup that fails leaves the row as it
-- was; only checked_at moves on a completed check, by the writer that is added later.
--
-- domain is the lower-case ASCII LDH name of a public DNS name (at least two labels, at most 253 octets, labels of at
-- most 63). The same domain may have a row in two organizations: which one may use it is a ruling of a later step.
--
-- A security table: written only through audit.Commit (the 0006 guard), like invites (0033).
CREATE TABLE sso_domain_proofs (
    id              uuid        PRIMARY KEY,
    organization_id uuid        NOT NULL REFERENCES organizations (id) ON DELETE RESTRICT,
    domain          text        NOT NULL CHECK (octet_length(domain) <= 253
                                                AND domain ~ '^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$'),
    token_hash      text        NOT NULL CHECK (token_hash ~ '^[0-9a-f]{64}$'),
    state           text        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'verified')),
    checked_at      timestamptz,
    verified_at     timestamptz,
    expires_at      timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT sso_domain_proofs_org_domain_key UNIQUE (organization_id, domain),
    CONSTRAINT sso_domain_proofs_verified_has_stamp CHECK ((state = 'verified') = (verified_at IS NOT NULL))
);

CREATE TRIGGER sso_domain_proofs_commit_guard
    BEFORE INSERT OR UPDATE OR DELETE ON sso_domain_proofs
    FOR EACH ROW EXECUTE FUNCTION audit_commit_guard();
CREATE TRIGGER sso_domain_proofs_truncate_guard
    BEFORE TRUNCATE ON sso_domain_proofs
    FOR EACH STATEMENT EXECUTE FUNCTION audit_commit_guard();
