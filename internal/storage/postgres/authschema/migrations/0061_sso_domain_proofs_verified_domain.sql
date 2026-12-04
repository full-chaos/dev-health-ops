-- 0061 sso_domain_proofs_verified_domain_key: one verified organization per domain (CHAOS-14894, part of CHAOS-14499).
-- ADDITIVE ONLY: one unique partial index. Any number of organizations may hold a pending proof for a domain; only one
-- proof of a domain, over every organization, may be verified. The first verified organization keeps the domain until
-- its proof lapses or is deleted; a later verify elsewhere is refused (owner default recorded on CHAOS-14894). The
-- table has no row on any deployment before the routes that write it mount, so the build takes no lock of note.
CREATE UNIQUE INDEX sso_domain_proofs_verified_domain_key ON sso_domain_proofs (domain) WHERE state = 'verified';
