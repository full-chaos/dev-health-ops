-- 0061 sso_domain_proofs_verified_domain_key: one verified organization per domain (CHAOS-14894, part of CHAOS-14499).
-- ADDITIVE ONLY: one unique partial index. Any number of organizations may hold a pending proof for a domain; only one
-- proof of a domain, over every organization, may be verified. The first verified organization keeps the domain while
-- its proof is current; a verify elsewhere is refused (owner default recorded on CHAOS-14894). The index has no time
-- term, so the store's verify first moves another organization's verified proof past its validity back to pending. The
-- table has no row on any deployment before the routes that write it mount, so the build takes no lock of note.
CREATE UNIQUE INDEX sso_domain_proofs_verified_domain_key ON sso_domain_proofs (domain) WHERE state = 'verified';
