-- 0062 drop_entitlement_snapshots: remove the dormant auth.entitlement_snapshots table (CHAOS-15230).
-- ACP-ADR-07 was superseded on 2026-12-09: entitlements are enforced per service by licensing.OrgHasFeature, and the
-- table was never written. The indexes and the commit and truncate guard triggers go with the table; the shared
-- audit_commit_guard function stays because other tables use it. The runtime grants on the table go with it, before the
-- grants pass takes its before-snapshot, so the drop narrows no grant.
-- Fail closed: a table that holds any row is refused, and nothing is dropped.
DO $$
DECLARE
    snapshot_rows bigint;
BEGIN
    SELECT count(*) INTO snapshot_rows FROM entitlement_snapshots;
    IF snapshot_rows > 0 THEN
        RAISE EXCEPTION 'refusing to drop entitlement_snapshots: it holds % row(s)', snapshot_rows;
    END IF;
END
$$;

DROP TABLE entitlement_snapshots;
