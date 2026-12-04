-- CHAOS-9235: a tombstone version of a repository the provider no longer shows to the integration.
--
--   repos.is_deleted  1 on the version a provider sync writes when the repository's own fetch answers 404 or 410 while
--                     the same run proved its credential is live. 0 on every other version.
--   repos.deleted_at  the time that version was written, NULL on every other version.
--
-- The marker says "the provider no longer shows this repository to this integration": a deleted repository AND a
-- repository whose access was removed read the same (GitHub answers 404 for both). It is not proof of deletion.
-- A rename or a transfer is not a tombstone: the repository is found again by its stable id.
--
-- repos is ReplacingMergeTree(last_synced) ORDER BY id. The tombstone is a new version of the same id with a strictly
-- newer last_synced, so it wins the merge and a FINAL read. The next good fetch writes is_deleted = 0 and
-- deleted_at = NULL (a new, newer version), which un-tombstones the repository.
--
-- Additive, no data mutation, no backfill. No reader filters on the column yet: a FINAL read of a tombstoned id
-- serves the same row as before, with two columns no reader selects.
ALTER TABLE repos ADD COLUMN IF NOT EXISTS is_deleted UInt8 DEFAULT 0;
ALTER TABLE repos ADD COLUMN IF NOT EXISTS deleted_at Nullable(DateTime64(3, 'UTC'));
