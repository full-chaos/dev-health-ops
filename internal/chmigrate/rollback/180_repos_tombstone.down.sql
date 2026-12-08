-- Rollback of 180_repos_tombstone.sql. It is NOT part of the chain (the migrator reads sql/ only), an operator runs it
-- by hand, after the worker image is back on a build that does not write the columns. Run on a build that writes them,
-- the insert fails on the missing column.
-- The version row goes last: with it left in schema_migrations, a later `dho migrate clickhouse upgrade` on a build
-- that has the migration reads it as applied and never applies it again, so the schema would stay rolled back under
-- a build that expects it. Tombstone versions already written are dropped with the columns: a repository whose newest
-- version was a tombstone then reads as present, at the state of that version.
ALTER TABLE repos DROP COLUMN IF EXISTS deleted_at SETTINGS mutations_sync = 2;
ALTER TABLE repos DROP COLUMN IF EXISTS is_deleted SETTINGS mutations_sync = 2;
ALTER TABLE schema_migrations DELETE WHERE version = '180_repos_tombstone.sql' SETTINGS mutations_sync = 2;
