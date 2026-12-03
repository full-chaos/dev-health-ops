-- Rollback of 172_deployments_commit_sha.sql. It is NOT part of the chain (the migrator reads sql/ only); an operator runs it
-- by hand, and only after the worker, stream-runner and query-api images are back on a build without 172 (a build with 172
-- refuses to start on a schema that lacks it).
--
-- The column is dropped with the shas it holds. The older build names its columns and never names this one.
-- The version row goes last: with it left in schema_migrations, a later `dho migrate clickhouse upgrade` on a build that has the
-- migration reads it as applied and never applies it again, so the schema would stay rolled back under a build that expects it.
ALTER TABLE deployments DROP COLUMN IF EXISTS commit_sha SETTINGS mutations_sync = 2;
ALTER TABLE schema_migrations DELETE WHERE version = '172_deployments_commit_sha.sql' SETTINGS mutations_sync = 2;
