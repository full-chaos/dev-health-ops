-- Rollback of 178_review_actor_types.sql. It is NOT part of the chain (the migrator reads sql/ only); an operator runs it by
-- hand, and only after the worker, stream-runner and query-api images are back on a build without 178 (a build with 178
-- refuses to start on a schema that lacks it).
--
-- The columns are dropped with the types they hold. The older build names its columns and never names these.
-- The version row goes last: with it left in schema_migrations, a later `dho migrate clickhouse upgrade` on a build that has the
-- migration reads it as applied and never applies it again, so the schema would stay rolled back under a build that expects it.
ALTER TABLE git_pull_request_reviews DROP COLUMN IF EXISTS reviewer_type SETTINGS mutations_sync = 2;
ALTER TABLE git_pull_requests DROP COLUMN IF EXISTS author_type SETTINGS mutations_sync = 2;
ALTER TABLE schema_migrations DELETE WHERE version = '178_review_actor_types.sql' SETTINGS mutations_sync = 2;
