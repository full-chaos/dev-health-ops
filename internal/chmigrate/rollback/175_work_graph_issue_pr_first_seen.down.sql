-- Rollback of 175_work_graph_issue_pr_first_seen.sql. It is NOT part of the chain (the migrator reads sql/ only); an operator
-- runs it by hand. No build reads the table yet, so no image order is needed.
-- The view goes first so no insert reaches a dropped target. The version row goes last: with it left in schema_migrations, a later
-- `dho migrate clickhouse upgrade` on a build that has the migration reads it as applied and never applies it again.
DROP VIEW IF EXISTS work_graph_issue_pr_first_seen_mv;
DROP TABLE IF EXISTS work_graph_issue_pr_first_seen;
ALTER TABLE schema_migrations DELETE WHERE version = '175_work_graph_issue_pr_first_seen.sql' SETTINGS mutations_sync = 2;
