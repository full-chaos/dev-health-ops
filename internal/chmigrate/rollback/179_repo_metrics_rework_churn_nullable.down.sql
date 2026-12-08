-- Rollback of 179_repo_metrics_rework_churn_nullable.sql. It is NOT part of the chain (the migrator reads sql/ only);
-- an operator runs it by hand, right after the worker image is back on a build that writes 0 for a window with no
-- churned line: that build's compounding risk loader scans the column into a plain float64 and fails on a NULL row,
-- so a day with a NULL ratio fails its compounding risk load until this file has run (redrive those days after it).
--
-- Each NULL is first written as 0 (the value the older build writes), then the column is narrowed back to Float64,
-- its original type. ClickHouse narrows a Nullable column only with a DEFAULT; the DEFAULT 0 is then removed, so the
-- column is again plain Float64 with no default, as before 179. The difference between a measured 0 and an unknown
-- ratio is lost for the rows already written.
-- The version row goes last: with it left in schema_migrations, a later `dho migrate clickhouse upgrade` on a build
-- that has the migration reads it as applied and never applies it again, so the schema would stay rolled back under
-- a build that expects it.
ALTER TABLE repo_metrics_daily UPDATE rework_churn_ratio_30d = 0 WHERE rework_churn_ratio_30d IS NULL SETTINGS mutations_sync = 2;
ALTER TABLE repo_metrics_daily MODIFY COLUMN rework_churn_ratio_30d Float64 DEFAULT 0 SETTINGS mutations_sync = 2;
ALTER TABLE repo_metrics_daily MODIFY COLUMN rework_churn_ratio_30d REMOVE DEFAULT SETTINGS mutations_sync = 2;
ALTER TABLE schema_migrations DELETE WHERE version = '179_repo_metrics_rework_churn_nullable.sql' SETTINGS mutations_sync = 2;
