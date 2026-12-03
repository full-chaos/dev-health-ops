-- Rollback of 174_test_case_results_name_codec.sql. It is NOT part of the chain (the migrator reads sql/ only); an operator
-- runs it by hand. No image has to roll first: a build without 174 never names a codec, and it starts on a schema that holds
-- 174 with a WARN only.
--
-- REMOVE CODEC puts the two name columns back on the default codec. It changes the table metadata only: no value changes and no
-- mutation is queued; a ZSTD part goes back to the default when a merge rewrites it.
-- The version row goes last: with it left in schema_migrations, a later `dho migrate clickhouse upgrade` on a build that has the
-- migration reads it as applied and never applies it again.
ALTER TABLE test_case_results MODIFY COLUMN case_name REMOVE CODEC;
ALTER TABLE test_case_results MODIFY COLUMN class_name REMOVE CODEC;
ALTER TABLE schema_migrations DELETE WHERE version = '174_test_case_results_name_codec.sql' SETTINGS mutations_sync = 2;
