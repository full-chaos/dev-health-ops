-- Rollback of 177_work_item_link_reads.sql. It is NOT part of the chain (the migrator reads sql/ only); an operator runs it
-- by hand, and only after the worker image is back on a build without 177 (a worker build with 177 refuses to start on a
-- schema that lacks it).
--
-- The read markers are dropped with the table. A build without 177 neither writes nor reads them; a later build with 177
-- finds no marker, and every item reads as "links not read" (unknown) until its next full read. The version row goes last:
-- with it left in schema_migrations, a later `dho migrate clickhouse upgrade` on a build that has the migration reads it
-- as applied and never applies it again.
DROP TABLE IF EXISTS work_item_link_reads SYNC;
ALTER TABLE schema_migrations DELETE WHERE version = '177_work_item_link_reads.sql' SETTINGS mutations_sync = 2;
