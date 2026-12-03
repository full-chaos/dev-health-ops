-- Hand-run rollback of 176_work_items_project_id_skip_index.sql.
ALTER TABLE work_items DROP INDEX IF EXISTS work_items_project_id_bf;
ALTER TABLE schema_migrations DELETE WHERE version = '176_work_items_project_id_skip_index.sql' SETTINGS mutations_sync = 2;
