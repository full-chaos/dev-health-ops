-- A data-skipping index on work_items.project_id.
--
-- A scoped linked-item read selects the work items of a project (project_id IN (...)). project_id is not in the sort
-- key (org_id, repo_id, work_item_id), so without an index such a read touches every granule of the organization. A
-- bloom filter on project_id lets the read select only the granules that may hold the project. MATERIALIZE builds the
-- index for the rows already stored. Every statement can run again.
ALTER TABLE work_items ADD INDEX IF NOT EXISTS work_items_project_id_bf project_id TYPE bloom_filter GRANULARITY 1;
ALTER TABLE work_items MATERIALIZE INDEX work_items_project_id_bf SETTINGS mutations_sync = 2;
