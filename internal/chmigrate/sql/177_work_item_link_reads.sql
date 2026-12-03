-- The time a sync last READ one kind of an item's provider-attached links (CHAOS-14835).
--
--   work_item_link_reads   one row per (org_id, link_kind, work_item_id) and read
--
-- A sync writes the links an item still has; a link the provider removed keeps its stored row. A reader can end such a
-- row only when the item's links of that kind were read again after it. The item's work_items row cannot tell: a pass
-- can write it and skip the link read (jira_dev_status past dev_status_max_requests, cap_skipped). So the producer
-- writes a row here only when it read the item's links of that kind in full; a skipped or failed read writes none.
--
-- link_kind is the relationship_type_raw of the links read (jira_dev_status today). read_at is the normalized time of
-- the run, the same value as the last_synced of the links it wrote: a link still reported is never older than the read.
-- A reader takes max(read_at) per (org_id, link_kind, work_item_id); an item with no row is unknown, never "no links",
-- and a link row ends only when max(read_at) > its last_synced.
--
-- CREATE TABLE IF NOT EXISTS: the statement can run again.
CREATE TABLE IF NOT EXISTS work_item_link_reads
(
    `org_id` String,
    `provider` String,
    `work_item_id` String,
    `link_kind` LowCardinality(String),
    `read_at` DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(read_at)
ORDER BY (org_id, link_kind, work_item_id);
