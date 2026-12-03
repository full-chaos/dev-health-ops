-- work_graph_issue_pr says THAT an issue <-> pull request link exists, as of
-- its last_synced. It does not say SINCE WHEN. A historical as-of read that
-- reaches repositories through the links had nothing to bound them with, so
-- it treated every stored link as current at every instant (CHAOS-9333).
--
-- The row cannot carry its own first time. work_graph_issue_pr is a
-- ReplacingMergeTree(version_rank): every re-sync replaces the row, so a
-- column of that row would hold the LATEST sync time, not the first. The
-- first time is kept beside the table instead, as min(last_synced) per link
-- key, by a materialized view that fires on every insert. No writer changes.
--
-- Key = (org_id, repo_id, work_item_id, pr_number), the key of the link row.
-- provenance is NOT in the key: a link first seen as heuristic and later
-- rewritten as native is the same link, and keeps the earlier first_seen_at.
-- A reader that needs the tier reads it from work_graph_issue_pr.
--
-- Stored once, never moved by a later sync: the minimum of sync times does
-- not move when a later one arrives. A reader takes min(first_seen_at) over
-- the key (AggregatingMergeTree keeps the minimum per part until parts merge).
--
-- Not a validity window: first_seen_at is when OUR sync first wrote the link,
-- not when the provider created it, and nothing here says when a link ended.
-- A link removed and added again keeps its first first_seen_at, and a link
-- row removed by ALTER ... DELETE does not delete its first_seen row. A link
-- stored before this migration gets the smallest last_synced still stored
-- for it: LATER than the first time a sync saw it, never earlier, so an
-- interval that starts from it understates and never overstates.
--
-- Quality of the fill: first_seen_at of a link older than this migration is a
-- LOWER-QUALITY value: the first sync time still stored for it, not the true
-- first time. Only links first written after the migration carry the true one.
-- A reader must not present a filled value as the link's real start.
--
-- Cost: CREATE TABLE and CREATE MATERIALIZED VIEW are metadata only and
-- rewrite no part of work_graph_issue_pr. The one INSERT ... SELECT below is
-- ONE pass over work_graph_issue_pr, no FINAL and no join: it reads the five
-- columns org_id, repo_id, work_item_id, pr_number and last_synced of every
-- stored row (a row count bound of the table, merged or not) and writes at
-- most one row per link into the new table.
CREATE TABLE IF NOT EXISTS work_graph_issue_pr_first_seen (
    org_id String,
    repo_id UUID,
    work_item_id String,
    pr_number UInt32,
    first_seen_at SimpleAggregateFunction(min, DateTime64(3, 'UTC')) COMMENT 'min(work_graph_issue_pr.last_synced) of the link: the first time a sync wrote it. Read it as min(first_seen_at) grouped by the key.'
) ENGINE = AggregatingMergeTree
ORDER BY (org_id, repo_id, work_item_id, pr_number);

CREATE MATERIALIZED VIEW IF NOT EXISTS work_graph_issue_pr_first_seen_mv
TO work_graph_issue_pr_first_seen
AS SELECT
    org_id,
    repo_id,
    work_item_id,
    pr_number,
    max(last_synced) AS first_seen_at
FROM work_graph_issue_pr
GROUP BY org_id, repo_id, work_item_id, pr_number;

-- The links already stored. The view above only sees inserts made after it
-- exists. Run again after a failed migration, this adds nothing new: the
-- minimum of the same values is the same value.
INSERT INTO work_graph_issue_pr_first_seen
SELECT
    org_id,
    repo_id,
    work_item_id,
    pr_number,
    min(last_synced) AS first_seen_at
FROM work_graph_issue_pr
GROUP BY org_id, repo_id, work_item_id, pr_number;
