-- F-15180-QROLL-2 (lane-qroll of fcs, 2026-12-09): the CHAOS-15180 HOLD read-back of CARD-QROLL-2 (KP read-back F-15180).
-- Run: pm only, through the claude.ai ClickHouse connector (service "production", database default; SELECT only), each
-- statement once, in order: S0, stmtR, stmt0, stmt1, stmt2, stmt3. A SQL error (STOP-COST-GATE included) = STOP. A
-- timeout (30 s) = STOP, no re-run. Tokens @@ORG8@@ (the 8-char org prefix), @@SINCE@@ / @@UNTIL@@ (literal dates) are
-- filled by sed (card FFILL) into a 0600 copy; the outs hold counts and 8-hex hash cuts only (no login, no org id).
-- The bot set and the exclusion fragment = internal/queryapi/reviewedges/reviewedges.go at ops 690d645bbb52912b7e16e86357063f579cab4b4c
-- (botKeySet, ExcludedIdentitiesFragment, stripSQL / pythonStripPattern) with ONLY "org_id = {org_id:String}" ->
-- "startsWith(org_id, '@@ORG8@@') AND cost_gate = 0", the tables prefixed "default." and the window binds as literals.
-- Gate weights = the table scans of each statement (an IN / NOT IN subquery runs on its own; the bot set reads reviews
-- and pull requests twice each: its semi-join prefilter + its aggregate).

-- S0 INFO cost inputs (system.parts only). WANT 3 rows, table_rows > 0 in each.
SELECT table, sum(rows) AS table_rows, sum(bytes_on_disk) AS disk_bytes, count() AS active_parts
FROM system.parts
WHERE active AND database = 'default'
  AND table IN ('review_edges_daily', 'git_pull_request_reviews', 'git_pull_requests')
GROUP BY table
ORDER BY table;

-- stmtR replicas. WANT replicas >= 1 (record N; every read_rows bound scales by N).
SELECT count() AS replicas FROM clusterAllReplicas('default', system.one);

-- stmt0 ORG-1 + the window control. Scans: edges x2, reviews x1, pull requests x1.
-- WANT edges_orgs = 1, reviews_orgs = 1, prs_orgs = 1, window_pairs > 0.
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'review_edges_daily') * 2
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_request_reviews') * 1
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_requests') * 1 > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = 'default'
        AND table IN ('review_edges_daily', 'git_pull_request_reviews', 'git_pull_requests')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT
    (SELECT uniqExact(org_id) FROM default.review_edges_daily WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')) AS edges_orgs,
    (SELECT uniqExact(org_id) FROM default.git_pull_request_reviews WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0) AS reviews_orgs,
    (SELECT uniqExact(org_id) FROM default.git_pull_requests WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0) AS prs_orgs,
    (SELECT uniqExact(repo_id, reviewer, author, day) FROM default.review_edges_daily WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')) AS window_pairs;

-- stmt1 EXERCISE: the identities the provider flags as a bot in ONE role only (review reviewer_type XOR pull request
-- author_type, winning version by last_synced: the pin's own bot set, role-tagged) that are the OTHER end of a window
-- pair that the [bot]-suffix and self-pair rules keep. Scans: edges x1, reviews x2, pull requests x2.
-- WANT cross_pairs >= 1, cross_keys >= 1, sample_key8 = 8 hex. 0 = NOT EXERCISED (report; no 15180 release).
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'review_edges_daily') * 1
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_request_reviews') * 2
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_requests') * 2 > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = 'default'
        AND table IN ('review_edges_daily', 'git_pull_request_reviews', 'git_pull_requests')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT
    count() AS cross_end_rows,
    uniqExact(repo_id, reviewer, author, day) AS cross_pairs,
    uniqExact(repo_id, end_key) AS cross_keys,
    countIf(end_role = 'au') AS reviewer_only_as_author,
    countIf(end_role = 'rv') AS author_only_as_reviewer,
    substring(lower(hex(min(cityHash64(toString(repo_id), end_key)))), 1, 8) AS sample_key8
FROM (
            SELECT e.repo_id AS repo_id, e.reviewer AS reviewer, e.author AS author, e.day AS day, e.end_key AS end_key, e.end_role AS end_role
            FROM (
                SELECT repo_id, reviewer, author, day, tupleElement(ep, 1) AS end_key, tupleElement(ep, 2) AS end_role
                FROM (
                    SELECT repo_id, reviewer, author, day FROM default.review_edges_daily
                    WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')
                  AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')
                  AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')
                  AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))
                    GROUP BY repo_id, reviewer, author, day
                )
                ARRAY JOIN [tuple(reviewer, 'rv'), tuple(author, 'au')] AS ep
            ) AS e
            INNER JOIN (
              SELECT repo_id, bot_key, max(role = 'r') AS in_r, max(role = 'a') AS in_a FROM (
                  SELECT repo_id, bot_key, 'r' AS role FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM (
                          SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning
                          FROM default.git_pull_request_reviews
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number, review_id) IN (
                                SELECT repo_id, number, review_id FROM default.git_pull_request_reviews
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND reviewer_type = 'bot'
                            )
                          GROUP BY repo_id, number, review_id
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [replaceRegexpAll(reviewer, '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''), reviewer] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
                  UNION ALL
                  SELECT repo_id, bot_key, 'a' AS role FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM (
                          SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning
                          FROM default.git_pull_requests
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number) IN (
                                SELECT repo_id, number FROM default.git_pull_requests
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND author_type = 'bot'
                            )
                          GROUP BY repo_id, number
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '') != '', replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''),
                      replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')), ifNull(author_name, ''), replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
              ) GROUP BY repo_id, bot_key
            ) AS k ON e.repo_id = k.repo_id AND e.end_key = k.bot_key
            WHERE (e.end_role = 'au' AND k.in_r = 1 AND k.in_a = 0) OR (e.end_role = 'rv' AND k.in_a = 1 AND k.in_r = 0)
);

-- stmt2 PIN CUT: the pin's inner reviewEdges statement (window, dedup, the full ExcludedIdentitiesFragment at 690d645bbb52)
-- over the stmt1 cross-role pairs. Scans: edges x2, reviews x6, pull requests x6.
-- WANT cross_pairs_kept_at_pin = 0 (> 0 = STOP: the pin does not cut a one-role bot as the other end).
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'review_edges_daily') * 2
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_request_reviews') * 6
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_requests') * 6 > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = 'default'
        AND table IN ('review_edges_daily', 'git_pull_request_reviews', 'git_pull_requests')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT count() AS cross_pairs_kept_at_pin FROM (
    SELECT repo_id, reviewer, author, day, argMax(reviews_count, computed_at) AS reviews_count
    FROM default.review_edges_daily
    WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')
              AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')
              AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')
              AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))
              AND (repo_id, reviewer) NOT IN (
                  SELECT repo_id, bot_key FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM (
                          SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning
                          FROM default.git_pull_request_reviews
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number, review_id) IN (
                                SELECT repo_id, number, review_id FROM default.git_pull_request_reviews
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND reviewer_type = 'bot'
                            )
                          GROUP BY repo_id, number, review_id
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [replaceRegexpAll(reviewer, '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''), reviewer] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
                  UNION ALL
                  SELECT repo_id, bot_key FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM (
                          SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning
                          FROM default.git_pull_requests
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number) IN (
                                SELECT repo_id, number FROM default.git_pull_requests
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND author_type = 'bot'
                            )
                          GROUP BY repo_id, number
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '') != '', replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''),
                      replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')), ifNull(author_name, ''), replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
              )
              AND (repo_id, author) NOT IN (
                  SELECT repo_id, bot_key FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM (
                          SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning
                          FROM default.git_pull_request_reviews
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number, review_id) IN (
                                SELECT repo_id, number, review_id FROM default.git_pull_request_reviews
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND reviewer_type = 'bot'
                            )
                          GROUP BY repo_id, number, review_id
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [replaceRegexpAll(reviewer, '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''), reviewer] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
                  UNION ALL
                  SELECT repo_id, bot_key FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM (
                          SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning
                          FROM default.git_pull_requests
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number) IN (
                                SELECT repo_id, number FROM default.git_pull_requests
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND author_type = 'bot'
                            )
                          GROUP BY repo_id, number
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '') != '', replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''),
                      replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')), ifNull(author_name, ''), replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
              )
      AND (repo_id, reviewer, author, day) IN (
            SELECT repo_id, reviewer, author, day FROM (
            SELECT e.repo_id AS repo_id, e.reviewer AS reviewer, e.author AS author, e.day AS day, e.end_key AS end_key, e.end_role AS end_role
            FROM (
                SELECT repo_id, reviewer, author, day, tupleElement(ep, 1) AS end_key, tupleElement(ep, 2) AS end_role
                FROM (
                    SELECT repo_id, reviewer, author, day FROM default.review_edges_daily
                    WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')
                  AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')
                  AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')
                  AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))
                    GROUP BY repo_id, reviewer, author, day
                )
                ARRAY JOIN [tuple(reviewer, 'rv'), tuple(author, 'au')] AS ep
            ) AS e
            INNER JOIN (
              SELECT repo_id, bot_key, max(role = 'r') AS in_r, max(role = 'a') AS in_a FROM (
                  SELECT repo_id, bot_key, 'r' AS role FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM (
                          SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning
                          FROM default.git_pull_request_reviews
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number, review_id) IN (
                                SELECT repo_id, number, review_id FROM default.git_pull_request_reviews
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND reviewer_type = 'bot'
                            )
                          GROUP BY repo_id, number, review_id
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [replaceRegexpAll(reviewer, '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''), reviewer] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
                  UNION ALL
                  SELECT repo_id, bot_key, 'a' AS role FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM (
                          SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning
                          FROM default.git_pull_requests
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number) IN (
                                SELECT repo_id, number FROM default.git_pull_requests
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND author_type = 'bot'
                            )
                          GROUP BY repo_id, number
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '') != '', replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''),
                      replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')), ifNull(author_name, ''), replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
              ) GROUP BY repo_id, bot_key
            ) AS k ON e.repo_id = k.repo_id AND e.end_key = k.bot_key
            WHERE (e.end_role = 'au' AND k.in_r = 1 AND k.in_a = 0) OR (e.end_role = 'rv' AND k.in_a = 1 AND k.in_r = 0)
            )
      )
    GROUP BY repo_id, reviewer, author, day
);

-- stmt3 CONTROL (can fail): stmt2 with ONLY the 2 provider-flag NOT IN lines removed (the [bot]-suffix and self rules stay).
-- Scans: edges x2, reviews x2, pull requests x2. WANT cross_pairs_kept_without_flag_rule = stmt1 cross_pairs (> 0).
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'review_edges_daily') * 2
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_request_reviews') * 2
    + (SELECT sum(rows) FROM system.parts WHERE active AND database = 'default' AND table = 'git_pull_requests') * 2 > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = 'default'
        AND table IN ('review_edges_daily', 'git_pull_request_reviews', 'git_pull_requests')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT count() AS cross_pairs_kept_without_flag_rule FROM (
    SELECT repo_id, reviewer, author, day, argMax(reviews_count, computed_at) AS reviews_count
    FROM default.review_edges_daily
    WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')
              AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')
                  AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')
                  AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))
      AND (repo_id, reviewer, author, day) IN (
            SELECT repo_id, reviewer, author, day FROM (
            SELECT e.repo_id AS repo_id, e.reviewer AS reviewer, e.author AS author, e.day AS day, e.end_key AS end_key, e.end_role AS end_role
            FROM (
                SELECT repo_id, reviewer, author, day, tupleElement(ep, 1) AS end_key, tupleElement(ep, 2) AS end_role
                FROM (
                    SELECT repo_id, reviewer, author, day FROM default.review_edges_daily
                    WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                  AND day >= toDate('@@SINCE@@') AND day <= toDate('@@UNTIL@@')
                  AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')
                  AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')
                  AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))
                    GROUP BY repo_id, reviewer, author, day
                )
                ARRAY JOIN [tuple(reviewer, 'rv'), tuple(author, 'au')] AS ep
            ) AS e
            INNER JOIN (
              SELECT repo_id, bot_key, max(role = 'r') AS in_r, max(role = 'a') AS in_a FROM (
                  SELECT repo_id, bot_key, 'r' AS role FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM (
                          SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning
                          FROM default.git_pull_request_reviews
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number, review_id) IN (
                                SELECT repo_id, number, review_id FROM default.git_pull_request_reviews
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND reviewer_type = 'bot'
                            )
                          GROUP BY repo_id, number, review_id
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [replaceRegexpAll(reviewer, '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''), reviewer] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
                  UNION ALL
                  SELECT repo_id, bot_key, 'a' AS role FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM (
                          SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning
                          FROM default.git_pull_requests
                          WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0
                            AND (repo_id, number) IN (
                                SELECT repo_id, number FROM default.git_pull_requests
                                WHERE startsWith(org_id, '@@ORG8@@') AND cost_gate = 0 AND author_type = 'bot'
                            )
                          GROUP BY repo_id, number
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [if(replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '') != '', replaceRegexpAll(ifNull(author_email, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', ''),
                      replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')), ifNull(author_name, ''), replaceRegexpAll(ifNull(author_name, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x1c|\\x1d|\\x1e|\\x1f|\\x20|| | | | | | | | | | | | | | | | | |　)+$', '')] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
              ) GROUP BY repo_id, bot_key
            ) AS k ON e.repo_id = k.repo_id AND e.end_key = k.bot_key
            WHERE (e.end_role = 'au' AND k.in_r = 1 AND k.in_a = 0) OR (e.end_role = 'rv' AND k.in_a = 1 AND k.in_r = 0)
            )
      )
    GROUP BY repo_id, reviewer, author, day
);
