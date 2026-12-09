// Package reviewedges is the Go port of
// dev_health_ops.api.graphql.resolvers.review_edges.resolve_review_edges
// (ops/src/dev_health_ops/api/graphql/resolvers/review_edges.py),
// CHAOS-4352 plan §6 Wave 2's canary operation, ported after CHAOS-4368
// Part A (#1980, commit 8d34d8b6e) made the Python resolver's row order
// deterministic -- a prerequisite for the Go/Python parity comparator,
// which cannot validly compare two non-deterministic outputs.
//
// Ported deliberately verbatim: same inner-subquery dedup
// (`argMax(reviews_count, computed_at)` per `(repo_id, reviewer, author,
// day)`: a recompute/backfill writes a newer copy of a key, and
// `review_edges_daily` drops the older copy only at a later merge), same
// `ORDER BY reviews_count DESC, repo_id, reviewer, author, day` (the
// Part-A deterministic tie-break -- the resolver's own GROUP BY key,
// already a total order over the deduplicated row set), same optional
// repo_ids filter (resolved through the org-scoped `repos` catalog by
// slug OR UUID string, exactly as `_fetch_review_edges` does), and the
// same limit clamp (1..2000, `MAX_REVIEW_EDGES_ROWS`).
//
// Side effects: none to replicate. Verified by reading
// `resolve_review_edges`/`_fetch_review_edges` top to bottom: one
// read-only ClickHouse query via `query_dicts` and a dataclass
// construction -- no telemetry/audit hook call inside it or anything it
// calls (same finding class as `featureflags`'s doc comment; unlike
// `home`/investment analytics, which plan §5 calls out by name).
//
// Missing-table behavior deliberately differs from `featureflags`: unlike
// `resolve_feature_flags`, `resolve_review_edges` has NO try/except around
// its ClickHouse call and `ReviewEdgesResult` has no `degradedReason`
// field at all -- a missing `review_edges_daily` table is a real error on
// the Python side, not a degraded empty result. This port does not invent
// a degraded path Python doesn't have; a ClickHouse error propagates as a
// Go error (and, via schema.resolvers.go, a GraphQL error), matching
// Python's actual behavior exactly.
package reviewedges

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// MaxRows mirrors Python's MAX_REVIEW_EDGES_ROWS -- a hard cap on returned
// rows to protect against pathological date ranges.
const MaxRows = 2000

// QueryClient is the read-only ClickHouse query boundary this package
// needs -- same shape as featureflags.QueryClient (declared independently
// per that package's own doc comment: this operation's query shape does
// not fit dev-health-go/readers' id-keyed convention, and adding a reader
// there is a separate, version-bump-owning change owned by the worker
// orchestrator, not this lane). *clickhouse.Client satisfies this
// interface directly.
type QueryClient interface {
	Query(ctx context.Context, statement string, bindings []clickhouse.Binding) (clickhouse.RowScanner, error)
}

// clampLimit bounds a caller-supplied limit to a safe 1..MaxRows range,
// mirroring resolve_review_edges's `effective_limit = max(1, min(raw_limit,
// MAX_REVIEW_EDGES_ROWS))`.
func clampLimit(limit int) int {
	if limit < 1 {
		return 1
	}
	if limit > MaxRows {
		return MaxRows
	}
	return limit
}

// ExcludedIdentitiesFragment is the read-time exclusion of provider bots and self pairs
// (CHAOS-7787, RN-5, ruling 63), ANDed into the inner query's WHERE right after the window
// (before the repo and team filters, the GROUP BY, the LIMIT and the total), so the cut and
// totalCount only ever see the kept rows. Reviewer and author are GROUP BY keys, so filtering the
// rows is the same as filtering the deduplicated pairs.
//
//   - A bot is a login ending in "[bot]" (GitHub reserves the bracketed login for App actors; the
//     same test teamattribution uses).
//   - A bot is also an identity the provider flags as one on that repository (CHAOS-7987), in
//     either role: a login flagged as a review author or as a pull request author is a bot as
//     reviewer AND as author (CHAOS-15180). Both ends are tested against the one set botKeySet.
//     A GitHub review author's login carries no "[bot]" suffix, so only this flag catches a GitHub
//     bot reviewer. GitLab states the flag for an author only.
//   - A self pair is reviewer = author, compared lower-cased and trimmed. Reviewer is the login or
//     display name and author is the email when there is one, so only the same-string case is
//     caught.
//
// The golden test (which pins this statement to the python-recorded text) strips this fragment
// and the window total, and nothing else.
var ExcludedIdentitiesFragment = `
              AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')
              AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')
              AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))
              AND (repo_id, reviewer) NOT IN (` + botKeySet + `
              )
              AND (repo_id, author) NOT IN (` + botKeySet + `
              )`

// botKeySet is the org-scoped (repo_id, bot_key) set of the identities the provider flags as bots, of both roles: a
// review row's reviewer_type and a pull request row's author_type. The flag is read from the WINNING version of each
// stored row: argMax by last_synced (the version column of both ReplacingMergeTree tables) per sorting key under the
// org, (repo_id, number, review_id) and (repo_id, number). So an old 'bot' version under a newer 'user' version does
// not count, before or after the merge. The aggregate reads only the keys with ANY stored 'bot' version (a semi-join
// prefilter on the sorting key), never every review and pull request row of the org: a key with no 'bot' version
// cannot win as 'bot', and a key that went user -> bot keeps every version of it for argMax. The type and the
// identity are taken from the winning version as a tuple (argMax of a single Nullable column skips a NULL and would
// mix versions). Each flagged row gives the keys the daily job writes for it (NormalizeGitIdentity: the stripped
// email, else the stripped name; a reviewer is the stripped name) and the plain stored value; a pull request author
// also gives its stripped name, the key the same account has as a reviewer when its authored edges are keyed by its
// email. An empty key and the daily placeholder "unknown" are never keys. The key is (repository, identity): one
// flagged row cuts every edge of that identity on that repository, older days included.
var botKeySet = `
                  SELECT repo_id, bot_key FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS reviewer FROM (
                          SELECT repo_id, argMax(tuple(reviewer_type, reviewer), last_synced) AS winning
                          FROM git_pull_request_reviews
                          WHERE org_id = {org_id:String}
                            AND (repo_id, number, review_id) IN (
                                SELECT repo_id, number, review_id FROM git_pull_request_reviews
                                WHERE org_id = {org_id:String} AND reviewer_type = 'bot'
                            )
                          GROUP BY repo_id, number, review_id
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [` + stripSQL("reviewer") + `, reviewer] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'
                  UNION ALL
                  SELECT repo_id, bot_key FROM (
                      SELECT repo_id, tupleElement(winning, 2) AS author_name, tupleElement(winning, 3) AS author_email FROM (
                          SELECT repo_id, argMax(tuple(author_type, author_name, author_email), last_synced) AS winning
                          FROM git_pull_requests
                          WHERE org_id = {org_id:String}
                            AND (repo_id, number) IN (
                                SELECT repo_id, number FROM git_pull_requests
                                WHERE org_id = {org_id:String} AND author_type = 'bot'
                            )
                          GROUP BY repo_id, number
                          HAVING tupleElement(winning, 1) = 'bot'
                      )
                  )
                  ARRAY JOIN [if(` + stripSQL("ifNull(author_email, '')") + ` != '', ` + stripSQL("ifNull(author_email, '')") + `,
                      ` + stripSQL("ifNull(author_name, '')") + `), ifNull(author_name, ''), ` + stripSQL("ifNull(author_name, '')") + `] AS bot_key
                  WHERE bot_key != '' AND bot_key != 'unknown'`

// totalCountColumn is the total of the page's statement: a window count over every row of the
// outer SELECT, computed before its ORDER BY and LIMIT, so the page and its total are read from
// one state of the table.
const totalCountColumn = `,
            count() OVER () AS total_count`

// stripSQL is pythonparity.Strip of a ClickHouse String expression: the strip NormalizeGitIdentity applies when the
// daily job writes an edge key. ClickHouse trimBoth trims only ' '.
func stripSQL(expr string) string {
	return "replaceRegexpAll(" + expr + ", '" + pythonStripPattern + "', '')"
}

// pythonStripPattern matches a leading or trailing run of pythonparity.IsSpace runes. Each rune is a literal
// alternative, not a class member: a class would split a multi-byte rune into bytes if the regex engine runs in byte
// mode (deploymentstatus.CanceledExclusionSQL uses the same form).
var pythonStripPattern = func() string {
	var alternatives []string
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !pythonparity.IsSpace(r) {
			continue
		}
		if r < utf8.RuneSelf {
			// Doubled backslash: the SQL string literal unescapes it once.
			alternatives = append(alternatives, fmt.Sprintf(`\\x%02x`, r))
			continue
		}
		alternatives = append(alternatives, string(r))
	}
	run := "(?:" + strings.Join(alternatives, "|") + ")+"
	return "^" + run + "|" + run + "$"
}()

// Resolve ports resolve_review_edges/_fetch_review_edges. orgID must
// already be the AUTHORIZED org (the caller's verified envelope claim,
// not necessarily the client-supplied `input.orgId` GraphQL argument --
// see schema.resolvers.go's ReviewEdges for why: Python's resolver
// silently prefers the authorized org over a mismatched GraphQL argument
// rather than erroring, and this port reproduces that same
// "authorized org always wins" behavior by construction, taking only one
// org parameter). limit is clamped internally, same as Python -- callers
// must not pre-clamp and must not trust the GraphQL schema's default
// alone (a client can send any value).
func Resolve(ctx context.Context, client QueryClient, orgID string, sinceDate, untilDate graphqldate.Date, repoIDs []string, limit int) (*model.ReviewEdgesResult, error) {
	return ResolveScoped(ctx, client, orgID, sinceDate, untilDate, Scope{RepoIDs: repoIDs}, limit)
}

// Scope narrows the edges to a set of repositories. Both fields are optional and, when both are
// given, BOTH apply (a pair must be on a listed repository AND on a repository a listed team
// owns): the two are filters of one list. Team = repository OWNERSHIP only
// (teamscope.RepoCondition, from team_repo_ownership), never person membership. This differs
// from the home route, which ORs explicit repositories with a team's.
type Scope struct {
	RepoIDs []string
	// TeamIDs are team ids; blank ids are dropped, and no ids left means no team scope.
	TeamIDs []string
	// AsOf is the one instant the ownership is read at; the zero value means now (UTC).
	AsOf time.Time
}

// ResolveScoped is Resolve with a Scope. With a zero Scope.TeamIDs it issues the same statement
// and bindings as Resolve always did (the frozen golden pins that).
func ResolveScoped(ctx context.Context, client QueryClient, orgID string, sinceDate, untilDate graphqldate.Date, scope Scope, limit int) (*model.ReviewEdgesResult, error) {
	if client == nil {
		return nil, errors.New("reviewedges: clickhouse client is required")
	}

	bindings := []clickhouse.Binding{
		{Name: "org_id", Value: orgID},
		{Name: "since_date", Value: sinceDate.String()},
		{Name: "until_date", Value: untilDate.String()},
		{Name: "limit_n", Value: clampLimit(limit)},
	}

	repoIDs := scope.RepoIDs
	repoFilter := ""
	if len(repoIDs) > 0 {
		repoFilter = `
              AND repo_id IN (
                  SELECT id FROM repos
                  WHERE org_id = {org_id:String}
                    AND (repo IN {repo_ids:Array(String)} OR toString(id) IN {repo_ids:Array(String)})
              )`
		bindings = append(bindings, clickhouse.Binding{Name: "repo_ids", Value: repoIDs})
	}

	// A team scope is ANDed in beside the repo filter: inside the inner query's WHERE, so it
	// narrows the rows BEFORE the dedup and the LIMIT (a small team is never starved by other
	// teams' bigger rows). repo_id is a UUID column and the condition compares ids as strings.
	asOf := scope.AsOf
	if asOf.IsZero() {
		asOf = time.Now().UTC()
	}
	if teamCondition, teamBindings := teamscope.RepoCondition(orgID, "toString(repo_id)", scope.TeamIDs, asOf); teamCondition != "" {
		repoFilter += "\n              AND " + teamCondition
		bindings = append(bindings, teamBindings...)
	}

	// The deduplicated (pair, day) rows under the org, window, repo and team filters. The page and
	// its total are read from these rows in one statement (totalCountColumn).
	inner := `SELECT
                repo_id,
                reviewer,
                author,
                day,
                argMax(reviews_count, computed_at) AS reviews_count
            FROM review_edges_daily
            WHERE org_id = {org_id:String}
              AND day >= {since_date:Date}
              AND day <= {until_date:Date}` + ExcludedIdentitiesFragment + repoFilter + `
            GROUP BY repo_id, reviewer, author, day`

	query := `
        SELECT
            reviewer,
            author,
            reviews_count,
            day,
            toString(repo_id) AS repo_id` + totalCountColumn + `
        FROM (
            ` + inner + `
        )
        ORDER BY reviews_count DESC, repo_id, reviewer, author, day
        LIMIT {limit_n:UInt64}`

	rows, err := client.Query(ctx, query, bindings)
	if err != nil {
		return nil, fmt.Errorf("reviewedges: query: %w", err)
	}
	defer rows.Close()

	// Non-nil even with zero rows: the schema declares
	// edges: [ReviewEdgeRow!]! (non-null list) -- same "initialize
	// explicitly" convention featureflags.Resolve documents.
	edges := []model.ReviewEdgeRow{}
	total := 0
	for rows.Next() {
		var reviewer, author, repoID string
		// ClickHouse's `reviews_count` column is UInt32 (migration 004);
		// the native Go driver rejects scanning a UInt32 column into a
		// signed destination outright, the same class of mismatch
		// dev-health-go/readers' PullRequestStateRow.Number doc comment
		// documents. Scan into uint32, convert to int (the model field's
		// type) only after the value is safely in Go.
		var reviewsCount uint32
		var day time.Time
		var totalCount uint64
		if scanErr := rows.Scan(&reviewer, &author, &reviewsCount, &day, &repoID, &totalCount); scanErr != nil {
			return nil, fmt.Errorf("reviewedges: scan: %w", scanErr)
		}
		total = int(totalCount)
		edge := model.ReviewEdgeRow{
			Reviewer:     reviewer,
			Author:       author,
			ReviewsCount: int(reviewsCount),
			Day:          graphqldate.New(day),
		}
		// Mirrors Python's `repo_id=str(row["repo_id"]) if
		// row.get("repo_id") else None`: only a non-empty string counts.
		// repo_id is a NOT NULL UUID column, so toString(repo_id) never
		// actually produces "" in practice, but the check is kept for
		// exact behavioral parity rather than assumed.
		if repoID != "" {
			id := repoID
			edge.RepoID = &id
		}
		edges = append(edges, edge)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reviewedges: rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("reviewedges: close rows: %w", err)
	}

	// CHAOS-8485: the display names and the keys of the people of the returned rows.
	if err := attachPeople(ctx, client, orgID, edges); err != nil {
		return nil, err
	}

	return &model.ReviewEdgesResult{
		Edges:      edges,
		TotalCount: total,
		Truncated:  total > len(edges),
	}, nil
}
