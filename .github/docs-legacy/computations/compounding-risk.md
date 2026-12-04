# Compounding Risk

> _High churn meeting high complexity meeting low ownership meeting slow review._

Compounding Risk is a deterministic, inspectable composite signal that flags
where change pressure is overlapping with architectural and operational risk.
It is the canonical "Compounding Risk" wedge from
[`dev-health-product-market-simplification.md`](https://github.com/full-chaos/dev-health-ops/blob/main/docs/product/dev-health-product-market-simplification.md)
and is consumed by the `/risk/compounding` web surface (CHAOS-1642).

This document specifies the formula. The implementation lives in
`src/dev_health_ops/metrics/compounding_risk.py`; the persisted output lives
in the `compounding_risk_daily` ClickHouse table.

---

## Inputs

For each `(org_id, repo_id, day)` row, four signals are combined:

| Component | Source | Field |
|---|---|---|
| Churn | `repo_metrics_daily` | `rework_churn_ratio_30d` (`NULL`, a missing input, when the window has no file stats; migration 179) |
| Complexity trend | `repo_complexity_daily` | relative change in `cyclomatic_per_kloc` over the trailing window |
| Ownership concentration | `repo_metrics_daily` | `max(single_owner_file_ratio_30d, code_ownership_gini)` |
| Review latency (tail) | `git_pull_requests` | p90 hours from `created_at` to `first_review_at` of the pull requests merged in the window |

Window: trailing 30 days, inclusive of the row's day, for every input. The review input
was the one-day `repo_metrics_daily.pr_first_review_p90_hours` until migration 121
(ruling D5984): one day held a reviewed merge on few days, so most rows scored without
it. It is now computed over the pull requests merged in the 30 days, with the same
percentile as `pr_first_review_p90_hours` (linear interpolation). Its weight is unchanged.

**Review window (stored, not scored).** Every row written after migration 121 also
stores the window behind the review input: `merged_prs_30d` (pull requests merged in
the window), `reviewed_prs_30d` (of them, with a first review) and `review_share_30d`
(`reviewed / merged`). The share is `NULL` when nothing merged in the window: no merge
is not a share of zero. A repository with merges and no review has a share of `0.0`
and no review latency: few reviews is a signal, not missing data. The three columns
are `NULL` on rows written before migration 121 and on rows of zeros of the stale-key
rule. GraphQL `compoundingRisk` serves them on each point's components as
`mergedPrs30d`, `reviewedPrs30d` and `reviewShare30d` (CHAOS-9400): as stored, null
for null; a team point derived from repository rows adds the counts of the rows that
hold a window and takes the share of the sums. The complexity delta uses the first-half-versus-second-half
average so a recent rise in complexity is captured even when absolute values are small.

Inputs come from the current `(org_id, repo_id, day)` compute row. The score is the
weighted mean over the inputs that are present: the weights are renormalized over
them (`score = sum(w_i * n_i) / sum(w_i)` over the present inputs), and a missing
input is never counted as zero. There is no cap at a low coverage. The row says how
much of the weight was present: `coverage` (served beside the score, derived from
the stored weights and component norms) is the sum of the weights of the present
inputs over the sum of all four. Only when NO input is present is the persisted
score `NULL` and the severity `unknown`, and then there is no coverage either. A row
written before this rule keeps its `NULL` score until a tagged recompute of its day.
**Missing data is not zero risk.**

Read surfaces resolve to the most recent day within the window on which no scope
lacks a score (the Home risk signal) or to the day asked for (the GraphQL
`compoundingRisk` query). A scope with some inputs missing now carries a score and
its coverage; a scope with no input at all stays `unknown`, and a day that holds one
is skipped by the Home risk signal. If no such day exists in the window, the score
is unavailable rather than carried forward or recomputed. Every surface that serves
the score serves its coverage with it (`CompoundingRiskPoint.coverage`,
`HomeSignal.coverage`, the recommendation rationale); a team point is the mean score
and the mean coverage over the same rows, the rows that carry a score. The backfill
diagnostics field `compounding_risk_non_null_rows` counts rows with a score, which now
means "at least one input present" (it meant "all four" before).

---

## Formula

```
churn_norm        = clamp01( max(0, rework_churn) / CHURN_REF )           # CHURN_REF = 0.30
complexity_norm   = clamp01( max(0, complexity_delta) / COMPLEXITY_REF )  # COMPLEXITY_REF = 0.20
ownership_norm    = clamp01( max(single_owner_ratio, ownership_gini) )    # already in [0, 1]
review_norm       = clamp01( max(0, review_latency_p90h) / REVIEW_REF )   # REVIEW_REF = 48h

# over the inputs that are PRESENT (an input with no data is left out, never zero):
present           = { i : the input i has data }
compounding_risk  = ( sum over present of  W_i * norm_i ) / ( sum over present of  W_i )
coverage          = ( sum over present of  W_i ) / ( sum over all four of  W_i )      # in [0, 1]
                    # served only beside a score; no input present => compounding_risk is NULL

# with all four present the denominator is 1.0 and the result is the plain weighted sum:
#     W_CHURN * churn_norm + W_COMPLEXITY * complexity_norm
#   + W_OWNERSHIP * ownership_norm + W_REVIEW * review_norm
```

Default weights (must sum to `1.0`; enforced at construction time):

| Weight | Default |
|---|---|
| `W_CHURN` | 0.30 |
| `W_COMPLEXITY` | 0.30 |
| `W_OWNERSHIP` | 0.20 |
| `W_REVIEW` | 0.20 |

The composite is always in `[0, 1]`.

Reference values are intentional saturation thresholds, **not** caps on the
underlying inputs. They are documented constants in
`metrics/compounding_risk.py::REFERENCE_VALUES`.

---

## Severity

| Score | Severity |
|---|---|
| `score is None` | `unknown` |
| `score < 0.40` | `low` |
| `0.40 <= score < 0.65` | `elevated` |
| `score >= 0.65` | `high` |

Thresholds and weights are persisted with each row. **Historical rows retain
the bucket they were computed under**, so changes to defaults do not silently
re-bucket past data.

---

## Persistence

Table: `compounding_risk_daily` (migration `040_compounding_risk_daily.sql`).

Append-only with `computed_at`. Read latest with:

```sql
SELECT
  scope_id,
  argMax(compounding_risk, computed_at)   AS score,
  argMax(severity, computed_at)            AS severity,
  argMax(churn_norm, computed_at)          AS churn_norm,
  argMax(complexity_norm, computed_at)     AS complexity_norm,
  argMax(ownership_norm, computed_at)      AS ownership_norm,
  argMax(review_norm, computed_at)         AS review_norm
FROM compounding_risk_daily
WHERE org_id = 'demo-org'
  AND scope = 'repo'
  AND day = today()
GROUP BY scope_id
ORDER BY score DESC NULLS LAST;
```

Every row carries:
- the **composite score** and **severity**,
- the **four normalized components** (so each contribution is visible),
- the **raw inputs** (so the score can be re-derived by hand),
- the **review window** behind the review input (`merged_prs_30d`, `reviewed_prs_30d`,
  `review_share_30d`),
- the **weights and thresholds in force at compute time** (audit trail).

This is the inspectability contract — no opaque scoring.

---

## Scope

v1 persists **repo-scope rows** and, when a repo-to-team mapping is available,
**team-scope rows**. Team rows aggregate the resolved per-repo raw inputs by
unweighted mean and then apply the same formula, preserving inspectability. The
review window of a team row ADDS the counts of its repositories, so its
`review_share_30d` is reviewed over merged across them, not a mean of shares. The
GraphQL resolver still supports read-time aggregation as a compatibility
fallback when persisted team rows are absent.

Per the no-surveillance contract, **there is no per-person scope** for this
metric, and the web surface explicitly locks the scope picker against it.

---

## Orchestration

Compounding Risk runs as part of `dev-hops metrics daily` and can also be
recomputed from persisted inputs with `dev-hops metrics compounding-risk`:

1. `compute_daily_metrics` writes `repo_metrics_daily` for the day.
2. `build_compounding_risk_rows_for_day` reads the just-written
   `repo_metrics_daily` rows and queries `repo_complexity_daily` for the
   current row's complexity delta.
3. The resulting rows are written via `sink.write_compounding_risk_daily(...)`.

No new connector or processor work is required; the pipeline already
captures every input.

---

## Non-negotiables

- ClickHouse-only persistence.
- Sink-only writes; no file exports.
- Deterministic compute; no LLM at compute time.
- No per-person scope.
- Score is always inspectable: weights, thresholds, raw inputs, and
  normalized components are all persisted alongside the score.
