---
page_id: op-ingestion
summary: Run bounded ingestion and backfills while protecting provider budgets, idempotency, and product freshness.
content_type: task-guide
owner: platform-operations
applicability: current
lifecycle: active
---

# Ingestion and backfill operations

1. Define provider, organization, repositories or projects, record families, and time range.
2. Estimate units, provider budget, queue capacity, and completion window.
3. Start a bounded slice first.
4. Monitor dispatch, running, retrying, failed, and completed units.
5. Verify idempotent writes and watermarks.
6. Expand only after the bounded slice advances product coverage correctly.
7. Record any residual gap or replay requirement.

Avoid repeatedly starting overlapping backfills for the same scope and period.

## Incremental windows

An incremental run plans one window per source and dataset. The window starts at
that dataset's stored watermark, less the configured watermark overlap. A
dataset with no watermark yet cold-starts at the configured initial sync depth,
capped by the organization's plan backfill limit. The window ends at the
requested upper bound, or at the current time when none was requested. A
successful unit stamps the watermark at its own window end — never at the
current time — so a partial window advances coverage only as far as it actually
read.

### Heavy-dataset window ratchet

Unit cost grows with window span. For heavy record families — commit statistics,
file records, blame, and test results — a single window covering a wide initial
sync depth can cost more than the provider budget allows for one unit. Such a
unit is deferred, stamps no watermark, and every later attempt recomputes the
same unaffordable span, so the dataset never starts.

Incremental windows for heavy record families are therefore capped in span. The
window still starts at the watermark or cold-start depth, but ends no later than
the start plus the cap. `SYNC_INCREMENTAL_HEAVY_MAX_WINDOW_DAYS` sets the cap;
the default is seven days, matching the proven backfill chunk size.

The cap must exceed the configured watermark overlap. The window starts at the
watermark less the overlap, so a cap at or below the overlap would end the window
at or before the watermark it started from; because watermark writes only ever
move forward, that write is discarded and the family re-reads the same slice on
every run. When `SYNC_WATERMARK_OVERLAP` is greater than or equal to the cap, the
planner widens the cap to exceed the overlap and records a warning naming both
values. Treat that warning as a configuration defect to correct, not as a healthy
steady state — the widened window is more expensive than the one requested.

Test results and CI/CD runs are planned as one unit when both are enabled. The
CI/CD dataset alone is not capped, so the cap applies to that unit's whole window
whenever test results take part.

GitHub lists workflow runs newest first, and one unit's run listing stops at its
page budget (10,000 runs). A unit that reaches the budget before the old end of
its window does not stamp its watermark, because runs at the old end were not
read. The planner then halves the next window of that repository once for each
such unit among its newest 24 units, down to one hour, so the following units
fit the budget and the watermark moves again. It logs
`sync.plan.testops_window_narrowed` with the window before and after. A unit
that stops at the artifact listing budget, or at the walk record bound, counts
the same way: a smaller window lists fewer runs while it is wider than a day,
and its runs always hold fewer report rows to read.

The report artifacts of one run can hold the same test cases: an aggregate and
its parts, or copies of one report. The decision is per group of such reports. A
report is dropped only when it is a proven lossless copy or partition of other
reports of its group (the same suite and case rows, no coverage of its own)
whose rows are written. The reason `aggregate_mismatch` reports a group where a
recognized copy or aggregate relationship fails the lossless check. One run can
have both kinds of group. A run's
reports pass three bounds: a per-run artifact cap of 25, which may also refuse
unclassified ZIPs (refused with `per_run_cap` for the component `run_artifacts`,
and each refused artifact gets its own `per_run_cap` marker), at most 200,000 parsed rows are
held, and the kept reports are written only while the run's budget has room:
about 200,000 rows and 115 MiB of JSON per destination table. A report refused
by the last two bounds is not written and is reported with the reason
`per_run_cap` for `run_reports` and its own marker; it can be a part of a group,
not the marked aggregate. A run lists its artifacts on one page of 100. When a run has more, the artifacts past
that page are never read, and the unit reports it with the reason `per_run_page_budget` for `run_artifacts`:
`reports_complete` is false and the run's completeness record names the reason. This reason does not hold the
watermark, because each walk lists the same first page. (The same reason for `run_jobs` does hold it.) A run over
the artifact cap that also has a second page reports both reasons for `run_artifacts`. A `per_run_cap` marker
names an artifact refused by either per-run bound: the marker carries no component. The reasons are in the `incomplete` list of the unit
result, merged by component and reason over the whole unit, so two reasons can
come from different runs; the stored per-run completeness record is the retained
verdict for that attempt, not proof that a later walk passed. The coverage gap
holds only its interval. Per-artifact markers are a sample of five; a marker
past the sample increments `skipped_artifacts_overflow` and sets its cause flag
in `skipped_artifact_cause_overflow`. Neither reason holds the watermark:
from the
same admission inputs a later walk decides the same way, so the unit stamps its
watermark unless another observation of the unit blocks it. The inputs can
change between walks: an artifact can expire, a newer attempt can replace a
report of the same name, and the row sizes include the sync time, so a run at a
budget edge can be decided differently. The unit logs a warning each time it
reads a run with a mismatch. Such a run is not read whole, so the unit can read
it again (the next range, a duplicate listing entry, a resumed page) and log the
warning again:

`provider run report artifacts match by case identity but fail the lossless check`

and counts in `dev_health_cicd_partial_success_total` under the reason
`aggregate_mismatch` when the mismatch is the unit's only cause, else under
`mixed`.

A unit that advances its watermark with only a late-rerun `page_budget_exhausted`
or `listing_saturated` cause counts under that reason in
`dev_health_cicd_partial_success_total`. A unit with several distinct causes
counts under `mixed`.

A GitHub CI/CD walk also stops at a record bound: a scheduled incremental CI/CD
unit writes at most 8,200,000 records, a full resync or test-results-only unit at
most 4,100,000, and a backfill unit at most 40,000,000. A unit stopped at its
bound does not stamp its watermark and counts as one blocked unit for the halving
above. The incremental CI/CD bound is the higher one because a busy repository
can produce more than 4,100,000 test-case rows inside the one-hour floor. A walk
near the bound holds its worker slot for several hours.

The work-item family of every provider (GitHub, GitLab, Jira, Linear) is capped
the same way, and a work-items unit holds exactly the half-open window
`[since, before)`. The GitLab `updated_before` bound is inclusive and the Jira
date bounds are widened for every user time zone (up to 50 hours beyond the
window on each side), so the fetch can return items that belong to the adjacent
window; the route drops them, and the adjacent window writes them once. Each
dropped item counts in `dev_health_work_items_outside_window_dropped_total{provider}`,
and a call that dropped any logs one Info line
`providersync.work_items.dropped_outside_window` (provider, window, `dropped`,
`kept`); the item itself is a Debug line. Dropping is the expected case on every
sync, so the counter is a rate to read, not an alert. `fetch_all` and a JQL
override are not windowed and drop nothing; because such a Jira dataset runs the
same full query in every unit, the planner plans it as ONE window (the whole
depth) instead of repeating that query per window. It logs
`sync.plan.work_items_full_query_window` and counts
`sync_plan_gate_total{outcome="full_query_window"}` for it.

A GitHub work-items unit lists issues in updated order, oldest first
(`sort=updated&direction=asc` with `since`), and stops at the first issue
updated at or after the window end, so a bounded window completes however many
newer issues the repository holds; an issue updated exactly at the end belongs
to the next window. This changes the order of the request compared with GitHub's default order (created, newest first), which would
read and skip every newer item without stopping; the issues written per window
are the same. Because an update-ordered list changes while it is read (an edited
issue moves to the end and shifts the rest up), the unit pages by key: each
request asks for one page since the update time of the last issue it read
(inclusive, repeats are de-duplicated by issue number), and only a tie of more
than one page inside one second continues by page number; running out of the
request cap fails the unit closed with a Warn and
`dev_health_github_work_items_issue_list_cap_exceeded_total`. The stop is the expected case: the unit logs one Info line
`github_work_items_issue_list` (window, pages, `stopped_at_window_end`) and
counts `dev_health_github_work_items_issue_list_stopped_total{reason="window_end"}`.
A same-second tie group of more than one page is paged by page number, so an edit during that read can shift one unseen issue into a page already read and the issue is missed. The Info line carries `tie_groups_over_one_page` and `dev_health_github_work_items_issue_list_tie_paged_total{reason="same_second"}` counts these groups.

Consequences to expect when reading run state:

- A capped run is a healthy partial run, not a failure. Its window end is behind
  the current time by design.
- Each successful tick stamps the watermark at its window end, so the next
  scheduled tick resumes exactly there. Coverage ratchets forward one capped
  window per tick with no gap and no overlap beyond the configured watermark
  overlap.
- A ninety-day cold start at the default cap reaches the current time after
  roughly thirteen ticks. On an hourly schedule that is about half a day of
  catch-up.
- A capped run finalizes as an ordinary successful run. Today there is no
  distinct run state, badge, or freshness signal that says "caught up to here
  only", so success alone does not mean the family has reached the current time.
  The advancing watermark is the observable evidence of progress: read the
  dataset's latest successful source timestamp across consecutive runs rather
  than inferring coverage from run status. Surfacing this lag directly is
  not yet surfaced directly.
- Catch-up is paced by the sync schedule. A heavy dataset that is far behind
  does not accelerate; to close a wide historical span faster, run a bounded
  backfill for that period instead.
- Light and medium record families are unaffected and keep a single
  full-depth incremental window.
- A run requested with an upper bound already covered by the dataset's watermark
  plans no unit for that dataset. If that leaves the whole run with no units, the
  run finalizes as failed. Read that as "the requested window was already
  covered", not as an ingestion fault. Scheduled runs do not request an upper
  bound and so never reach this state; only a manually requested past upper
  bound can.
- A run with no planned units always finalizes as failed, whatever the cause.
  That is deliberate: the alternative is a run that fetched nothing and reports
  success, which is a false claim of coverage. Finalization reports the cause the
  planner recorded on the run, and falls back to "No sync units planned" only
  when the planner recorded none. Read that fallback as "the reason was not
  captured" rather than as "the plan was legitimately empty" — the two look
  identical in the run row, and today the fallback is what most zero-unit runs
  show, because the planner paths that do record a cause terminalize the run
  themselves and never reach finalization. A planner that plans nothing on
  purpose and still lets the run dispatch — the scheduled path for a PagerDuty
  integration with no usable credential is the known case — records nothing, so
  its runs are indistinguishable from any other empty plan. Fixing that belongs
  in the planner, not in relaxing the failed status.
- `devhealth_sync_run_zero_unit_finalizations_total` breaks these runs down by
  provider and by the cause finalization used. A series dominated by the generic
  fallback is the signal that a planner path is discarding its own diagnosis, and
  names the provider to look at.

A watermark is never recorded beyond what the run actually read. A synchronization
timestamp reported by a provider is capped at the end of the unit's own window
before it is stored, because the unit only fetched up to that point — a value
beyond it would claim coverage of records that were never retrieved, and the next
run would start after them. Such a value can itself be in the past, so capping at
the current time alone does not prevent it.

A watermark is never recorded ahead of the current time. Whatever a run reports —
including a synchronization timestamp taken from a provider record — the recorded
value is capped at the current time before it is stored. A record carrying a
clock-skewed timestamp therefore cannot push a dataset's watermark into the
future, and a watermark that has been repaired cannot be pushed back into the
future by the next run. A cap of more than a minute is recorded as a warning and
usually means a provider record carried a skewed timestamp.

A stored watermark ahead of the current time is treated as corrupt. It can be
produced by a provider record carrying a skewed timestamp, or by a version of the
planner that predates these rules. Because watermark writes otherwise only move
forward, such a value cannot be corrected by an ordinary run and would stop the
dataset permanently: no unit would be planned, and the run would report "No sync
units planned" on every attempt. The planner therefore plans a short recovery
window instead, records a warning naming the stored value and the recovery
window, and the next successful run replaces the corrupt watermark with a valid
one. Records between the true last synchronized point and the recovery window are
not re-fetched — run a bounded backfill if that span matters.

These window rules — the end never in the future, and no unit for an already
covered range — apply to full resynchronization as well as incremental
synchronization. Both stamp the watermark at the window end on success, so both
carry the same consequences. Bounded backfills are separate: they never stamp a
watermark and legitimately target a historical range, so they keep their own
chunking and bounds.

Full resynchronization of a heavy record family is deliberately **not** capped.
The cap exists so repeated incremental runs can make progress; a one-shot full
resynchronization has no next run to continue from, so a capped window would
cover only the cap's span and then report success — claiming a completed resync
that did not happen. A full resync of a heavy family over a wide depth is
therefore expected to be expensive, and where it exceeds the provider budget it
terminalizes visibly and names the remedy rather than silently under-reading. To
rebuild deep history for a heavy family, use bounded backfills for the period
instead of a full resynchronization.

## GitLab work-item worker flags

The GitLab work-item sync reads five worker environment flags. Each flag is on
by default. Only `0`, `false`, `no` or `off` (trimmed, any case) turns a flag
off. `1`, `true`, `yes` and `on` keep it on. An unset flag, or any other value,
keeps the default and logs `providersync.env_flag_ignored` for the other values.

| Flag | Effect when off |
| --- | --- |
| `GITLAB_FETCH_EPICS` | No issue is linked to its epic. |
| `GITLAB_INCLUDE_MRS` | The merge request pass is skipped. |
| `GITLAB_FETCH_NOTES` | Issue and merge request notes (comments) are not fetched. |
| `GITLAB_FETCH_LINKS` | Issue-to-issue links are not fetched. |
| `GITLAB_FETCH_MILESTONES` | Milestones are not fetched. |

`GITLAB_FETCH_LINKS` gates issue-to-issue links only. The `closed_by` fetch
(issue to merge request) is never gated by a flag.
