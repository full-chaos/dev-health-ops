---
page_id: con-team-attribution
summary: Work-item team attribution — the 9-source precedence model, provider coverage contract, drift-review reconciliation, the Go worker transport, and the recovery/backfill runbook.
content_type: architecture
owner: engineering
source_of_truth:
  - internal/teamattribution/cascade.go
  - internal/providersync/team_repo_ownership_derivation_clickhouse.go
  - internal/synccli/teamscatalog.go
  - internal/chmigrate/history/051_team_attribution_dimensions.sql
  - internal/chmigrate/history/053_manual_attribution_fallbacks.sql
  - internal/workerservice/daily.go
applicability: current
lifecycle: active
---

# Architecture: Work-Item Team Attribution & Linked-Issue Inheritance

**Status:** Authoritative
**Scope:** dev-health-ops (metrics/compute, sync, loaders, providers) and the Go worker transport that dispatches it
**Related:** [Platform architecture](platform.md), [Data and storage boundaries](data-and-storage.md),
[Work Graph reference](../../reference/data-models/work-graph.md), [Work Graph guide](../../use/code-and-relationships/work-graph.md)

Investment work units can also inherit a repository through issue ancestry or
children after direct repository evidence. That compute-time repository cascade
is separate from the work-item team precedence below. Its multi-pass behavior,
ambiguity rules, and persisted provenance are defined in
[Investment repository inheritance](../../reference/data-models/investment.md#repository-inheritance).
There is no final team-ownership fallback. A unit with no repository evidence is unattributed: a team's
repositories are never a unit's repository, and no team, project, member or
manual ownership of any provider reaches an investment allocation. See
[Investment: units without repository evidence](../../reference/data-models/investment.md#units-without-repository-evidence).
Older allocation generations written by that fallback are replaced unit by unit
as materialization recomputes the units.

> First slice of the system-wide architecture-documentation epic. Documents how
> every work item (issue, PR, MR) is stamped with a `team_id`, why PRs used to
> land as `unassigned`, and how cross-provider linked-issue inheritance recovers
> team attribution for the investment **allocation-coverage** and
> **team-exchange chord** views.

## Why this exists

Team resolution historically used three signals — the provider work scope
(repo / project key), the Linear/Jira project key, and assignee membership.
**A GitHub/GitLab PR matches none of them**: its repo rarely maps 1:1 to a
team, it has no project key, and its author often isn't a team member. So PRs
were stamped `team_id = 'unassigned'` and never shared a team dimension with
the issue trackers — leaving TEAM COVERAGE at 0% and the team-exchange chord
empty (no two teams ever co-occur on a work scope).

The fix adds a fourth, **provider-agnostic** tier: a work item with no team of
its own inherits the team of an issue it links to via `work_item_dependencies`.
A GitHub PR closing Linear `ENG-2400` borrows that issue's `ENG` team.

> **Author membership (2026-08-24).** "Author often isn't a team member" was true but
> incomplete: `assignee_membership` (rank 4) only ever read the item's
> **assignee** — GitHub's assignee field, distinct from and far less commonly
> set than the PR's **author**. A PR opened by a team member with no assignee,
> no repo_patterns row, and no linked issue fell all the way through to
> `unassigned` even though the author WAS resolvable — 18.47% of local work
> units, all PR-only evidence against this project's own repos, no linked
> issue. The fix adds the item's reporter (author) as a membership candidate,
> resolved through the same org-scoped identity lookup as the assignee. No
> pathway change: GitHub PRs were already modeled as `WorkItem`s and already
> flowed into this resolver (`providers/github/normalize.py:541` /
> `internal/providersync/github_work_items_rows.go:517`).
> **Author is its OWN rank 6, NOT `assignee_membership`'s rank 4.** The initial implementation
> folded the author candidate into `assignee_membership` (still rank 4, no new precedence tier), which let a person-shaped signal beat a real `linked_issue` donor (rank 5) far more
> often than the pre-existing assignee mechanism ever did, since an author is
> set on nearly every PR while an assignee rarely is. An author is a PERSON signal, "at best a low-precedence fallback" — it must
> NOT beat a real linked_issue donor. The fix gives the author candidate its
> own source, `author_membership`, ranked BELOW `linked_issue` (5) and ABOVE
> `manual_fallback` (now 7) — this widens the `Enum8` (migration 078; CS1's
> own migrate-before-emit rule) and adds a 9th precedence stage. See
> `metrics/compute_work_items.py:405-642` and
> `internal/teamattribution` (the Go owner; the sync-time loader was removed with the deriver).

> **Team attribution rule (2026-08-26).** Plain wording (used wherever this rule is described, including docs and evidence strings): *"A work item gets a team from the
> project/repo it lives in. That is team attribution. If that finds nothing,
> we look at the person on the item (assignee, or PR author). If that person
> is mapped to one team, the item goes to that team. If the person is mapped
> to two or more teams, we do not guess — the item stays unassigned."*
> "Mapped" means the ClickHouse team mappings — an admin-authored override
> when one exists, provider-imported membership otherwise.
>
> `assignee_membership` (rank 4) and `author_membership` (rank 6) are
> membership-shaped signals, resolved by a shared TWO-LAYER lookup
> (`_resolve_membership` / `resolveMembership`, one exactly-one-team gate,
> applied identically to both layers):
>
> 1. **Admin layer (the override, authoritative).** `identities`
>    (canonical_id → team_ids, provider_identities — written by
>    `/org/admin/identities`) ∪ `teams.manual_members` (a facet roster —
>    written ONLY by `ClickHouseTeamAdminService.add_members`/
>    `remove_members`/`set_members`, the admin Identities screen and the
>    drift-approval flow; provider-untagged: a bare `manual_members` entry
>    with no backing `identities` row still resolves, matched by normalized
>    equality with no provider tag). An identity's admin-authorized team set
>    is `identities.team_ids` ∪ every active team whose `teams.manual_members`
>    contains one of the identity's facets — the union matters because the
>    drift-approval admin action (`apply_identity_membership_change`,
>    `api/services/configuration/clickhouse_identity_drift.py`) writes
>    `teams.manual_members` directly without updating `identities.team_ids`.
>    If this layer has ANY candidate for the identity, it decides outright —
>    1 team attributes, 2+ teams is `unassigned` (`ambiguous_admin_membership`,
>    evidence lists the colliding team ids) and does **not** fall through to
>    layer 2: an ambiguous admin mapping is a data problem to fix, not to
>    route around.
>
>    `teams.manual_members` (migration `079_teams_manual_members.py` -- a
>    Python migration, not pure DDL, since it also backfills from
>    `identities.team_ids` for pre-existing admin-mapped identities) is a later fix, not the original design: an earlier revision treated ALL of `teams.members` as the override, but provider auto-import
>    writes UNREVIEWED roster rows straight into `teams.members` too
>    (`ClickHouseTeamDriftProjector.project_team`'s `AUTO_APPLY_POLICY`
>    branch, for any identity that doesn't conflict with an existing manual
>    override) — so a roster entry imported from ONE provider could become
>    the authoritative, ambiguity-suppressing answer for a DIFFERENT
>    provider's work item sharing the same identity string. `manual_members`
>    is the admin-EXCLUSIVE subset (confirmed by tracing every write site);
>    provider auto-import carries it forward unchanged on every sync write
>    and never sets or clears it: every writer that does not edit the roster
>    reads it from `teams FINAL` inside its own insert statement, and an admin
>    add or remove applies its change there too; a team the id carry moves to
>    a new id takes the roster of its old id, read there when the old id
>    changed after the carry read it. An admin delete ends the
>    roster: a team re-created by sync after an admin delete starts with an
>    empty manual roster. The roster column
>    `teams.members` is gone (no Go reader or writer; the frozen Python code still names it; migration 118 drops the
>    column): the provider layer below is `team_memberships` alone.
> 2. **Provider layer (the fallback).** `team_memberships`, populated
>    by the four provider team-catalog syncs. (The mixed-provenance roster column `teams.members` is no longer part of this layer.) Consulted ONLY when layer 1 has zero candidates for
>    that identity (*"manual is override — if the override
>    exists, use it, else use attribution from providers"*; *"admin is an override, not a default — it's the
>    sync config mapping, but admin can override it in the panel"*). Same
>    one-team gate: ambiguous here is `ambiguous_provider_membership`;
>    nothing in either layer is `no_membership`.
>
>    **Inactive teams.** An inactive team takes no work item
>    (`dropInactiveTeamCandidates`), so the gate also drops inactive teams
>    BEFORE it counts teams, in both layers, with the same test
>    (`candidateNamesInactiveTeam`): a person of inactive T1 and active T2
>    attributes to T2 (not `ambiguous_*_membership`); a person of inactive teams
>    only is `no_membership`; an admin layer whose teams are all inactive has
>    no candidate and falls through to the provider layer; two ACTIVE teams stay
>    ambiguous. Python never filtered inactive teams; Go drops them before the
>    gate counts. For inactive-team cases, both the winner and the reason can
>    differ from the Python answer. Asserted by `TestMembershipGateCountsOnlyActiveTeams`,
>    `TestAnInactiveOnlyAdminLayerFallsThroughToTheProviderLayer` and
>    `TestAMemberOfAnInactiveAndAnActiveTeamResolvesToTheActiveTeam`.
>
> `team_memberships` keeps its other consumer (drift/conflict review, §0.5)
> untouched — this rule only changes which candidate source(s) attribution
> reads and in what order, not what writes `team_memberships` or how drift
> review reconciles it.
>
> The pre-existing single-team ambiguity gate (previously
> author-only, provider-layer-only) now applies to BOTH assignee and author,
> and to BOTH layers (assignee previously had no gate at all — an ambiguous
> member's ranking by specificity/priority silently picked an arbitrary
> winner, the exact defect this rule removes). Telemetry rides the
> existing `no_candidate:<reason>` evidence mechanism (already generalized by
> `work_item_team_attribution_metric_source` /
> `githubWorkItemTeamAttributionMetricSource` — those mappers strip any
> `:<team ids>` suffix before it becomes a Prometheus label, a cardinality
> guard, while the full reason + team ids stay in the persisted `evidence`
> column for an admin to act on): `no_membership` (neither layer has any
> mapping), `ambiguous_admin_membership:<ids>`, `ambiguous_provider_membership:<ids>`
> (precedence in that order when more than one applies), `bot_author`
> (author path only, unchanged).
>
> Net effect: the precedence ladder, its ranks, its Enum8 codes and its
> donor-eligibility set are **unchanged by this rule** — only HOW
> `assignee_membership`/`author_membership` resolve changed (a two-layer
> lookup replacing a single flat one). See
> `metrics/compute_work_items.py::_resolve_membership`/`resolve_team_attribution`
> and
> `internal/providersync/github_work_items_derivation_context.go::resolveMembership`/`resolve`.
>
> **Regression, not new design.** This override existed before: the
> ClickHouse-backed roster resolver (`providers/teams.py::_build_member_to_team`,
> reachable via `load_team_resolver_from_store` reading `teams.members`) is
> the ancestor this rule restores as the admin layer's manual-facet half —
> now via the narrower, provably admin-exclusive `teams.manual_members`
> column rather than the mixed-provenance `teams.members` an earlier
> revision used, per the fix above.

---

## 0. Target state — ClickHouse-only team attribution

> **Governing target contract.** This §0 is the source of truth for the intended model and the
> debugging navigation aid; **new code must follow it.** It is implemented across CS1–CS7 — the ClickHouse enum widening lands in **CS1** (see *Schema prerequisite* below), the
> precedence tests are inverted in **CS2**, and the legacy Postgres bridge path is removed in
> **CS5/CS6**. CS1–CS6 have landed: the ladder in §0.1 is the live cascade, and §1 is kept for the cascade flow it draws.

> **CS6 reality.** ClickHouse is the system of record for **both** the team
> catalog **and** identity→team membership. As of CS6 the Postgres `team_mappings` / `identity_mappings`
> tables and models are **deleted** (Alembic `0020`), along with the `TeamMappingService` /
> `IdentityMappingService` / `TeamDriftSyncService` classes, the `sync-team-drift` /
> `reconcile-team-members` tasks, and the Postgres-backed drift engine. (The four admin drift-review
> endpoints currently stand as HTTP 501 stubs and are being **rebuilt natively on ClickHouse — not deleted**; see §0.5.) (CS5 had already deleted the
> Postgres→ClickHouse team bridge `providers/team_bridge.py` and `providers/team_reconcile.py`.) Admin
> team/identity CRUD goes through `ClickHouseTeamAdminService` + `ClickHouseIdentityStore`, writing the
> ClickHouse `teams` and `identities` tables directly. Identity membership uses **surgical replacement**
> semantics: updating an identity removes its facets from teams it left and replaces changed facets in
> teams it stayed in, editing `teams.manual_members` add/remove-by-facet
> (never a full recompute) so Auto Import / catalog members are preserved. See *CS6 status*
> at the end of §4.

**ClickHouse is the only source used for analytics attribution. Postgres does not store or resolve
team attribution mappings.** Manual mappings are ClickHouse fallback records only — never overrides,
never outranking WTI-native facts. PR/MR attribution comes from an **actual linked issue donor**; an
external issue-key *prefix* alone is not linked-issue inheritance.

Every final attribution carries provenance: `org_id, work_item_id, provider, team_id, team_name,
source, confidence, evidence, is_primary, computed_at`.
`source ∈ {native_team, issue_project, project_ownership, repo_ownership, assignee_membership,
linked_issue, author_membership, manual_fallback, unassigned}`; `confidence ∈ {high, medium, low, manual, none}`.

> **Schema prerequisite (CS1).** The `issue_project` / `manual_fallback` sources and the `manual` /
> `none` confidence values require the ClickHouse `Enum8` widening on `work_item_team_attributions`
> (migration 053) to land **before** any resolver emits them — emitting an unknown enum value fails
> the insert. This is ordering rule §4.1: migrate enums (CS1) → then emit (CS2/CS3).
> `author_membership` followed the same rule (migration 078).
> Migration `053_manual_attribution_fallbacks.sql`
> widens `work_item_team_attributions.source` to an 8-value enum
> (`native_team=1, linked_issue=2, project_ownership=3, repo_ownership=4, assignee_membership=5,
> unassigned=6, issue_project=7, manual_fallback=8`) and `confidence` to 5 values, on top of the base
> table created by migration 051. On 2026-08-24 a 9th code was appended, migration
> `078_author_membership_source.sql`: `author_membership=9`. All three migrations are still applied
> and the enum still matches this section exactly.
>
> **These `Enum8` codes are storage identifiers, not precedence — do not read them as the ladder.**
> `Enum8` can only be *appended* to (a code, once assigned, is never renumbered), so the codes are
> insertion order across three migrations, nothing more. Proof by contradiction: `issue_project` is
> stored as `7` above, but it ranks **1** in the actual precedence (`_SOURCE_ORDER` below) — second
> only to `native_team`; `author_membership` is stored as `9` (the highest code) but ranks **6**, well
> above `manual_fallback` and `unassigned`. The one and only precedence order is `_SOURCE_ORDER` in
> `metrics/compute_work_items.py`, cited in §0.1 below; the storage codes exist so ClickHouse has a
> compact column type, and that is all they exist for.

### 0.1 Resolution decision tree

Resolution is **staged by precedence**. The resolver evaluates the applicable sources and persists
**all** matching ones as candidates; the *winner* (`is_primary`) is the highest-precedence source
present. "Wins" means *primary selection* — it does not mean lower-precedence sources go
unevaluated or unrecorded. **To debug:** read `team_attribution_source` (the winner) from
provenance, jump to that node, and verify no higher-precedence stage matched. An item of a
project with several owning teams has one primary row (`is_primary = 1`) and a co-owner row
(`is_primary = 2`) for each other active team of the project at the winner's rank (section 0.4d).

```mermaid
flowchart TD
    Start(["Work item"]) --> COLLECT["Evaluate EVERY applicable source → persist a candidate row per match (provenance).<br/>The linked_issue candidate requires a real work_item_dependencies donor row resolving to a team;<br/>a bare issue-key prefix produces NO linked_issue candidate (it may match a manual_fallback instead)."]
    COLLECT --> SEL{{"Select winner: is_primary = the highest-precedence candidate present"}}
    SEL --> NT{"0 · native_team candidate?"}
    NT -->|"yes"| Win["is_primary = matched source"]
    NT -->|"no"| IP{"1 · issue_project candidate?<br/>(a pull or merge request: an admin team's key<br/>ranks after linked_issue, a fallback only)"}
    IP -->|"yes"| Win
    IP -->|"no"| PO{"2 · project_ownership candidate?"}
    PO -->|"yes"| Win
    PO -->|"no"| RO{"3 · repo_ownership candidate?<br/>(a pull or merge request: its own repo;<br/>an issue: the owners of the repos of its linked pull requests,<br/>work_graph_issue_pr, the issue's best tier only)"}
    RO -->|"yes"| Win
    RO -->|"no"| AM["4 · assignee_membership: PROVENANCE ONLY<br/>recorded as is_primary = 0, never the primary team"]
    AM --> LK{"5 · linked_issue candidate?<br/>(real donor row resolving to a team)"}
    LK -->|"yes, the item is a pull or merge request"| Win
    LK -->|"yes, the item is an issue: PROVENANCE ONLY,<br/>recorded as is_primary = 0"| AU
    LK -->|"no"| AU["6 · author_membership: PROVENANCE ONLY<br/>recorded as is_primary = 0, never the primary team"]
    AU --> MF{"7 · manual_fallback candidate?<br/>repo / project / member / issue_key_prefix"}
    MF -->|"yes, a repo / project / issue_key_prefix rule"| Win
    MF -->|"yes, a member rule only: PROVENANCE ONLY,<br/>recorded as is_primary = 0"| UN
    MF -->|"no"| UN["is_primary = unassigned (8)"]
    Win --> P["Persist work_item_team_attributions:<br/>candidate rows that passed every gate; is_primary on the winner"]
    UN --> P
    P --> API["Expose source / confidence / evidence via GraphQL"]
    API --> UI["Frontend renders only — no recompute"]
```

> **Team = ownership of repositories and projects only: membership is provenance only.** `assignee_membership` (4) and `author_membership` (6) keep their ranks,
> Enum8 codes and gates, and every candidate that passes a gate is still persisted — but always
> with `is_primary = 0`. Neither tier ever produces the primary team. A work item whose only
> signal is a member's team stays `unassigned` (`is_primary = 1`, null-carrying), with the
> membership row recorded beside it as provenance. Readers of `is_primary = 1` therefore never
> return a team that came from a person. The Go cascade
> (`internal/teamattribution/cascade.go`, the `order` loop in `Resolve`) skips these two sources when
> it picks the primary; `TestMembershipTiersAreProvenanceOnly` and the frozen oracle snapshots
> pin it. The Python mirror is retired for this table and is not changed.

> **Team = ownership, for the two computed sources too.** A team is reached through ownership only
> (data-and-storage, entity tree rule 2), so two more candidates are provenance only, recorded
> with `is_primary = 0` and never the primary team:
>
> - a `linked_issue` (5) candidate of an **issue**. Another issue's team is not ownership. A
>   pull or merge request (`type` `pr` on GitHub, `merge_request` on GitLab) keeps its linked issue's
>   team: the tree edge pull request → issue → project reaches the owner of the issue's project.
>   The donor of a `linked_issue` row must itself be an **issue**, for every provider, in the cascade, in
>   the donor-change backstop and in the `team_repo_ownership` derivation donor walk: a donor whose `type` is `pr` (GitHub) or `merge_request` (GitLab), whose `type`
>   is empty (a writer gap is never read as an issue), or that has no `work_items` row is refused. A pull
>   request linked only to another pull request is not an edge of the tree and falls through to the next
>   source. Each refusal is counted by reason (`pr_kind`, `empty_type`, `unknown`) in the
>   `work_item_attribution.linked_issue_donor_refused` Info log (the derivation:
>   `team_repo_ownership_derivation.donor_refused`), so a writer that leaves `type` empty shows up.
> - a `manual_fallback` (7) candidate of a **`member`** rule (`manual_fallback:member=<id>`). The
>   rule names a person (the item's assignee). A `repo`, `project` or `issue_key_prefix` rule still
>   wins when no higher source matched.
>
> An item whose only signal is one of these stays `unassigned` (`is_primary = 1`, evidence unchanged),
> with the candidate row beside it. The daily work-item tables copy the primary row, so they follow.
> The same `order` loop in `Resolve` skips them; `TestALinkedIssueOverAnIssueEdgeIsProvenanceOnly`,
> `TestAPullRequestKeepsItsLinkedIssueDonor`, `TestAMemberFallbackRuleIsProvenanceOnly` and
> `TestAWorkItemTeamIsReachedThroughOwnershipOnlyInEveryDailyTable` (every daily table) pin it.

> **One copy per item in a run.** The compute keys an item by `work_item_id`. A GitHub issue on a Projects v2
> board can be stored twice: by the repository sync under its repository, and by a run with a board target under
> the zero repository. A run that loads both copies (the backstop's subject and donor loads) keeps one by a fixed
> rule, never by the order ClickHouse returns the rows: the copy under a repository, then the lower repository id
> (`keepWorkItemSubjectCopy`). The daily partition of a repository loads only that repository's copy.

> **An issue takes no `repo_ownership` from its own `repo_id`.** An issue's repositories are the
> repositories of its linked pull requests (`work_graph_issue_pr`), never its own `work_items.repo_id`
> (data-and-storage, entity tree). Only a pull or merge request (`type` `pr` on GitHub,
> `merge_request` on GitLab) takes the `repo_ownership` (3) candidate from its own `repo_id`
> (`repoByID` and the GitLab name-keyed `repoByNames`), and only a pull or merge request matches a
> `repo` manual rule through its own repository.
>
> **An issue takes `repo_ownership` from the repositories of its linked pull requests.** The links are the
> issue's rows in `work_graph_issue_pr` of its **best tier only** (native > explicit_text > heuristic,
> `linktier.Rank`): a lower tier never counts when a higher one is present, even when the higher tier names no
> owner, and a link of an unknown tier never counts. Each link counts once for the team the `repo_ownership`
> tier gives a pull request of its repository (the first ranked active fact that is not a co-owner fact, on the
> item's day). The team with the most links is the main owner (`is_primary = 1`); a tie goes to the candidate
> ranking (`RankDerivationCandidates`), then the lowest team id. Every other team of those repositories' facts
> is a co-owner (`is_primary = 2`, section 0.4d). A repository with no owner gives nothing, and an issue whose
> best-tier repositories have no owner gets no row from them. The rank is 3: `native_team`, `issue_project` and
> `project_ownership` still win (the repository owner is then a provenance row, `is_primary = 0`), and the
> repository owner wins over `manual_fallback` and `unassigned`. Every tier may assign the team (a lower tier is a
> link too, section 1.1, and the writers keep it only where no native link exists, section 2); the confidence
> names the tier on the existing scale: a `native` link keeps the owner fact's confidence, `explicit_text` is one
> step lower (high to medium, medium to low), `heuristic` is `low`. The source token stays `repo_ownership`; the
> evidence names the link and its real tier: `repo_ownership=<repo id>;work_graph_issue_pr=<pr number>;tier=<tier>`. Both
> writers (the daily `work_item_attribution` family and the backstop) read the links
> (`LoadIssueLinkedPullRequests`), and a backstop run of a repository whose ownership changed re-derives the
> issues linked to it. **A link change re-derives the issue:** each backstop run reads the stored rows (no
> watermark, like a changed donor row) and re-derives an issue (not a pull / merge request) when a link its
> newest rows (those of the issue's own copy: the rows under the repository of the `work_items` row the run reads) name (`repo_ownership` evidence, any `is_primary`) is gone, has another tier or is below its best
> tier now; when a best-tier link was written after its newest rows; or when its primary is `unassigned` or
> `manual_fallback`, it has a best-tier link, and the cascade on the facts of its day (the re-derive's own) gives
> another primary. The re-derive writes the cascade's full new row set (another owner, a project or fallback
> source, or `unassigned`); nothing is deleted or zero-filled, and the newer set hides the old one from every
> reader. With no ownership scope it is an item-only run; an item another writer already wrote today waits for
> a later run (`alreadyCoveredToday`). After the re-derive the next run finds nothing (Info
> `work_item_attribution.link_changed_issues`, `WorkItemAttributionOutcome.LinkChangedIssues`). Limits: a link the
> evidence does not name can change the main owner only when two or more owner teams share the best tier, and
> its removal alone is not seen; a native link carries its dependency row's time, so one written just before a
> row is seen by the owner check, not by time; an issue whose link repository has an owner today but none on
> its own day is re-checked each run and never written (Info `work_item_attribution.link_change_past_day_rechecks`);
> a link removed at the provider stays in `work_graph_issue_pr` (`work_item_dependencies` keeps its rows), and a
> dependency edge change is not a trigger. Pinned by `TestALinkChangeRederivesTheLinkedIssue` (github, gitlab,
> jira and linear issues), `TestALinkChangeRunWithNoChangeWritesNothing`,
> `TestALinkChangeOfAnIssueWithARowOfTodayWaitsForTheNextDay`, `TestARemovedCoOwnerLinkDropsTheCoOwnerRow`,
> `TestALinkChangedIssueJoinsAScopedRun`, `TestAHigherTierLinkMovesTheIssue` and
> `TestAnUnassignedIssueWithAnOwnedLinkTakesTheOwnerOnce`.
> An issue of any provider, a Jira or Linear item included, with no other source above and no owned
> best-tier repository ends `unassigned`. `TestAnIssueTakesTheOwnerOfItsLinkedPullRequestsRepository`,
> `TestAPullRequestIgnoresLinkedPullRequestRepositories`, `TestBestTierLinkedPullRequests`,
> `TestAnIssuesRepositoryOwnerConfidenceFollowsTheLinkTier`,
> `TestAnIssueWithNoTeamTakesItsLinkedPullRequestRepoOwner` (every daily table) and
> `TestABackstopRunOfAChangedRepoRederivesTheIssuesLinkedToIt` pin it.
>
> **A name-keyed grant reaches an issue too.** The GitHub team catalog writes every repository grant by name
> (`repo_full_name`, `repo_id` NULL), and a linked pull request names its repository by id. `LoadRepos` resolves
> such a GitHub grant to the id of the ONE `repos` row of the same organization whose name equals the grant's name
> (case aside, the whole name; `ResolveGitHubRepoNameFacts`). A name that no `repos` row of the organization holds,
> or that two rows hold, reaches no issue; a repository of another organization never counts. The pull request's
> own `repo_ownership` is unchanged (it still matches the grant by name). `TestAnIssueTakesANameKeyedGrantOfItsLinkedPullRequestsRepository`
> and `TestGitHubIssueTakesItsLinkedPullRequestsRepoOwnerInTheRealWorld` (the GitHub provider world, nothing seeded) pin it.
>
> **GitHub has no project-owner producer.** No GitHub producer writes `team_project_ownership` (section 0.4b).
> A GitHub issue's project owner comes only from an admin team whose `project_keys` holds the issue's project id
> (its repository's full name, or a Projects v2 board id `ghprojv2:{login}#{n}`): that is an `issue_project`
> candidate, and a donor of a linked pull request's `linked_issue` row. Without such a key, a GitHub issue takes the
> repository owner of its linked pull requests (above) or ends `unassigned`, and that repository owner is not a donor.
>
> **On a pull or merge request an admin key is a fallback.** A key equal to a repository's name also
> matches that repository's pull requests (a GitHub pull request's project id is its repository's name too). On a pull
> or merge request (`type` `pr` on GitHub, `merge_request` on GitLab) the `issue_project` candidate of an admin team (a
> team with no provider, section 0.4e) is a manual mapping, so it ranks with the manual mappings: after `linked_issue`,
> before `author_membership` and `manual_fallback`. A native owner (`project_ownership`, `repo_ownership`) and a linked
> issue's donor team win over it, and its row stays `is_primary = 0`; with neither, the admin team is still the primary
> by `issue_project`. The source token is unchanged. An `issue_project` candidate of a team of the item's provider, and
> every issue, keep rank 1. `TestAnAdminKeyIsAFallbackOnAPullRequest` (github and gitlab) and the matrix cell
> `pull_request_admin_key_never_outranks_its_repository_owner` (github, pass) pin it.
>
> **The membership ownership gate applies to a pull or merge request and to other repo-bearing items, and
> does not apply to an issue**: an issue has no repository field of its own and the gate reads
> no linked-pull-request repository. The assignee's membership row of an issue is kept as provenance
> (`is_primary = 0`, never the primary) and its evidence names `ownership=ownership_gate_not_applied_issue`.
> A pull or merge request keeps every row and evidence it had. An issue's repo ownership is no longer
> a donor row either: a pull or merge request linked to an issue copies only the issue's other donor
> rows (`native_team`, `issue_project`, `project_ownership`). `TestIssueTakesNoTeamFromItsOwnRepoField`,
> `TestRepoScopedManualRuleNeverMatchesAnIssueThroughItsOwnRepo`,
> `TestIssueMembershipRowNamesTheGateNotApplied`, `TestPRMembershipPassThroughWithoutOwnershipFactIsUnchanged`,
> `TestPRMembershipWithOwnershipFactEvidenceUnchanged`, `TestPRLinkedToAnIssueWhoseOnlyDonorRowWasRepoOwnership` and
> `TestAnIssuesLinkedPullRequestRepoOwnerIsNotADonor` (the repository owner an issue takes from its linked pull requests) pin it.

**Invariants:** the **winner is the highest-precedence matching source** (every matching source that
passes its own gate is still persisted as a candidate — precedence decides `is_primary`, not which
sources are computed); `assignee_membership` (4) and `author_membership` (6) additionally require
the resolved team to **own the item's repo per `team_repo_ownership`** — a repo with an
explicit owner other than the resolved team drops the candidate entirely (falls through the cascade
exactly like a non-member would, not merely loses precedence); a repo with **no** ownership row at
all is `ownership_unknown` and the gate does not apply (2026-09-09: an absent ownership row is
treated as missing data, not as "not owned" — two orgs with old fixture data and no ownership rows
at all pass membership through unchanged); an inactive owner is no owner (an inactive team owns nothing,
§0.4g rule 1), so a repo owned only by inactive teams is `ownership_unknown` too
(`TestMembershipGateInactiveOnlyOwnerIsNoOwnershipFact`); `linked_issue` (5) requires a real `work_item_dependencies`
donor row resolving to a `work_items`
row whose **own team came from a first-class fact (sources 0–3; membership never wins)** — a donor resolved only by
`author_membership` or `manual_fallback` is NOT a valid donor, so neither a person-shaped author
signal nor a bare prefix can ever be laundered into rank-5 inheritance (both fall through to 6/7).
**Which donor a pull or merge request copies (the link tier).** The link of record of a pull or merge request and an
issue is the `work_graph_issue_pr` row of the pair, with its provenance tier: native over explicit_text over
heuristic. For a pull or merge request the cascade (`SelectLinkedIssueEdges`, read by `BuildLinkedIssueIndexFromRows`
and by `donorChangedDependents`) takes its donor in this order: (1) an edge whose (pull request, issue) pair has no
`work_graph_issue_pr` row is no donor, even when it is the only edge; an `extkey:` edge is resolved to its issue first
and takes the tier of that pair. (2) Only the edges of the best tier present stay: a pull request with a native link
takes no donor of a lower tier, and a native donor that gives no usable team (no own row, an inactive team) leaves the
pull request without a `linked_issue` row, so it goes on to `manual_fallback` (6) and then `unassigned` (7), never to
a text donor. (3) Among the edges that stay, the lowest donor id, then the relationship, wins. The row's evidence ends
with `;link_tier=<tier>`. A source that is not a pull or merge request (`ghpr:<repo>#<n>`, `gitlab:<path>!<n>`; a GitLab issue is `gitlab:<path>#<n>`) has no link of record: its edges keep the
donor id order and the evidence names no tier. Pinned by `TestLinkedIssueDonorNativeBeforeExplicitText`,
`TestUnusableNativeDonorGivesNoTextDonorRow`, `TestRecordedTextEdgeBeatsUnrecordedEdge`,
`TestUnrecordedEdgeIsNeverADonor`, `TestExtkeyEdgeTakesThePairTier`, `TestLinkedIssueEvidenceNamesTheTier` and
`TestDonorChangedDependentsFollowTheLinkTier`.

**The donor's team is its own attribution ROW as of the linked item's day, copied, never resolved again
(daily partition semantics):** a donor that the same run writes gives the row
that run computes for it with the facts of the linked item's day (a daily partition's day; the backstop's
day of each linked item; a provider sync for the items it syncs); any other donor gives its stored newest
primary row in `work_item_team_attributions` (`ClickHouseFactSource.LoadDonorRows`), with that row's team
and source, never a resolution of it. A donor id stored under more than one repository (a GitHub issue on a
Projects v2 board is also written under the zero repository) whose copies' newest primary rows name more than one
team gives no row, whichever copy is newer; the donor-change trigger reads it the same way. A donor with no row of its own gives nothing (the item falls
through) until it is attributed; a later run then copies its row. **A later change of the donor's row
re-derives the items that copy it:** each backstop run reads the stored rows and re-derives an
item that inherits through an inheritable edge when one of its donors has a primary row newer than the
item's, and the donor the item would copy now (the cascade's winner over the stored rows: the donors of the best link tier, then the lowest target id
whose newest primary row is own-sourced and names an active team, with that row's team) differs from the one
its newest snapshot records: its primary `linked_issue` row, or for an issue the `linked_issue` provenance row (`is_primary = 0`) of the same snapshot (`donorChangedDependents`). An item whose own primary row has a team of its own
(sources 0–3) outranks `linked_issue`, so its donors' changes trigger nothing. The
re-derive is the backstop's own (the facts of the item's day, `computed_at` = the run); with no ownership scope
it is an item-only run that publishes no scope marker, and an item another writer already wrote today waits
for a later run (the backstop's `alreadyCoveredToday` rule). It needs no watermark: after the re-derive the
item is newer than every donor row, so the next run finds nothing, and a donor recomputed with the same team
triggers nothing (Info `work_item_attribution.donor_changed_dependents`, `WorkItemAttributionOutcome.DonorChangedDependents`;
pinned by `TestADonorRowChangeRederivesOnlyTheItemsItChanges`, `TestADonorChangeReadsTheLinkedIssueRowOfTheItemsNewestSnapshot`, `TestAnIssuesLinkedRowFollowsItsDonorsChangedRow` and `TestADonorsChangedRowRederivesTheItemsThatCopyIt`,
a donor of each of github, gitlab, jira and linear). The row's source must be one of sources 0–3 above. The row's evidence names the donor:
`linked_issue=<donor_work_item_id>;dependency_type=<rel>;donor_provider=<p>;donor_source=<donor row source>[;link_tier=<tier>]` (the frozen
Python oracles wrote `linked_issue=<item id>`, the item's own id; the oracle comparison declares that divergence,
`pythonLinkedIssueEvidence`). Pinned by `TestALinkedItemCopiesItsDonorsRowOnly`, `TestALinkedItemIsRevisitedOnceItsDonorHasARow`,
`TestAPullRequestCopiesItsDonorsStoredRow`, `TestALinkedItemCopiesTheTeamOfItsDonorsOwnRow` (real
ClickHouse, a donor of each of github, gitlab, jira and linear) and
`TestTheBackstopGivesALinkedItemItsDonorsRowOfTheLinkedItemsDay`;
`author_membership` (6) is a PERSON signal, "at best a low-precedence fallback" and never wins at all — it is provenance only; `manual_fallback` (7) can only beat `unassigned`, and a `member` rule never wins at all (provenance only); a whole org at `unassigned` usually
means the ClickHouse `teams` dimension is empty.

> **Two more `author_membership`/membership rules (2026-09-12), on top of the repo-level ownership gate above.** Prod measurement 2026-09-12 (gh:ops-team, one member): 232 primary `author_membership` rows and 834 non-primary ones, all belonging to a team never attached to any repo or project.
>
> 1. **`author_membership` never stacks a SECOND (different) team onto an item that already has a
>    higher-ranked primary attribution.** Before this rule, the `order` loop in `Resolve()`
>    (`internal/teamattribution/cascade.go`) recorded every source's non-primary candidates
>    unconditionally, `author_membership` included — so a PR whose `linked_issue` donor (or any
>    higher rank) already won primary for team A still got a **second, non-primary row for team B**
>    whenever the reporter resolved to team B. That is a straight double count of team B's row
>    count in `work_item_team_attributions`, not a precedence bug (team A still won `is_primary`
>    correctly) — the row simply should never have existed. A candidate naming the **same** team as
>    the existing primary is unaffected (kept, for provenance — see
>    `TestGitHubWorkItemDerivationReporterAndAssigneeSamePersonSameTeamStayDistinctProvenance`): only a genuinely *second* team is suppressed. No other source in the `order` list
>    gets this treatment — every other source keeps recording its non-primary candidates exactly as
>    before (the "no team_id collapse here, deliberately" contract, same function).
> 2. **A provider-synced team with NO ownership signal anywhere — no `team_repo_ownership`, no
>    `team_project_ownership`/`project_keys`, and (transitively, since GitHub has no native Project
>    entity) no issue ownership — is NULL-CARRYING and excluded from the cascade entirely.** This is
>    a **team-level** gate, distinct from the **repo-level** gate above: that gate says "this
>    ONE repo has no ownership row, treat that as unknown, pass membership through"; rule 2 says
>    "this TEAM has zero ownership signal anywhere in the org (and a `teams` catalog row proves it —
>    the team is not merely absent from data we happened to load), never let it resolve via
>    `assignee_membership`/`author_membership` regardless of what any one repo's ownership looks
>    like." The two do not conflict: a team this run's context has **no `teams` catalog row for at
>    all** stays on the unknown-pass-through (unproven, not gated); only a team with a **real**
>    catalog row and **zero** ownership facts is gated. Implemented as `teamOwnsSubjectRepo`'s first
>    check (`teamIsNullCarrying`, same file) — a null-carrying team fails the SAME ownership gate assignee/author membership already goes through, so its member's unclaimed PRs
>    fall to `unassigned` exactly like a non-member would, with evidence
>    `no_candidate:team_null_carrying`.
>
> Neither rule changes the 9-value `_SOURCE_ORDER`
> ladder or any rank — they change what gets *recorded* (rule 1) and what gets *resolved at all*
> (rule 2), not precedence. Confirmed serving-path scope while implementing: both the flow-matrix
> Team node (then a primary source in `internal/queryapi/analytics/flowmatrix.go`; it now reads the team-scoped source, §0.4d)
> and the work-unit team list's per-unit team vote (`resolveWorkUnitTeamAttributions`,
> `internal/queryapi/workgraph/teamattribution.go`) read
> the SAME `is_primary = 1`, latest-`computed_at` source — there is no separate path joining
> membership or non-primary rows on either page, so an `Ops Team` node/drilldown entry with units on
> it was rule 2's 232 PRIMARY rows, never rule 1's 834 non-primary ones (which were already inert
> for both serving paths).

> **This ladder is implemented, not just intended.** Reading the `Enum8` storage codes as the precedence order gives a *different* six-member ladder missing `issue_project` and `manual_fallback`. That reading is wrong (see the Enum8 warning in §0 above) —
> the ladder above is exactly what runs. Verbatim, `metrics/compute_work_items.py:143-153`:
> ```python
> _SOURCE_ORDER: dict[TeamAttributionSource, int] = {
>     "native_team": 0, "issue_project": 1, "project_ownership": 2,
>     "repo_ownership": 3, "assignee_membership": 4, "linked_issue": 5,
>     "author_membership": 6, "manual_fallback": 7, "unassigned": 8,
> }
> ```
> Applied at `compute_work_items.py:587` — `for source in sorted(candidates_by_source, key=lambda s: _SOURCE_ORDER[s]):`,
> first non-empty group in that order is primary. An independent second implementation of the same
> 9-value, same-order ladder exists SQL-side as `_SOURCE_RANK_SQL` in
> `api/graphql/resolvers/team_attribution.py:142-154` (a `multiIf` chain), with a comment there
> instructing it be kept in lockstep with this dict.
>
> The `manual_fallback` donor guard the doc describes below is also real, not aspirational —
> `_DONOR_SOURCES` at `compute_work_items.py:164-172`, used at `:727` to gate which sources a
> `linked_issue` donor may pass on: `{native_team, issue_project, project_ownership, repo_ownership,
> assignee_membership}` — ranks 0–4 only. `author_membership`,
> `manual_fallback` and `unassigned` are excluded by construction, so neither a person-shaped author
> signal nor a fallback rule (especially the provider-neutral `issue_key_prefix` scope) can ever be
> laundered into rank-5 `linked_issue` provenance on a dependent item, exactly as this page already
> said — and a required test (`test_author_never_outranks_a_linked_issue_donor` /
> `TestGitHubWorkItemDerivationAuthorNeverOutranksALinkedIssueDonor`) pins a PR with a team-mapped
> author AND a linked_issue donor for a DIFFERENT team resolving to the **linked issue's** team.

### 0.2 Source reference matrix

| # | `source` | Resolves from (ClickHouse) | Confidence | Beats | Never overrides | Evidence keys |
|--:|---|---|---|---|---|---|
| 0 | `native_team` | `WorkItem.native_team_key` → `teams` of the item's provider, else admin teams (section 0.4e) | high | all below | — (top) | `native_team_key` |
| 1 | `issue_project` | native issue project key → `teams` of the item's provider that hold it, else admin teams (section 0.4e) | high | 2–8; on a pull or merge request an admin team's key beats only 6–8 (it ranks after `linked_issue`) | 0; on a pull or merge request an admin team's key also 2, 3, 5 | `project_id, owner_team` |
| 2 | `project_ownership` | `team_project_ownership` | high | 3–8 | 0–1 | `project_id, provider` |
| 3 | `repo_ownership` (a pull / merge request: its own `repo_id`; an issue: the repositories of its linked pull requests in `work_graph_issue_pr`, its best tier only, never its own `repo_id`) | `team_repo_ownership` (an issue: through `work_graph_issue_pr`) | medium; high from a main-owner row (`is_primary = 1`, e.g. the inferred main owner); an issue: one step lower for an `explicit_text` link, `low` for a `heuristic` link | 4–8 | 0–2 | `repo_full_name`; an issue: `repo_ownership=<repo id>;work_graph_issue_pr=<pr number>;tier=<tier>` |
| 4 | `assignee_membership` | two-layer: `identities`/`teams` (admin override, single-team) else `team_memberships` (provider fallback, single-team) | high (admin) / medium (provider) | none: provenance only, never `is_primary` | 0–3 | `canonical_id, identity` (evidence text: `assignee_membership=<id>`) |
| 5 | `linked_issue` | `work_item_dependencies` donor → the team of the donor's own attribution row; the primary team of a pull or merge request only, provenance only (`is_primary = 0`) for an issue | medium | 6–8 (a pull or merge request) | 0–3 | `linked_issue=<donor_work_item_id>;dependency_type=<rel>;donor_provider=<p>;donor_source=<donor row source>` |
| 6 | `author_membership` | PR/MR-only + two-layer (same as row 4), non-bot | high (admin) / medium (provider) | none: provenance only, never `is_primary` | 0–5 | `canonical_id, identity` (evidence text: `reporter=<id>`) |
| 7 | `manual_fallback` | `manual_attribution_fallbacks` (repo/project/member/issue_key_prefix); a `member` rule is provenance only (`is_primary = 0`) | manual\|low | 8 only (not a `member` rule) | 0–6 | `scope_type, scope_id, reason` |
| 8 | `unassigned` | — (nothing matched) | none | — (floor) | — | `reason` |

> **Ranks 2 and 3 are provider-disjoint, not overlapping tiers.**
> This is not in the original recovered text and is easy to misread as damage. GitHub writes
> `team_repo_ownership` (rank 3, `repo_ownership`) and never `team_project_ownership` — GitHub has no
> native Project entity. GitLab, Jira, and Linear write `team_project_ownership` (rank 2,
> `project_ownership`) and never `team_repo_ownership`. So `team_repo_ownership` being empty for a
> non-GitHub org, or `team_project_ownership` being empty for a GitHub-only org, is the **designed
> state**, not a coverage gap. Writers: `workers/team_autoimport_github.py:142` calls
> `sink.write_team_repo_ownership`; `workers/team_autoimport_gitlab.py:209` calls
> `sink.write_team_project_ownership` (Jira/Linear autoimporters write the same table).

> **`inferred`: an already-declared `team_repo_ownership.source` value gets its first
> writer -- not the 9-value ladder above, and not a schema change.** Rule: "the repo should still have a team as well as the PR through the linear
> connection," and provider-agnostic: "the graph associated VIA ANY TOOL THAT CAN
> MAP to github/gitlab objects. The SOURCE github/gitlab/bitbucket ARE irrelevant." Coordinated
> producer design: edge-walk `work_items` -- either the item's **own** `project_id`,
> or, when that has no ownership row, a **donor's** `project_id` reached by walking
> `work_item_dependencies` (§2, tracker-to-tracker, provider-agnostic) -- into `team_project_ownership`
> to resolve a team, then stamp that team onto the **original** pull request's / merge request's own `repo_id` (already a
> `work_items` column; no join to `repos` needed to get it; an issue's own `repo_id` is never read). The provider column is iterated
> generically -- no provider branches. Rows land with **`source = 'inferred'`, at lower
> `specificity` than a direct producer row**, so a GitHub-team-owned repo's own row (`source =
> 'provider_access'`, §0.4a) still wins the `is_primary` tie-break for that repo. `inferred` is
> already a live value in
> `team_repo_ownership.source`'s `Enum8('native'=1, 'jira_legacy'=2, 'provider_access'=3,
> 'manual'=4, 'inferred'=5)` (migration `051`) -- this producer is its **first writer**, not a new
> enum value, and needs **no migration**. It is **not** a new row 2.5 in `_SOURCE_ORDER` above:
> attribution rank 3 (`repo_ownership`) is unchanged, reading `team_repo_ownership` uniformly
> regardless of which sub-source produced the winning row. **Status: IMPLEMENTED**
> (`internal/providersync/team_repo_ownership_derivation.go`'s `deriveTeamRepoOwnership` -- the pure
> resolution logic -- plus `internal/providersync/team_repo_ownership_derivation_clickhouse.go`'s
> `TeamRepoOwnershipDerivationService.Derive`, the ClickHouse read/write glue). The donor walk reuses
> the EXISTING linked-issue resolver's gating verbatim (`compute_work_items.py`'s
> `_INHERITABLE_RELATIONSHIP_TYPES`/latest-edge-per-pair/extkey-ambiguity rules, see the "Inheritance
> is gated" bullets in §1.1) rather than a looser first-donor walk, and additionally resolves PRs
> through `work_graph_issue_pr` (§1.1's new PR-inheritance branch) that the original summary above
> did not cover. See the ownership-derivation diagram in §1.1 and the ER callouts in §3.
>
> **Start of an `inferred` row (`valid_from`) = its earliest evidence, not the derive run (F1).**
> The row a run writes for a (team, repository) claim starts at the earliest evidence time of the WINNING team's
> claim: the `created_at` of the earliest pull/merge request of the repository the team's work reaches (an own
> pull/merge request work item: `work_items.created_at`; a linked issue: the linked pull request's
> `git_pull_requests.created_at`). A claim with no timed evidence, or evidence after the run, starts at the run,
> and a later run keeps that row (logged `team_repo_ownership_derivation.evidence_start_set_aside`, `future`).
> A claim that was retracted before (another team won the repository; a row closed after its own start) and wins
> again starts at the run when its evidence is older than the end of its latest retraction: that retraction already
> judged that evidence, and a row at the evidence time would have the key of the retracted row and reopen it, so a
> read of the interval the other team owned would name this team again (logged with `before_retraction`). A row
> closed at its own start (superseded, below) is no retraction. A new main owner never takes over before the prior
> one ends (co-owners own the repository beside the main owners): a main owner's claim whose evidence is
> older than the end of ANOTHER ACTIVE team's main tenure on the repository (the latest close of that team's main row,
> or this run when this run retracts its open main row) starts at that end (logged with `after_other_owner`). The
> tenure of a team that is inactive now (its newest `teams` row) never moves a start: an inactive team owns nothing for
> any reader (§0.4g rule 1), so after a team id replacement the new id starts at its own evidence while the old id's
> rows close at the replacement and stay as history (logged with `inactive_tenure_ignored`); the end is
> stored as the other team's `valid_to`, so the next run reads the same start and writes nothing. A claim whose open
> main row started before that end was a main owner beside the other team (a full tie) and keeps
> its start. A co-owner's start is never moved by another team. A repository whose roles
> change while the guard holds one of its closes or retractions keeps all its rows that run (§1.1), so a held row
> never leaves two main rows.
> One open row per claim: an open row of the claim that does not start at its evidence time (written by an
> earlier run at its run time) is superseded -- closed at its own `valid_from`, an empty interval no read
> sees -- in the same run, after the row at the evidence time is written (logged
> `team_repo_ownership_derivation.superseded_by_evidence_start`, stats `Superseded`). The next derive run after
> deploy therefore rewrites the history of every inferred claim; a read of a past day (the landscape, team risk)
> sees the owner the evidence shows. The other ownership writers (GitHub team access, GitLab group projects,
> Jira/Linear team projects) have no grant time in their APIs: they start a link at its earliest
> evidence by the same supersede (section 0.4b, "A catalog link starts at its evidence"); see the
> first-known-ownership fallback (F2) for days before a repository's first recorded ownership.

> **Fixed: the derivation's Linear arm never resolved, because
> `team_project_ownership`'s Linear rows and `work_items.project_id` for a Linear item were two
> DISJOINT id spaces AT THE TIME OF DIAGNOSIS** (`"{org_id}:linear:{team_key}"` vs. the raw Linear
> Project UUID). The route now ALSO writes `team_project_ownership`
> rows keyed by the raw Linear Project UUID for every org this route has synced — the two id spaces
> now co-exist rather than staying permanently disjoint; see the "Two Linear id spaces, one resolver"
> callout in §1.1 for the full trace, the fix, and the update.
> Prod symptom: `team_repo_ownership` derivation `outcome=no_signal`, 0 rows, every org
> — the GitLab/Jira arms of this same join were unaffected (their ownership writers and work-item
> normalizers agree on what `project_id` means), so this was a Linear-specific gap, not a general
> failure of the producer.

> **A second `team_repo_ownership` consumer, and the operator path to populate it for a
> real org.** `metrics/job_daily.py::_write_compounding_risk_for_day` (and the standalone
> `metrics/job_compounding_risk.py` CLI job) resolves one team per repo for
> `compounding_risk_daily`'s `scope='team'` rows. Previously that resolution read ONLY
> `teams.repo_patterns` (glob strings, `providers/teams.py::build_repo_pattern_resolver`) — **fixtures** data seeds patterns for a repo's primary owner, but no native auto-importer (GitHub,
> GitLab, Jira, Linear) ever writes `repo_patterns`, so a real org's compounding-risk team rows were
> silently empty even when GitHub auto-import HAD populated `team_repo_ownership` correctly. The fix
> (`providers/teams.py::load_team_repo_ownership_map`) reads `team_repo_ownership` directly
> (repo_id-keyed, `is_primary`/`specificity`-ranked) and merges it OVER the pattern resolver, so a
> GitHub-owned repo resolves to its team even with `repo_patterns=[]`. **Operator path for a real
> org with zero `team_repo_ownership` rows:** trigger `run_team_autoimport` for that org with GitHub
> selected as a source (sync-config / the team auto-import job — see
> `docs/operate/run/workers-and-jobs.md`) — `team_autoimport_github.populate()` is the only writer.
> GitLab/Jira/Linear-only orgs have no `team_repo_ownership` writer by design (§0.2 above).
> **Go daily families (D7013b):** `team_wellbeing`, `ai_impact`, `team_cognitive_load`, `team_complexity`,
> `compounding_risk_team` and the four TestOps families take a repository's team from `team_repo_ownership` only. A
> repository with no owner row gets no team; none of them reads `teams.repo_patterns`. So a GitLab/Jira/Linear-only
> org (teams with patterns only, no owner rows) gets no team in these families.

> **TestOps daily rows use repository ownership, not patterns.** The native
> `testops_pipeline`, `testops_test`, `testops_coverage`, and `testops_risk` families retain a
> non-empty source-row `team_id` when one exists. Otherwise, they use the single authoritative
> `team_repo_ownership` owner for the repository at the **end of the target day**, ranked by
> `(is_primary = 1) DESC, specificity DESC, updated_at DESC, team_id ASC` (a co-owner row,
> `is_primary = 2`, ranks with the rows that are not primary). An unowned repository stays
> NULL: these families do not fall back to `teams.repo_patterns` or person membership. The shared
> ownership reader resolves direct and provider-access ownership rows by repository identity before
> it applies that ranking, so the TestOps consumer has no provider-specific branch. Real-ClickHouse
> integration tests seed an in-day multi-claim and require the primary owner on all six TestOps
> output tables.
> The stored team is written for these rows, but the analytics series, breakdown, sankey and team scope read
> `team_repo_ownership` at the request instead (see "A TestOps rate and the counts beside it" in the owner-shares
> section). The benchmarking job takes its team series the same way, from the owners at the run instant.
> Its team correlation pairs (flake rate with cycle time, line coverage with defect rate) put that TestOps series
> beside the work-item series of the stored work-item team, the primary team of the work-item rule above. This is a
> named limit: a correlation pair exists only where the TestOps owner team and the work-item team are the same team
> id; a co-owner team or a team that only has work items gets no pair row. Pinned by
> `TestCorrelationPairNeedsTheSameTeamOnBothSides`.

> **The AI analytics team scope uses repository ownership, not patterns.** The
> query-api AI analytics reads (`internal/queryapi/aianalytics`: aiReviewLoad, aiRiskBreakdown,
> aiAttributedPrs, aiAttributionOverview) resolve a team scope to the repositories the team owns,
> through the one ownership rule of `internal/queryapi/teamscope` (`HeldRepoIDs`, as of the
> request). The team of an attributed pull request or evidence row is its repository's owner from
> `teamscope.OwnerShares`: the scoped team when it is an owner, else the owner with the largest
> linked share, the lowest team id on a tie; an unowned repository has no team. `teams.repo_patterns`
> is not read. A team that owns no repository answers empty on these reads, and they say nothing more: the analytics
> answer, `testopsTestWindow`, `testopsJobFailures` and `testopsRisk` carry the reason `team_owns_no_repository` (see "A team that owns no
> repository" in the owner-shares section).
>
> Every team-scoped AI analytics read and its rule. Rule O: the repositories the team owns through
> `teamscope.HeldRepoIDs`, as of the request. Rule L: the stored per-owner-team row of a daily table, whose
> `team_id` is the team of the compute moment (the owner shares of "A team-scoped read has two parts").
>
> - `ReviewLoad` (aiReviewLoad): mixed. Its daily rows are rule L; its engagement and reviewer concentration are rule O.
> - `RiskBreakdown` (aiRiskBreakdown): rule O.
> - `AttributedPrs` (aiAttributedPrs): rule O.
> - `AttributionOverview` (aiAttributionOverview): rule O.
> - `ImpactSummary` (aiImpactSummary): rule L, from `ai_impact_metrics_daily`.
> - `Comparison` (aiComparison): rule L, from `ai_impact_metrics_daily`.
> - `GovernanceSummary` (aiGovernanceSummary): rule L, from `ai_governance_coverage_daily` and `ai_policy_events`.
> - `AiOpportunities` (aiOpportunities): rule L, from `ai_impact_metrics_daily`.
> - `FlowOpportunities` (improve opportunities): rule L, from `work_item_metrics_daily`; its team is the work-item team, not a repository set.
>
> One rule for all these reads is a named limit: after an ownership change, a rule L read keeps the owner of the compute
> moment and a rule O read uses the owner now. A single rule needs a reader table first.

> **`team_cognitive_load_daily` — an
> append-only, ownership-scoped table.** The `resolveCognitiveLoad` GraphQL resolver's single-team
> path (`teamId` set, `repoId` NOT set) reads this table directly instead of the org-wide
> user_metrics_daily`/`team_metrics_daily` merge — that merge filtered on
> those tables' own `team_id` column, which is exactly the membership-fallback-tainted column this
> table exists to avoid; a single-team query on a real org returned zero rows via that path even
> though the org-wide query worked. Team-keyed cognitive load
> (interruption load, context spread, review-request load, after-hours/weekend commit ratios) does
> not exist today — `user_metrics_daily` (migration `016`) carries these signals per person/repo
> only, and its own `team_id` column falls back to membership resolution, which is not allowed as a team key. `team_cognitive_load_daily` (migration
> `081_team_cognitive_load_daily.sql`) will be written by aggregating
> `user_metrics_daily`/`team_metrics_daily` rows **by `repo_id`**, then mapping `repo_id → team`
> through `team_repo_ownership` only (no `teams.repo_patterns` fallback, D7013b) — never through either
> source table's own `team_id` column.
>
> | Column | Type | Notes |
> |---|---|---|
> | `org_id`, `team_id` | `String` | |
> | `day` | `Date` | |
> | `pr_interruption_load`, `review_request_load` | `Float64` | Summed across every author on every repo the team owns |
> | `context_spread_count` | `Float64` | **Not** a sum: `user_metrics_daily`'s `context_spread_count` is already one author's total distinct-repo count for the day, copied identically onto every one of that author's per-repo rows. Summing it across a team's owned repos would multiply, not count. The producer instead counts distinct `(author_email, repo_id)` pairs across the team's owned repos |
> | `after_hours_commit_ratio`, `weekend_commit_ratio` | `Nullable(Float64)` | Recomputed from summed after-hours/weekend commit counts across owned repos — never averaged directly (a ratio is not additive); `NULL` when no source row exists for any owned repo that day, distinct from a measured `0.0` |
> | `contributing_repo_count`, `sample_author_count` | `UInt32` | Diagnosability: how many owned repos and distinct authors rolled up into the row |
> | `computed_at` | `DateTime64(6, 'UTC')` | |
>
> `ENGINE = ReplacingMergeTree(computed_at) PARTITION BY toYYYYMM(day) ORDER BY (org_id, team_id, day)`
> (created as plain `MergeTree` by migration 081, converted by 096, like every other daily rollup
> in this schema): a re-computation inserts a new row with a later `computed_at`, a background
> merge later keeps only the newest row per key, and readers still dedup per
> `(org_id, team_id, day)` via `argMax(tuple(...), computed_at)` because merges are eventual. The
> sorting key must stay the reader key: a narrower key would merge rows the readers keep apart.
>
> **Producer runs in the finalize step, once per org/day** — `run_daily_metrics_finalize`
> (`metrics/job_daily.py`), the same once-per-org/day stage that holds `compounding_risk_daily`'s team-scope aggregation. Unlike `compounding_risk_daily` (which reads that day's per-repo rows back from ClickHouse, `argMax`-deduped), the
> cognitive-load producer aggregates THIS RUN's already-computed in-memory
> `user_metrics_daily`/`team_metrics_daily` rows directly and deliberately never re-queries
> ClickHouse for them — either way, it writes exactly one row per `(org_id, team_id, day)`. A
> per-repo write inside the daily partition loop was a past bug class (a multi-repo team
> silently kept only the last-processed repo's numbers) and must never be reintroduced here.
>
> **Schema pin:** column types and the `ORDER BY`/engine clause are pinned byte-for-byte in
> `full-chaos/dev-health-go`'s `schema.go` (`ProductionColumns["team_cognitive_load_daily"]` /
> `EngineFull`, tagged `v0.2.0`, merged ahead of this ops PR per the agreed sequencing) with a test
> asserting they match an **embedded copy** of this migration's DDL exactly. That Go test has no
> access to this repository, so the copy is a manually-synchronized pin, not automatic cross-repo
> enforcement: a column added, renamed, or retyped here is only caught once someone updates the
> embedded copy in `dev-health-go` and reruns its test — editing only this migration does not, by
> itself, break `dev-health-go` CI.

> **Fixed: the team+repo COMBINED `resolveCognitiveLoad` path also stopped trusting the
> tainted `team_id` column.** `team_cognitive_load_daily` carries no `repo_id` dimension, so it
> cannot serve a query where BOTH `teamId` and `repoId` are set — that combined path used to fall
> through to the earlier two-query merge over `user_metrics_daily`/`team_metrics_daily`,
> filtered on those tables' own `team_id` column (the same taint). The fix,
> `_resolve_owned_repo_id` (`resolvers/cognitive_load.py`), reuses the SAME two-source,
> ownership-wins-over-pattern merge every other ownership-scoped reader in this codebase applies
> (`providers/teams.py::load_team_repo_ownership_map`; `job_daily.py`'s
> `_repo_to_team_map_for_compounding_risk`; `metrics/team_cognitive_load.py`'s own write-time
> resolution) — a narrower variant must not be used: it filters `team_repo_ownership` on a bare `argMax(repo_id, …) IS NOT NULL`, which silently
> rejected **every** native GitHub ownership row (§0.2's `repo_id is Nullable and often NULL`
> note): (1) native `team_repo_ownership` wins where it resolves the repo, via the SAME
> `coalesce(repo_id, name-joined id)` + `matched` sentinel join `load_team_repo_ownership_map`
> uses; (2) ranked by `((is_primary = 1) DESC, specificity DESC, updated_at DESC)` so a non-primary
> co-owner is never mistaken for the canonical owner; (3) no fallback: the Go resolver
> (`internal/queryapi/cognitiveload`) reads no `teams.repo_patterns`, so a repo that no
> `team_repo_ownership` row resolves is owned by no team (the owner-only rule the metric families
> and the AI analytics team scope use); (4) the rows are those of the one ownership statement of the team scopes
> (`teamscope.OwnershipFromWhere`): an inactive team owns nothing (§0.4g rule 1), a row with an empty
> `team_id` is skipped, and the rows are tested at one instant per request with the first recorded owners applied
> before the first record (§0.4j), not at the server's `now64(3)`. An unowned/nonexistent repo, or one owned by a different team, returns an
> explicit empty result, never the wrong team's data. Once ownership is confirmed, both data
> queries filter by the resolved `repo_id` ALONE: `user_metrics_daily` via its existing repo
> predicate, and a new `_fetch_repo_scoped_team_metrics` for `team_metrics_daily` that sums the
> additive counts across **every** `team_id` label attached to that repo's rows before
> recomputing the ratio (mirroring `_fetch_team_metrics`'s SUM-then-recompute discipline for a
> team's several repos, transposed: here several `team_id` labels collapse onto one repo, since
> one repo's commits can be split across per-commit membership-fallback team_id fragments). Known residual gap: if the org has the same repo slug under two providers and the
> requesting team owns both, only one is served (matches `_fetch_user_metrics`'s own pre-existing
> slug-resolution shape for the org-wide path) — tracked as a follow-up, not closed here.

### 0.3 Off-the-rails matrix (symptom → diagnosis → fix)

| Symptom | Likely stage | Diagnose | Fix |
|---|---|---|---|
| A whole org is `unassigned` | 7 (floor) | `get_all_teams()` empty? CH `teams` populated for `org_id`? | re-home teams population; verify daily-chain order |
| PR attributed to a surprising team via `linked_issue` | 5 | which `work_item_dependencies` edge? the donor's own newest primary row in `work_item_team_attributions` (the team the PR copies)? extkey ambiguous? | confirm donor row + `_canonical_target`; check `_INHERITABLE_RELATIONSHIP_TYPES` |
| A PR that WAS attributed via `linked_issue` silently becomes `unassigned` on a later run | 5 → 7 | is the donor edge older than the sync window? compare the edge's `last_synced` against the run window — donor and dependent stamped minutes apart rules staleness out | **fixed**: the donor preload unions the STORED inheritable edges for the items being recomputed with the fresh ones (`_merge_stored_inheritable_edges`), so an edge aging out of the window no longer un-attributes the PR. Watch `devhealth_work_item_team_attribution_downgrades_total` — a teamed→`unassigned` transition is always a bug |
| `manual_fallback` beats a real team | precedence | `_SOURCE_ORDER` has `manual_fallback=7`? loader merging manual at the wrong rank? | restore rank — manual is the lowest non-unassigned tier |
| An author beats a real `linked_issue` donor | precedence | `_SOURCE_ORDER` has `author_membership=6` (below `linked_issue=5`)? did a fix accidentally fold it back into `assignee_membership=4`? | restore rank — author is a PERSON signal, never above a real linked_issue donor |
| A bare prefix (e.g. `ENG`) attributes as `linked_issue` | 5 vs 7 | did a full key resolve to a real `work_items` row, or did a prefix shortcut leak in? | no prefix→team in `linked_issue`; route to manual `issue_key_prefix` |
| A PR inherits via `linked_issue` from a donor that only has an `author_membership` or `manual_fallback` rule | 5 (donor) | is the donor's *primary* source in 0–4? a rank-6/7 fallback must never be relabeled rank-5 | donors gated to `_DONOR_SOURCES` (0–4) in `build_linked_issue_team_resolver`; an author-only or manual-only donor is never a linked_issue donor (done CS3; author exclusion) |
| Same scope shows duplicate ownership candidates / bloats over time | RMT read | `valid_from` is in the `ORDER BY` of the ownership AND membership tables (`team_repo_ownership`, `team_project_ownership`, `team_memberships`; section 0.4b), so `FINAL` cannot collapse re-imports (each daily run is a new sort key) | reads dedup per *logical* scope via `argMax((updated_at, valid_from))`, NOT `FINAL` (done CS3, `load_team_attribution_context`); manual-fallback read keeps `FINAL` (its sort key has no `valid_from`) |
| A retracted ownership/membership (a new row, same sort key, `valid_to` set) still attributes until the RMT pair merges | RMT read | the retraction is a second physical row under the same sort key until a merge; a loader that filtered `valid_to` first dropped it and kept the older open row | the three Go loaders (`LoadProjects`, `LoadRepos`, `LoadProviderMembers`) resolve the newest row per full sort key first (`argMax` by `updated_at`), THEN apply `valid_from`/`valid_to`, then dedup per logical scope; asserted by `TestLoadersHonorARetractionBeforeTheRowPairMerges`. Readers that already use `FINAL` before the window (`teamownership`, `teamscope`) are correct for this class |
| Team flips / stale team lingers after a re-org | write side | ownership writers set `valid_from=now` but never `valid_to`, so a reassigned scope keeps the old-team row active; readers can't tell stale from co-ownership | needs writer-side `valid_to` expiry on re-derivation — known limitation (read-side `argMax` already makes the newest the primary by recency tiebreak) |
| `manual_fallback` resolves the wrong team | scope match | which `manual_attribution_fallbacks` row matched (repo/project/member/issue_key_prefix)? | check `_manual_fallback_candidates` scope match + rule `priority`; manual is rank 7 (done CS3; renumbered from 6 when `author_membership` was added) |
| Provenance absent in the API | GraphQL | resolver SELECTs the provenance columns? SDL has the fields? | expose `source/confidence/evidence` |
| Web shows a different team than the backend | client recompute | any client-side mapping derived from `evidence`? | render-only; delete client derivation |
| A team's row count in `work_item_team_attributions` looks inflated vs. its `is_primary=1` count | 6 (author_membership) | are the extra rows non-primary `author_membership`, on items that already had a higher-ranked primary? | **fixed**: `author_membership` no longer records a SECOND (different) team once a higher-ranked source already set primary for that item |
| A team with no `team_repo_ownership`/`team_project_ownership` row anywhere still gets `is_primary=1` attributions via a member's PRs | 4/6 (membership) | is the team's ONLY signal `assignee_membership`/`author_membership`, with zero rows in either ownership table for it? | **fixed**: a catalogued team with zero ownership signal anywhere is null-carrying and excluded from both membership sources; its members' unclaimed PRs fall to `unassigned` |

> Full data-flow and data-object-hierarchy diagrams: see `team-flow.md`.

> **Ownership rows are bitemporal but effectively immortal —
> a missed sync does not degrade attribution.** The "Team flips / stale team lingers" row above
> already flagged that writers never set `valid_to`; confirmed still true and worth stating plainly.
> The rank-2/rank-3 loader reads (`metrics/loaders/clickhouse.py:417-418` for `project_ownership`,
> `:459-460` for `repo_ownership`) filter only on
> `valid_from <= as_of AND (valid_to IS NULL OR valid_to > as_of)` — there is **no freshness
> cutoff**, so an ownership row from months ago is exactly as eligible as one from today. `valid_to`
> is never written by any writer of `team_project_ownership` / `team_repo_ownership` in `src/`
> (`workers/team_autoimport_{github,gitlab,jira,linear}.py`) — every autoimport run is a pure
> `INSERT`, never an `UPDATE`. Reads then dedup per logical scope via
> `argMax(..., (updated_at, valid_from))`, so the newest generation always wins on a tie. The
> practical consequence: **if a scheduled team-autoimport run is skipped or fails, ownership
> attribution does not go stale or empty — the previous generation's rows are still `valid_from`-
> eligible and still the `argMax` winner.** This is a resilience property, not a bug, but it also
> means a *removed* ownership mapping (a repo reassigned away from a team) has no clean way to
> retire the old row short of a writer-side `valid_to` expiry (a known limitation).

### 0.4 Provider coverage contract (attribution is provider-agnostic)

Attribution is **provider-agnostic** — the resolver and precedence (§0.1) never branch on provider.
That is a **testable contract**: every WTI provider × every normalized entity must be covered, not
just Linear. **Attribution changes MUST keep this matrix green; never add Linear-only coverage.**

| provider \ entity | teams | projects | members | issues |
|---|---|---|---|---|
| jira   | yes | yes | yes | yes |
| gitlab | yes | yes     | yes  | yes |
| github | yes     | n/a¹    | yes     | yes |
| linear | yes     | yes | yes     | yes |

`yes` = normalized in src AND asserted in tests · `partial` = only sink/integration assertion (no
unit test of the normalizer) · `no` = normalized but output never asserted · `n/a` = provider does
not natively produce this entity. ¹ GitHub has no native Project entity (the repo is the scope).

> **The matrix above tracks TEST coverage, not whether the data is pulled.** Functionally we ingest teams, projects, and members for *every* provider that supports them (auto-import, when the option is selected). Don't read a `partial`/`no` cell as "not consumed" — it means "not yet asserted."

**The executed matrix.** `TestCrossProviderAttributionMatrix` (`internal/fixturescli`, integration)
loads the provider worlds of `dho fixtures generate` (GitHub, GitLab, Jira, Linear; each written by the
production collectors, routes and link builders), runs the production attribution verbs in
production order (inferred repository-ownership derivation, the daily `work_item_attribution` family for every
day of the worlds, the backstop) and judges every cell of `contracts/attribution-matrix/v1/matrix.json`
(provider × entity × check). A cell no world exercises fails as `fixture_gap`; a `known_red` cell names its
ticket and fails when it turns green, until it is moved to `pass`; every provider × entity pair is a cell or a
`not_applicable` entry with its rule, and every check of an entity is a cell or an `omitted` entry with its
rule. The rule the cells apply is written once in the test (`ownersAt`): the rows valid on the item's day
(§0.4j), of active teams, with the first recorded owners applied backward before the first record; the shared ownership readers are judged against that rule at now and on every item day, and apply the
first owners backward. No cell is known red: `pull_request_admin_key_never_outranks_its_repository_owner` (github) is
pass (an admin key is a fallback on a pull request, section 0.1), and the acceptance gate plants the
admin key above a pull request's repository owner to keep it red on that defect. The catalog writers start a link at its evidence
(section 0.4b), and each provider world runs its team catalog again after its sync, the
next catalog run that moves each link to its evidence; GitLab ownership names the catalog project.
The inferred repository owner starts at its earliest linked evidence: its cell is pass. The GitHub cell of a pull request's `linked_issue` row
is pass: owners tied at the top rank with no main row (two `provider_access` grants) are all the
donor's team on that day (`tiedOwnersAt`, §0.4d). The GitHub world holds no project ownership (no GitHub producer writes
it); its donor is an admin team, written through the admin team writer (`KeyTeamIDsForWrite`, then
`teamsidentity.Store.CreateOrUpdateTeam`), whose `project_keys` holds one repository's name: that repository's issues take
the admin team by `issue_project`, and their linked pull requests copy it as a `linked_issue` row. A donor's team by
`issue_project` with no ownership row of its project is a holder of the key that day (`projectKeyHolders`).
A pull request's `linked_issue` row must name the team an issue it is actually linked to holds on its own on
the pull request's day (a relation of record, or a link of record; an `extkey:` relation counts only through
the one existing item of that key; the backstop follows the issue's later row changes). The acceptance gate (`TestCrossProviderAttributionMatrix/rediscovers_known_defects`) plants the
defects the matrix exists to catch into the same state the production verbs wrote (sync-time `valid_from`, a
landscape grouped by membership, an issue-key prefix taken as a native link, a pull request team inherited
without a linked issue, from a donor without a team of its own or naming another team than its issue's, a
co-owner written as a candidate row, a reader with its own ownership SQL, a tied team written as a co-owner, a
shared reader that names one tied owner, a shared reader that gives no owner before a repository's first record)
and requires the judging cell to turn red on each.

**The full-tie cell.** None of the worlds holds a repository that two teams reach with equal
link counts at every tier, so the matrix adds one to each world before the production verbs run: a repository,
two pull requests and two linked issues of two different teams, as provider-shaped source rows cloned from rows
the world holds (the derivation writes the ownership). The cell `full_tie_owners_are_all_main` (entity
`pull_requests`, all four providers) requires that every tied team holds an open main row (`is_primary` 1) with
the equal stored share 1/n for the repository, that both shared readers (`OwnersByRepo`,
`AuthoritativeOwnersByRepo`) return every tied team, and that `OwnerSharesByRepo` gives every tied team, and no
other team, the share 1/n. GitHub writes no project ownership (§0.4b): a GitHub repository's teams are its
provider grants. The GitHub tie is therefore a grant tie: the tie repository gets the grants (`provider_access`)
the team catalog wrote for each tied team on a repository of the world, the issues are GitHub issues of the tie
repository, and the derivation writes nothing for it. For a grant tie the cell requires one open grant of one
rank per tied team (no main row, no share), the contract's rule tying every tied team (`tiedOwnersAt`),
`OwnersByRepo` returning every tied team, `AuthoritativeOwnersByRepo` (main owners only) naming one of them,
and the equal share 1/n from `OwnerSharesByRepo`.

#### 0.4b Project identity: one project, one id

A project is named by ONE id in the three tables that hold it. The team that owns a project reaches the
project's work items by `(provider, project_id)`; no reader has to join on `project_key`.

| provider | `projects.id` | `team_project_ownership.project_id` | `work_items.project_id` | state |
|---|---|---|---|---|
| jira | native project id (`10001`) | the same id | the same id | one id |
| linear | raw project UUID | the same UUID | the same UUID | one id |
| github | Projects V2 board id (`ghprojv2:{login}#{n}`) | none: a team owns repositories (`team_repo_ownership`); an admin team's `project_keys` may name the board id or the repository name (`issue_project`) | the same board id | one id |
| gitlab | `{org_id}:gitlab:{native id}` | the same id; the path is `project_key` | the same id; `work_items.project_key` is the project's minted `identity_path` (stable across a rename, so the metric work scope does not split) | one id for catalog, ownership and work items. A GitLab item written before the catalog id was adopted holds the path in `project_id`; the attribution reads map it, through its `repo_id` and `repos.provider_repo_id`, to the catalog id (`teamattribution.AnchorGitLabSubjectProjects`), and the old path is its project key. Name joins (repo ownership by full name, manual repo and project rules) accept both the current path and the identity path of the item's GitLab `repos` row, except an identity path another GitLab row now holds as its current path (a reused path belongs to the project at it; the old project's items answer only to their current path). The team issue-project key lookup follows the same set. A path is never an ownership join key: a stale item at a reused path joins nothing of the path's new owner |

GitLab ownership rows written earlier hold the path as `project_id`. Until that sync, the attribution reads map such a row on the fly: a path-keyed GitLab ownership row is moved to the catalog id of the ONE project the `repos` rows name at that path (current or minted path; `teamattribution.LoadGitLabProjectNativesByPath`, `RemapLegacyGitLabProjectFacts`), so it lands on the same key as an item anchored to that id. A path two projects have used is not a grant for either: the row joins no item (the team still holds the ownership). The same rule applies to a repository-ownership row keyed by full name (it joins by the catalog id of the one project its path names); a path no `repos` row names stays as it is.
The next GitLab team-catalog sync
moves an open one to the catalog id of the same project: the listed project at that path, or, when the store has seen
exactly one project id at the path (`projects.project_key`, or a `repos` row whose `repo` or `identity_path` is the
path, its project named as the repository identity resolver names it: `provider_repo_id`, else `settings.project_id`
for a row from before migration 134), that project wherever it is listed now (a rename before the sync). The catalog-keyed row takes the grant's first instant,
and the path row it replaces (and any duplicate of it) becomes an empty-interval tombstone (valid_to = valid_from, as
the repository-ownership supersede writes), so at every instant exactly one row of the grant is valid. It does not move a row to the listed project at its path when the store has
seen another project id at that path (a path a new project took over). That row is closed at the run, and the new
project's grant starts at the run.

GitLab repository identity (2026-10-15). A GitLab project's `repo_id` and work-item
ids no longer follow its current path. Every GitLab route resolves the identity through `repos`
(`internal/providersync/gitlab_repo_identity.go`):

- A project the store holds (a `repos` row naming its numeric id) keeps that row's `repo_id` and the path the id was
  minted from, `repos.identity_path`. A rename or transfer changes `repos.repo` (the current path) and nothing else.
- A project the store does not hold mints from its current path.
- A new project at a path another project's id was minted from mints from `{path}@{N}` (path reuse, delete and
  recreate).
- GitLab work-item ids are `gitlab:{identity_path}#{iid}` and `!{iid}`. A reference a payload makes by another
  project's current path is stored under that project's identity path. Readers that turn a slug into a repository
  (`issueprlinks`, `issuepredges`, investment explain) accept the identity path and the current path, each under
  its own provider: a GitLab identity path never answers a GitHub slug, and a GitHub repository never answers a
  GitLab one.
- Not changed yet: `work_items.project_id` and sprint ids keep the current path. Until they move to the catalog id,
  a project at a reused path shares `project_id` with the old project's items, and so its ownership join.

GitHub repository identity: the same rules, keyed by GitHub's numeric repository id. The GitHub
repository route writes `repos.provider_repo_id` (the numeric id) and `repos.identity_path` (the name the `repo_id`
was minted from); every other GitHub route and the work-items collector resolve the `repo_id` through the same
reader (`GitLabRepoIdentityClickHouseReader` with `Provider: "github"`, the one shared resolver
`resolveRepoIdentity`).

- A repository the store holds keeps its `repo_id` and identity name across a rename or transfer. A repository the
  store does not hold mints from its current name, so the first run of a repository before its repo-metadata unit
  has written the anchor can still split on a rename.
- A new repository at a name another repository's id was minted from mints from `{name}@{id}`.
- GitHub work-item, pull-request and sprint ids are `gh:{identity_name}#{n}`, `ghpr:{identity_name}#{n}` and
  `ghms:{identity_name}:{id}`. `work_items.project_id` stays the current name, so name-keyed ownership grants keep
  joining. A reference to another repository (a closing reference, an `owner/repo#n` in text) and a Projects v2
  board item are stored under that repository's identity name; a name no stored row knows stays as stated.
- `issueprlinks`, `issuepredges` and investment explain accept the identity name and the current name, each under
  its own provider. A repository that holds a name owns it even with no work item: text that names it never links
  another repository's item that was minted from that name.

Jira before this change: the three team-catalog writers (project-as-team, the legacy
`jira_project_ops_team_links` carry-forward, Atlassian Teams) built the id from the project KEY
(`{org_id}:jira:{KEY}`), while the work-items route wrote the native id. One project was two `projects`
rows with one key, ownership pointed at the row no work item used, and a team reached none of its
project's items by id. Now:

- The Jira team catalog reads `id` from the project search answer (it writes `projects` rows and legacy
  links; it writes no team from a project, section 0.4c); Atlassian Teams takes it from the
  last segment of the project ARI of the team's connected-space link (section 0.4c); a legacy link takes it
  from the same run's search answer for its key.
- A project with no usable native id gets NO ownership row and NO `projects` row. It is counted and logged
  (`jira_team_catalog_project_without_native_id`, `jira_team_catalog_legacy_link_without_native_id`,
  `jira_atlassian_teams_project_link_skipped`). An id is never built from the key as a fallback, and the
  sink refuses an open row that carries one.
- `project_key` stays on the row as a label. Team ids do not change.
- **Memberships keep their first-seen `valid_from` too** (`providersync.ReuseFirstSeenMembershipValidFrom`):
  `team_memberships` is keyed by `(org_id, provider, team_id, member_id, source, valid_from)`, so a stamp of the
  run time at each sync added one open row per fact. The four catalog writers take the `valid_from` of a
  membership the run holds again from the EARLIEST open row of the same org, provider, source, team and member,
  through the one snapshot rule with no kind: the rule adds no row and closes none. The Atlassian Teams writer
  plans its own memberships. A census finds every writer of the table by what the code builds (a literal, a
  concatenation, a constant, a table named by a variable) and names its class. Surplus open rows that exist
  before the fix are retired by a separate cleanup step, not by the writers.
- **One snapshot rule for ownership rows** (`providersync.PlanOwnershipSnapshot`): a fact the run still
  finds keeps the `valid_from` it was first seen with (`valid_from` is a key column: a new stamp at each
  sync added one more open row per fact), and every other open row of the same writer is written again
  with `valid_to` set. Both Jira writers go through this one function; each reads only its own open rows
  (Atlassian Teams: `source = 'native'` rows of teams whose catalog row carries a team ARI; the catalog:
  `source = 'jira_legacy'` rows only). So the first sync on this version closes the open rows on the
  key-built id. The `source = 'native'` rows with `team_id = project_key` (the project-as-team class) are
  not given to the snapshot rule: every catalog run retires them as a class (section 0.4c). The catalog closes nothing when its
  project search returned no project.
- **A repeat of an open row is not written again**: `PlanOwnershipSnapshot` marks a fresh row
  whose open row, on the first-seen `valid_from`, has the same shape (project key or repository id, match type,
  `is_primary`, `specificity`, `priority`; a repository row from the inferred derivation also its `share`). The
  Jira, GitLab, GitHub, Linear and Atlassian Teams writers leave such a row out of the write. A change of any of
  those columns, a new fact and a close are written as before, so a pair holds one stored row per real change and
  `valid_from` / `valid_to` keep their meaning. `updated_at` of an unchanged row therefore stays at its last real
  change: a reader that ranks by `updated_at` after `is_primary`, `specificity` and `priority` breaks a tie by the
  most recent change, not the most recent sync, and the work item attribution scope check flags a repository or
  project only when its ownership changed after the last run. The `...Written` counters of a catalog result keep
  counting the rows the run found; `OwnershipUnchanged` and `RepoOwnershipUnchanged` say how many of them were not
  written again.
- **A catalog link starts at its evidence** (`providersync.CarryCatalogEvidenceStarts`,
  `catalog_evidence_start.go`). No provider gives the time of a team grant or of a membership, so the catalog writers
  (GitHub team access and memberships, GitLab group projects and memberships, the Jira legacy links, the Atlassian
  Teams links and memberships, the Linear team projects and memberships) take the start of a link from its earliest
  evidence: for a repository, its earliest pull request (`git_pull_requests.created_at`, by `repo_id`, else by full
  name, of a `repos` row of the writer's provider); for a project, its earliest work item (`work_items.created_at` of
  the same `project_id` and of the writer's provider); for a member, of any provider, the earliest work item the
  member reported or is assigned (the member id after its provider prefix is equal to the person, follows a `:` of it
  or comes before an `@` of it, the rule of the attribution matrix's membership cell; or an identity facet, raw id or
  email of the member is equal to it after `NormalizeDerivationIdentity`). A zero or epoch `created_at` is no evidence
  and is left out in the read itself. `valid_from` = min(evidence, first seen, run): evidence pulls a start earlier,
  never later, and evidence after the run is no evidence. `valid_from` is a key column of all three tables
  (`team_memberships` (org_id, provider, team_id, member_id, source, valid_from), `team_project_ownership` (org_id,
  provider, project_id, team_id, source, valid_from), `team_repo_ownership` (org_id, provider, repo_full_name,
  team_id, source, valid_from)), so a start that moves is a new row. Before its own read of its open rows, each writer
  reads every row of its scope (org, provider, source, narrowed to the rows the writer itself reads: GitHub grants
  under its GitHub org, GitLab rows of the teams under its root group, Atlassian Teams rows of its teams) and the
  evidence. The FIRST row of each link (open or closed; a closed row keeps its `valid_to`) starts at min(its
  `valid_from`, evidence): a first row that already starts before the evidence keeps its start, so evidence never
  moves a start later. A first row that moves is written again at the evidence, and the writer retires the old key as
  an empty interval (`valid_to = valid_from`, the supersede of the inferred rows, section 0.2), all in one insert
  (logged `catalog_evidence_start_carried`), after the writer's lease is asserted (GitLab, Jira, Linear). The
  first-seen rule above then gives the fresh row the evidence start and the repeat rule below leaves it out, so the
  next run writes nothing. A later row of the same link (a member who came back, a grant given again) keeps the start
  of the run that saw it. A new link (no row at all in the scope; an empty interval or a row written after the run
  counts as a row, so a stale run never reopens a link a later run retracted) starts at min(evidence, run). A link
  with no evidence keeps the start of its earliest row; a new one starts at the run. A failed read or write moves
  nothing, logs WARN `catalog_evidence_start_skipped` (`reason` `rows_read_failed`, `evidence_read_failed`,
  `lease_not_held`, `carry_write_failed`, or `row_newer_than_run` for a link a later run wrote) and never fails the
  sync: a later run moves the start. A start moved back reaches the items on or after it through the backstop (section
  0.4j). Tests (real ClickHouse, the real collectors): `TestGitHubCatalogStartsAtTheEvidence`,
  `TestGitLabCatalogStartsAtTheEvidence`, `TestLinearCatalogStartsAtTheEvidence`,
  `TestJiraLegacyLinksStartAtTheEvidence` (an open and a closed first row),
  `TestAtlassianTeamsLinksStartAtTheEvidence` and `TestAFailedEvidenceReadKeepsTheStartAndTheSync`; the decision table
  `TestCatalogEvidenceCarryMovesTheFirstRowOfAFact`.
- **A row is closed only through its fact kind, on that kind's own proof** (`providersync.PlanSnapshot`,
  `ownership_snapshot.go`). A writer gives the rule one typed snapshot for each kind of fact its
  table holds (`KindSnapshot`): the kind (`snapshot_kinds.go`: a name, the rows it holds, and what an empty
  answer of the kind means) and a proof made only from named terms (`ProveSnapshot`; the zero value and a
  term with no reason are not proven). There is no completeness bool and no count argument: the rule sorts
  the fresh and the open rows by kind and counts them itself. A kind closes its open rows only when its
  scope proof holds (see below), its walk proof holds (every read of ITS walk reached a stated end) and
  the run holds at least one row of THAT kind. A row of another kind never makes a kind "not empty", an open row that no kind holds is never
  closed, and a kind that is read per team with its own proven end per team declares an empty answer to be
  an answer (`EmptyIsAnAnswer`). The kinds:

  | Kind | Writer | Walk behind the proof | Scope proof | Empty answer | Proof of an absence |
  | --- | --- | --- | --- | --- | --- |
  | `linear_project_ownership` | Linear catalog | every project page, node and project-team page; no link without a key | sole integration | closes nothing | direct answer |
  | `linear_team_key_ownership` | Linear catalog | the team walk | sole integration | closes nothing | direct answer |
  | `jira_legacy_ownership` | Jira catalog | the project search (live, archived, live again) and the legacy links read | sole integration | closes nothing | one response or direct answer |
  | `atlassian_team_catalog` | Atlassian Teams | the team search | sole integration | closes nothing: no team is deactivated or put in scope | direct answer |
  | `atlassian_team_memberships` | Atlassian Teams | one member read per active team | sole integration | is an answer (per team) | direct answer |
  | `atlassian_team_project_links` | Atlassian Teams | one link read per active team | sole integration | is an answer (per team) | direct answer |
  | `gitlab_group_project_grants` | GitLab catalog | one listing per closable group (section 0.4a) | sole integration | is an answer (per group) | one response or direct answer |
  | `github_team_repo_grants` | GitHub catalog | one listing per closable team | sole integration | is an answer (per team) | one response or direct answer |
  | `linear_team_memberships` | Linear catalog | every team's member list to its end (the run fails before any write when one does not end) | sole integration | is an answer (per team) | the writer of the kind |
  | `github_team_memberships` | GitHub catalog | one member read per team, to the provider's end-of-list signal | sole integration | is an answer (per team) | the writer of the kind |
  | `gitlab_team_memberships` | GitLab catalog | one member read per group, to the provider's end-of-list signal | sole integration | is an answer (per group) | the writer of the kind |
  | `inferred_repo_ownership` | repo ownership derivation | no walk: the stored input rows of the org, read whole | sole writer of inferred rows | closes nothing: no input row of any kind is inputs not ready | recorded input evidence |

  **Proof of an absence, for every kind** (`providersync.AbsenceProof`, an argument of every kind snapshot,
  so no kind can be stated without it; a kind that states none closes no absent fact). A walk that reached
  the provider's end of the list proves that the walk ended. It does not prove that every fact was on a
  page: when a list is read in more than one request by position (a page number, an offset) and the list
  changes between two requests, the later items move, and a fact that still holds is on no page. So an open
  fact that the run does not hold is closed only when its absence is proven:
  - **one response or direct answer** (`AbsenceByListing`; the GitHub and GitLab grants and the Jira legacy
    rows). The proof belongs to the HELD SET of a row (the facts the run takes as still there), so to EVERY
    list walk whose answer feeds it, never to one of them: the walks prove an absence only when each of them
    was ONE response (`EveryWalkWasOneResponse`; nothing can move inside one response). When one of them took
    more than one response, the absent fact is a CANDIDATE: the run asks the provider for that one fact and
    closes the row only when that one response says "not there". The answer must ask for every state the
    held set admits. "Still there" keeps the row open on its first `valid_from`. A failed answer, and a
    candidate past the run's budget of `AbsenceLookupBudget` (100) direct answers, close nothing; the next
    run goes on. The candidates are asked in an order that changes with the run (a hash of the fact and the
    run's time), so candidates that never get an answer cannot take the budget at every run. Each kind writes one WARN line (`snapshot_absence_not_proven`, with the counts) and a
    degraded leg on the run's result. The walks and the answers:
    - GitHub grants: one walk per team (the team's repositories; archived repositories are in the same
      walk). The answer is the team's permission for the repository.
    - GitLab grants: one walk per group (the group's projects, with the provider's default filters). The
      answer is the same endpoint, searched for the project, with the same filters.
    - Jira legacy rows: THREE walks (the live project search, the archived project search, the live search
      again). The archived search feeds the held set because an archived project keeps its open rows. The
      answer is the project search for the project id, asked for live AND archived projects: an answer for
      live projects only would call an archived project gone. A row whose project the live answer holds is
      another case: the project is there, so what went is its legacy link, and the links are one read of
      the store. The two live walks are a union, so one change during a live walk hides nothing; a change
      during the archived walk does. The question uses the identifier the row was BUILT FROM: a row on the
      native project id is asked for by `id`; a row of the retired form `{org}:jira:{KEY}` is named by its
      KEY (when the live answer holds the key, the project is there under its native id and the retired row
      closes with no request; otherwise the search is asked by `keys`). The provider is never sent a value
      this system built, and never the organization id. A 400, an error body, an entry of another project
      and an empty answer with no end signal prove nothing.
    `TestHeldSetWalkCensus` names every list walk of the five collectors and the held set it feeds; a new
    walk fails it until it is named with its proof.
  - **direct answer** (`AbsenceByListing` with no one-response proof; the Linear and Atlassian Teams kinds). Their walks are by the provider's cursor, which states no contract for a list that changes while
    it is read, so the END of such a walk proves nothing: every open fact the run does not hold is a candidate,
    and it closes only on the provider's own answer for that one fact (a per-kind prover), inside the budget of
    `AbsenceLookupBudget` per run and kind. A failed or refused read, an answer outside the recorded ones and a
    spent budget close nothing. The answers are the ones the providers gave when they were recorded
    (`internal/providersync/testdata/provider_answers`, with how they were made):
      - Linear team-key rows: `teams(filter: {key: {eq: KEY}})`, an empty node list is "gone", a node of the key is
        "still there".
      - Linear project rows: `project(id)`; `INPUT_ERROR` "Entity not found: Project" and a null project is "gone"; a
        project whose team list (shorter than the default page) lacks the team is a link that is gone; one that
        names the team is still there.
      - Atlassian Teams catalog rows: `TeamById`; `classification NotFound` with status 404 is "gone"; a team that
        exists and is not ACTIVE (archived) has no members and no links for the sync and its row is inactive, so
        the fact held open for it is gone too; an ACTIVE team is still there.
      - Atlassian Teams members and links: the gateway has NO per-fact read for them. `teamUsers` and
        `teamConnectedToContainer` of an UNKNOWN team answer an EMPTY list (the same as a team with none), and
        `userTeams` of an unknown user answers an empty list too, so none of them can say "gone". The proof is the
        team's existence (`TeamById` answers, or the team is gone and takes its members and links with it) and a
        FRESH, COMPLETE re-read of that team's list that does not hold the fact (one re-read per team and run). It
        is a second observation of the same list, not an independent per-fact answer: it catches a fact the first
        walk lost to a moving cursor, not a list that is wrong in both reads. A named residual.
    The dropped-team close (section below) takes the same Linear answer for a team no longer listed.
  - **the writer of the kind** (`AbsenceByCloseWriter`; the three team membership kinds). The rule lists
    every absent fact as a candidate and closes none by itself: the one writer of the kind
    (`MembershipSnapshotWriter.Snapshot`) closes a candidate only on its own proof, fact by fact (the
    membership rules below: the direct lookup where the list is paged by offset, the list rule where it is
    paged by a cursor). The census allows this statement to the membership kinds only.
  - **recorded input evidence** (`AbsenceByInputEvidence`; `inferred_repo_ownership`, the derived
    `team_repo_ownership` rows). The kind is no provider snapshot: the derivation reads stored rows and is the
    only writer of `source = 'inferred'` rows (a census fact, not a `ProveSoleScope` proof). A claim the run
    does not derive closes only when every input row recorded as its evidence is in the run; see "A missing
    input row holds the close" below.
  A walk that did NOT reach its proven end (an error, a cut, a bound) closes nothing, for every kind: that is
  the kind's `SnapshotProof`, as before.

  **Team membership kinds**. A member is closed (`valid_to` = the run time) only when ALL of these
  hold, per team for every provider:
  1. the member is absent from the COMPLETE member read of ITS team, in a scope no other integration reads
     (with another active integration of the provider in the organization the kind closes nothing).
     "Complete" is the read's own end-of-list signal; a read cut by a bound, a failed read, and a read that held
     a member node the collector cannot use (no login, no username, a node the normalizer rejects, neither an
     id nor an email, or `nodes: null`) close nothing for that team, and the unusable nodes are logged with a
     count (`*_member_unusable`: provider, team, count, no member value). Absence is judged against the members
     the provider returned, never against the part the membership-conflict guard keeps.
  2. absence from an offset-paged list is a CANDIDATE only. Two providers page by offset, and a member who
     leaves between two page requests moves every later member one place up, so one of them is on no page. The
     close needs the provider's direct lookup for that member in that team to say "not a member": the team
     membership endpoint answers 404, or the group member search finds no member of that username (compared
     without regard to case) and carries its end signal. Any other answer (a member, a pending invitation,
     403, 429, 5xx, a timeout, a body that is no answer) leaves the member open. A candidate is a fact (a team
     and a member), however many open rows it holds: it is asked about once and one answer closes every open
     row of it. The lookups of one run are bounded (100 facts); a fact past the budget stays open. The provider
     that pages by cursor cannot be shifted by a departure between two requests, so its list rule stands.
  3. no open row of the fact is newer than the time the run read the provider: a run whose list is older than a
     row never closes it (two overlapping runs of one integration). This holds for EVERY close of a membership
     row, not only a departure: a surplus open row of a member the run returns again is retired only
     when it is not newer than the read (else it stays open and is counted in `row_newer_than_read`); a rename
     never replaces a member id that holds a newer row; and the Jira (Atlassian Teams) writer leaves a whole fact
     open when any of its open rows is newer than the run's read. The same rule, one case set, for GitHub, GitLab,
     Linear and Jira.
  4. a member whose id is made from an email is NOT closed by the list rule: a hidden or changed email would read
     as a departure. `raw_provider_user_id` still holds the first identity facet, not the provider's user id (the
     field is pinned by the frozen comparison with the reference); the provider's own stable user id is the
     separate column `team_memberships.provider_user_id` (migration 117, `Nullable(String)`): GitHub
     and GitLab numeric user id, Linear user id, Atlassian accountId; NULL on a row written before the column
     and on a row a person wrote by hand. Its one use is the **rename rule**: when a run returns a member
     under a NEW member id (a GitHub or GitLab login rename, a Linear email change) whose `provider_user_id`
     an open row of the SAME team and provider already holds under another member id, that open row continues:
     the new member id takes the `valid_from` of the earliest such open row, the old open row is retired
     (closed at the run time, not counted as a departure, no direct lookup is made for it), and the team has
     one open row for the person, not a leave and a join and not two open rows. A row with no stored id is
     never matched (its first sync after the column writes the id; a rename before that sync is still a leave
     and a join, once), a different id under a new login is another person, and an id that two open rows of
     one team share replaces both. `member_id`, `identity_facets` and `raw_provider_user_id` are not changed
     by the rule. Jira (Atlassian Teams) keys the member by the accountId itself, so no rename can happen
     there; the column holds the accountId. Every route that copies or reads back a membership row keeps the
     column: the effect readback of the GitLab, Jira and Linear snapshot writers compares it (a stored row
     without the id the run wrote is a conflict, so it is written again, never "exact"); the team-id carry
     copies it to the keyed team id; the identity-drift review stages it in the `new_value_json` payload (the
     change id is still the hash of the payload without it, so a pending change keeps its id) and an approval
     writes it; the retirement of a Jira project-as-team row keeps it on the closed row. One open row continues as
     ONE new member id: a provider returning the same user id under two new member ids in one run is the provider's
     statement, so the first member id (sorted) takes the open row's `valid_from` and the other joins as new. A rename does not wait for the proof a departure needs: a team whose member read has no end signal (or whose kind is out of the closable scope) still has the replaced open row retired as a rename, because the stored id is the provider's own statement, not an absence. The same member id back with ANOTHER provider user id than every open row of it holds (a login freed by one person and taken by another) is a new person: the open rows are closed as history, the written row starts at the run time and holds the new id, and `team_membership_id_reused` (provider, team, a count) is logged; a fact with any open row that holds no id, or the same id, is one person still. Each run logs `team_membership_renamed` (provider, team, renamed)
     once per team, never a login or an email.

  **Membership continuity — the one decision** (`decideMembershipContinuity`, `membership_continuity.go`; every
  provider writer reaches it through `MembershipSnapshotWriter.Snapshot`, and nothing else compares a provider user
  id). For each member the provider returns and the conflict guard keeps, with a non-blank id `I`:

  | open rows of the SAME member id | their stored id | open rows of ANOTHER member id (same team) holding `I` | result | written row's `valid_from` | rows closed |
  | --- | --- | --- | --- | --- | --- |
  | any | any | any, but `I` absent or blank | `no_change` (the snapshot rule alone) | the rule's | none by this decision |
  | 0 | n/a | 0 | `new_row` | the run's | none |
  | 0 | n/a | 1 or 2 | `rename_continue` | earliest of those rows | those rows, as a rename |
  | 1 or 2 | NULL, blank (the same as NULL), or `I`, or a mix of other and NULL/blank | 0, 1 or 2 | `continue_row` | the rule's (the first-seen) | none: the other rows are not renamed away (they close only as departures, when the read is proven) |
  | 1 or 2 | every row another id (none NULL, none newer than the read) | 0 | `close_history_new_row` | the run time | every open row of the member id, as history (`team_membership_id_reused`) |
  | 1 or 2 | every row another id | 1 or 2 | `close_history_rename_continue` | earliest of the renamed rows | the member id's rows as history AND the renamed rows |

  These cases are cells of this table: a login rename is `rename_continue`; two open rows
  of one id are both replaced (earliest `valid_from`); a member already open with no id stored yet is `continue_row`
  (never renamed away, so never two open rows); the same member id back with another id is `close_history_new_row`
  (the first person keeps their row as history). Open rows of another provider, a row newer than the read, a row
  another returned member holds, and a row an earlier returned member (in sorted order) already took are never
  matched. Whether the member read is proven changes only the departures of the rows the decision did not take;
  a rename and a history close are made either way. `TestMembershipContinuityDecisionTable` enumerates every cell
  (a cell without a row fails the test) and `TestMembershipContinuityThroughTheWriterProvenAndUnproven` runs each
  through the writer for a proven and an unproven read and for open rows of another provider.
  A member returned with `active: false` is a deactivated user: the provider says so, and it is closed (an
  email-keyed member too). A member who comes back is a new fact with a new `valid_from`. Every close is logged
  once per team (`team_membership_closed`: provider, team, closed, duplicates_retired) and every candidate left
  open once per team (`team_membership_close_skipped`: provider, team, and a count of facts for each reason:
  `row_newer_than_read`, `no_stable_user_id`, `provider_says_member`, `lookup_not_proven`,
  `lookup_budget_ended`). The team in a log line is its slug or path without the provider prefix. A rename is
  its own line (`team_membership_renamed`), never a close.

  **Scope proof, for every kind** (`providersync.ProveSoleScope`, the one scope gate; `ScopeProof` is an
  argument of every kind snapshot, so no kind can be stated without it). Ownership, membership and catalog
  rows carry no integration key, and an organization can hold two integrations of one provider, so a walk
  proves its own scope only. A kind closes only when the run's integration is the ONLY ACTIVE integration of
  its provider in the organization (the census reads `public.integrations.is_active`, the run's own row
  left out). With another active integration, with no census or no integration id (the `dho sync teams`
  CLI verb), or when the census read fails, the run writes what it found, keeps first-seen `valid_from`,
  closes nothing, and says so with the reason `scope_shared`, `scope_census_unavailable` or
  `scope_census_failed` (the same WARN line and counter as below). An integration that is not active does
  not block the close. GitHub and GitLab had this gate since section 0.4a; Linear, the Jira catalog and
  the three Atlassian Teams kinds are behind the same one
  (`TestTwoLinearIntegrationsOfOneOrganization`, `TestTwoJiraIntegrationsOfOneOrganization`,
  `TestTwoJiraIntegrationsOfOneOrganizationKeepEachOthersAtlassianTeams`). No kind is exempt: no provider
  here makes a second integration impossible.

  A kind that closes nothing while it holds open rows is loud: one `team_catalog_snapshot_close_abandoned`
  WARN line (`kind`, `reasons`, `open_rows_kept`) and one count of
  `team_catalog_snapshot_close_abandoned_total{provider, kind, reason}` per reason (`empty_answer`, or the
  reason of each term that did not hold). Census: `TestSnapshotKindCensus` (the kinds and their empty-answer
  policy are a named table) and `TestEveryCloseSiteTakesTheTypedSnapshot` (every function that turns a
  plan's retractions into rows is named, calls the rule itself and takes the typed snapshot, never a bool;
  a proof term made from a constant fails).
- **Only a proven snapshot closes a row.** A row that is missing from a part of the provider's answer is
  not a fact the provider dropped. A run that did not read its source to the end writes what it found,
  keeps first-seen `valid_from`, closes nothing, and says so:
  - Jira team catalog (legacy links): the Jira project search is read page by page (`startAt`) to the provider's
    end-of-data signal: `isLast` when the page has it, else `total`, else a page that has entries and is
    shorter than the page size. A page with no entries and no signal (an empty object or an error body
    under HTTP 200) is not the end: not complete. Bound: 50 pages of 100 projects. A later page that fails, the bound, or an empty page before
    the end = not complete (`jira_team_catalog_project_search_incomplete`). A failed read of the legacy
    links table = not complete (`jira_team_catalog_legacy_links_read_failed`). Either one gives
    `jira_team_catalog_ownership_snapshot_incomplete` and `OwnershipSnapshotIncomplete` in the result.
    An organization with more than 5,000 Jira projects never closes a catalog ownership row.
  - Archived Jira projects: the project search returns live projects only (the provider's default for
    its `status` filter), so the walk reads the archived projects with a second search
    (`status=archived`, the same paging and bound). The archived answer is an identity set (native id
    and key of each project). Every open ownership row of this writer whose project is in that set, by
    the native id OR by the id built from the key (`{org_id}:jira:{KEY}`, rows written before the one-id
    rule), is left as it is: it is not given to the snapshot rule, and no ownership row is written or
    re-keyed for an archived project (`jira_team_catalog_archived_ownership_held`). The project row of an
    archived project is written as `completed` with source `jira.project.status=archived` and
    `is_active` 0, so it does not keep the empty state it had before states were written. This read failing at any
    page, the first one included, does not fail the walk: the snapshot is not complete
    (`jira_team_catalog_archived_project_search_incomplete`) and nothing is closed. A project in
    neither answer (deleted, or no longer visible to the credential) loses its rows on a complete run.
  - No live ownership row closes nothing: when the live answer gives no ownership row and the writer has
    open rows, the snapshot is not complete (`no_live_ownership` in the warning), whatever the archived
    read holds.
  - Atlassian Teams: `Rows.ProjectLinksComplete` is set only by a collection that read the connected
    spaces of every active team to the last page and met no link type it does not know (section 0.4c).
    Per team: when a Jira project link came back and got no row (no readable Jira project ARI, two ids,
    no key), the team is named in `Rows.UnreadableProjectLinkTeams`, no open link of that team is closed
    (its writable links are still written), the run logs `jira_atlassian_teams_project_links_unreadable`
    with the count, and the link leg is degraded (`project_link_not_written`). One writable link beside
    it does not change that.
  - The census test also fails when a proof term is made from a constant.
- **A closed row is not owned before a merge.** A row is closed by writing its key again with `valid_to`
  set, so until a merge both versions are stored. The ownership reader of the repository derivation
  (`loadTeamRepoOwnershipProjectLinks`) takes the newest version of each row key first and filters
  `valid_to` after, the same two-level `argMax` form as the attribution cascade (`LoadProjects`).
  Test: `TestTeamRepoOwnershipProjectLinksLeaveOutAClosedRowBeforeAMerge`.
- Linear plans its ownership rows through the same function
  (`LinearReferenceCatalogClickHouseEffects.SnapshotOwnership`; open rows read are `provider = 'linear'`,
  `source = 'native'`). Those rows are two fact kinds, each closed on its own walk: the ownership of real
  projects (every project page and project-team page reached a stated end and no project-team link was
  without a key) and the `{org}:linear:{team key}` row of each team (the team walk reached its end). An
  empty answer of a kind closes no row of that kind: zero project nodes with a team present keeps every
  open project row, and zero teams with a project present keeps every open team-key row
  (`TestLinearCollectorEmptyAnswerOfAKindClosesNoRowOfThatKind`).
  GitLab plans its rows through the same function
  (section 0.4a); a
  census test (`TestJiraOwnershipWriterCensus`) names every writer of the table and fails for a new Jira
  writer that does not plan its rows through the shared function.
- **One typed project id** (`providersync.ProjectID`, `project_id.go`): the field is unexported
  and every row type that persists a project id (`projects.id`, `team_project_ownership.project_id`) holds the
  type, so a bare string does not compile into a sink row and a zero id is refused at the write. One
  constructor per form: `JiraProjectID` and `LinearProjectID` (the native id, bare), `GitLabCatalogProjectID`
  (`{org_id}:gitlab:{native id}`). Three NAMED exceptions, each with its reason in `projectIDNamedExceptions`:
  `GitLabPathOwnershipProjectID` (the project path), `GitHubRepoProjectID` (GitHub has no
  project; ownership names the repository full name), `LinearTeamKeyProjectID` (`{org_id}:linear:{team key}`). The stored strings are the same as before. Tests:
  `TestProjectIDConstructorsAreByteEqualToTheHandBuiltForms`, `TestProjectIDCannotBeBuiltFromAString` (real
  compile failures, with a control that must compile), `TestProjectIDConstructionCensus` (no literal, no
  hand-built `{org}:{provider}:` string, exception callers pinned, sink field types pinned).
- The key-built `projects` rows written earlier are removed by a one-time operator verb, see section 1.1.
- Known limit: a native Jira project id is unique per Jira site. One organization with two Jira sites
  could give two projects the same id. The work-item rows had this limit before this change.

Tests: `TestTeamReachesItsJiraProjectsWorkItemsThroughOwnership` (real producers, real ClickHouse: the
team reaches its project's work items through ownership by id; one `projects` row per project),
`TestProjectIdentityIsOneIDAcrossCatalogOwnershipAndWorkItems` (the same rule for linear and github; the
GitLab gap pinned as a known red), `TestAnAtlassianTeamsRunClosesTheKeyBuiltProjectLinks`,
`TestAPartialJiraSnapshotClosesNoOwnership` (a search that stops after a page, and a legacy links table
that cannot be read, close nothing; the complete run after them closes the lost project),
`TestATeamWithNoReadableProjectLinkKeepsItsOpenLinks`, `TestALinkTheProviderStillReturnsIsNeverClosed`,
`TestAnArchivedJiraProjectKeepsItsOwnership`,
`TestAnArchivedJiraProjectKeepsItsKeyBuiltOwnership` (a store with key-built rows only, a store with both
id forms, an empty live answer).

#### 0.4c Jira teams × projects: the Atlassian team's connected space

The Atlassian Teams of a Jira site ARE the Jira teams. A team owns a Jira project (the product calls it a
"space") only when the provider returns a link row that carries the team id and the project id.

- **Source.** The GraphQL relation `graphStore_teamConnectedToContainer` (one read per active team, opt-in
  `GraphStoreTeamConnectedToContainer`, `X-Query-Context` = the platform site ARI). Its node is a union
  `JiraProject | ConfluenceSpace | LoomSpace`. `teamworkGraph_teamActiveProjects` (the projects a team is
  ACTIVE on) is an activity relation and is NOT an ownership source: nothing reads it for ownership.
- **Many-to-many.** One team can hold several projects and one project several teams. Every link is one
  `team_project_ownership` row (`source = 'native'`, specificity 110, priority 10). A team with no link owns
  nothing. A project with no connected team is unassigned.
- **No name matching.** A row is written only from a `JiraProject` node. The project id is the native numeric
  id of the node's project ARI (section 0.4b); the node's `projectId` must agree with it when present. A team
  name, a project name or a key by itself is never a link.
- **Teams with no member.** The team search sends `showEmptyTeams: true`: the provider leaves a team with no
  member out of the search otherwise, and such a team can hold a project.
- **Complete or nothing closes.** The link rows go through the shared snapshot rule
  (`providersync.PlanOwnershipSnapshot`). The snapshot is complete only when the team search ended, every
  active team's link read reached the provider's last page, and every link was of a known type. A failed
  page, a refused opt-in (HTTP 200 with a GraphQL error), the page bound (200 pages for one team) or a link
  type this code does not know makes the snapshot NOT complete: the links that were read are written, no row
  is closed, and each team's catalog `project_keys` keeps what it had. Zero links for a team on a complete
  read is a valid answer.
- **A team search that answers no team closes nothing.** The teams of the catalog are a fact kind of
  their own (`atlassian_team_catalog`): a team already in the catalog and not in the answer is treated as
  deleted upstream (deactivated, its memberships and links in scope of the close) only when the search
  reached its end AND answered at least one team. A search with no team is far more often an access change
  than an organization that deleted every team: no team is deactivated, no membership and no link is
  closed, and the run logs `team_catalog_snapshot_close_abandoned` with `reasons=empty_answer`
  (`TestATeamSearchThatAnswersNoTeamClosesNothing`). Memberships go through the same rule
  (`atlassian_team_memberships`, proof `Rows.MembershipsComplete`: one finished member read for every
  active team); a later open duplicate of a membership the run still holds is closed, as for the links.
  A member read finishes only on a stated page end: an answer with a missing or null `pageInfo` or
  `hasNextPage` is an error of the member read, which fails the collection, so nothing is written and
  nothing is closed on it (vendored patch 0008; `TestAMemberReadWithoutAProvenEndClosesNoMembership`).
  A missing or null `edges` list is an error of the member read too (vendored patch 0010): the recorded
  answer for a team with no member (`team_users_not_found`) carries `"edges": []`, which is an empty roster.
- **A row is closed only when every Jira project link the provider returned for its team was written.**
  One rule, per team, in one place (`teamLinkLedger` in `internal/atlassianteams/collect.go`): the
  `JiraProject` links the provider returned for the team are counted, and so are the ones behind an
  ownership row of this run (a second link to the same project is behind the row of the first). When the
  two counts differ, for ANY reason (no readable project ARI, a `projectId` that disagrees with the ARI, no
  key, or a skip reason added later), the team is named in `Rows.UnreadableProjectLinkTeams`: no row of
  that team is closed in this run, its catalog `project_keys` keeps what it had, and the links of the team
  that can be written are still written with their first-seen `valid_from`. The other teams of the run
  are judged by themselves. A `ConfluenceSpace` or `LoomSpace` link is not a project link and is not in
  this count; a link of an unknown type makes the whole snapshot not complete, as above. The older rule
  "a team with one readable link is not unreadable" is gone: one link that got no row is enough.
- **An answer with a missing part is a refused answer, never an empty last page.** In the link read: a
  missing or null relation, `pageInfo`, `hasNextPage` or `edges`, and a null edge, are an error of that
  team's read (a failed team read: nothing is closed). In the team search: a missing or null `pageInfo`,
  `hasNextPage` or `nodes`, a null node, a node with a null `team`, and a page that promises a next page
  with no cursor, are an error of the search (the Atlassian Teams step fails as a degraded leg: nothing is
  written, no team is deactivated, nothing is closed). An explicit empty list with `pageInfo` present
  (`edges: []`, `nodes: []`, `hasNextPage: false`) is a true empty state and stays valid: a team with no
  space is a true state. The refusals are in the vendored client (patches 0006 and 0007).
- **Separate legs.** A failed link read does not fail the team and member legs of the same run. The worker
  step reports the degraded leg `jira_atlassian_team_project_links` (reason `project_link_read_failed`,
  `project_link_page_bound`, `project_link_unknown_type` or `project_link_not_written`; the first that
  applies, in that order) with the Warn line `jira_atlassian_teams_project_links_degraded`; the run's
  outcome is `native_degraded`. `project_link_not_written` is the leg of a run in which every read ended
  and a Jira project link of at least one team got no row: the snapshot is complete for the other teams,
  and the named teams keep their rows. The reason is one of four fixed values and carries no team or
  project value; the Warn line carries counts only (`no_native_id`, `no_project_key`,
  `teams_with_unwritten_links`). No metric label is added: the two skip counts below already exist. A team search with
  no team is the degraded leg `jira_atlassian_teams` with reason `empty_team_search`; nothing is written and
  nothing is closed. The relation is EXPERIMENTAL at the provider, so a provider-side change shows as a
  degraded leg, never as "zero links, all closed".
- **Counts.** Every link of a read that ended is seen, and is either an ownership row or skipped for a
  counted reason. The step result, the discovery ledger (`rows_written`) and the metric
  `dev_health_team_catalog_rows_written_total` carry `team_project_links_seen`,
  `team_project_links_skipped_not_project` (a Confluence or Loom space),
  `team_project_links_skipped_no_native_id`, `team_project_links_skipped_no_project_key` and
  `team_project_links_skipped_unknown_type`, next to `team_project_ownership` (the rows written). The Info
  line `jira_atlassian_teams_project_links` gives seen / written / skipped / closed for each run.
- **Precedence.** An Atlassian team's link is source `native` at 110/10. There is no
  project-as-team owner to rank against: the Atlassian Teams are the only Jira teams.
- **The project-as-team rows are retired.** Earlier catalogs made one team per Jira project
  (`teams.id` = the project key = `native_team_key`), owning that project (`source = 'native'`, 100/10) with
  the project lead as its member. A Jira project is not a team. The catalog now writes no team, ownership or
  membership row from a project, and every Jira team-catalog run retires the stored ones of its organization
  (`providersync.RetireJiraProjectAsTeamRows`, `internal/providersync/jira_project_as_team_retire.go`):
  - **One step, unconditional, before the walk.** It reads no provider answer, so a failed, partial or
    skipped walk, an archived project or an empty project search does not hold it back. Nothing is deleted:
    each team row is written again with `is_active = 0`; its open ownership and membership rows, and the open
    `team_repo_ownership` rows derived from that ownership (`source = 'inferred'`), are written again with
    `valid_to` set and their first-seen `valid_from`. With nothing left it is one count read, so a second run
    retires zero.
  - **The class.** A team row with `provider = 'jira'`, a non-empty `id`, `native_team_key = id`, and a native
    key that does not start with the team ARI prefix `ari:cloud:identity::team/`. Ownership: `provider =
    'jira'`, `source = 'native'`, open, `team_id = project_key`, and the team is not an Atlassian team.
    Membership: `provider = 'jira'`, `source = 'native'`, open, team id in the class. Derived repository
    ownership: `source = 'inferred'`, open, team id in the class. A team id is in the class when its current
    team row has the shape above, **or** when a `source = 'native'` Jira ownership row with `team_id =
    project_key` (open or closed, not an Atlassian team) names it. The second test is what closes the lead and
    the derived repository rows of a team whose row was written again after the catalog wrote it: an admin
    edit (`provider = ''`) or a team of another provider with the same key (`teams` holds one row per id).
    The membership is matched through the Jira provider, so another provider's membership of the same id
    stays; a derived repository row of an id whose current team row belongs to another provider (not `''`,
    not `'jira'`) stays, because that row's provider is the repository's and cannot say whose it is. The
    admin's team row itself stays active: only its Jira rows retire. A row with admin members or a sync policy is
    retired too and counted (`teams_with_manual_members`, `teams_with_sync_policy`). Kept: Atlassian team
    rows, `jira_legacy` links, the other providers, other organizations, `projects` rows. An admin team
    (an admin import writes `provider = ''` and no native key) is not made inactive and still takes items by
    key; its Jira lead, its Jira native project link and the derived repository rows of that link retire
    when its id has a Jira native link of the shape above. **Derived repository rows are closed only when the
    team keeps no other open project link** (any provider, any source): the derivation reads every link and
    would open such a row again at its next run, so the retire leaves the rows to the derivation, which
    recomputes the full set and retracts the rows only the retired link supported.
  - **Attribution reads active teams only, one rule for every provider.** `teamattribution.LoadTeams`
    (`internal/teamattribution/cascade.go`) flags a team whose newest `is_active` is 0 as inactive. The team
    stays known to the cascade (the null-carrying rule treats it as any team), and
    `dropInactiveTeamCandidates` drops every candidate that names it, once, after all paths have produced
    theirs. Teams are (provider, id) here too: every candidate carries the identity (provider, id) of the team
    it names, bound where the candidate is made (`bindCandidateTeam`; a key holder is its own identity), and
    the team name and this rule read that identity, never the id alone. The bound team is the ACTIVE team of the
    item's provider with that id, else the ACTIVE admin team with that id (section 0.4e); when neither is
    active, the id means the inactive one and the candidate is dropped. A fact whose id only teams of other
    providers have binds to one of those. A `manual_fallback` rule (its row stores a bare `team_id`) that no
    active team of the item's provider and no active admin team holds binds to no team: it stays as the rule
    names it, as on main, and is dropped when any team with the id, of any provider, is inactive (section
    0.4e). An id that no catalog row has stays as named (unknown, not inactive). An inactive team of
    another provider with the same id (a retired Jira project-as-team row `ENG` and a Linear team `ENG`) does
    not drop the item's own active team, and an inactive admin team `ENG` never takes an item through a rule
    that names `ENG` while the item's provider has an active team `ENG`. The `teams` sorting key is (org_id, id), without `provider`; provider team ids are
    unique by construction because each carries its provider's prefix (section 0.4f). An admin team that
    shares a provider team's id is that team, by design. A retired, archived or never-active team of any provider takes no work item by project key, team
    id, native team key, ownership, membership, linked issue or manual fallback. A Jira project that no Atlassian team is connected to is unassigned. A recompute of an
    old day leaves the items of a now-inactive team unassigned.
  - **Counts.** The result field `ProjectAsTeamRetired`; the metric `dev_health_team_catalog_rows_written_total`
    with the table label `project_as_team_retired` (observed only when a run retired rows, next to the
    `team_project_links_*` labels above); the Info line `jira_project_as_team_retired` (counts only:
    `teams`, `ownership`, `memberships`, `repo_ownership`, `teams_with_manual_members`,
    `teams_with_sync_policy`, `teams_without_provider_identity`).
  - **Provider identity.** The retire is a writer of `teams`: the inactive version takes `provider_team_id`,
    `provider_name` and `gone_at` from `teamprovider.StoredIdentityOfOrganization` (section 0.4i), not from
    the newest version, so a blank newest version over an older one with the identity does not erase it at
    the next merge. `teams_without_provider_identity` counts the found rows that no stored version gives a
    provider team id (a project-as-team row was last written before migration 137 added the column).
  - **Operator verb.** `dho workers providersync retire-jira-project-as-team --org-stdin` runs the same
    function for one organization now (section 1.1, operator cleanups).
  - **Team discovery.** `GET /api/v1/admin/teams/discover?provider=jira` lists the active Atlassian teams the
    catalog stored (no provider call); it never lists the Jira projects as teams, so an import of its list
    cannot write a project-as-team row again.

  Tests: `TestRetireJiraProjectAsTeamRowsClosesOnlyThatClass`,
  `TestRetireJiraProjectAsTeamRowsKeepsTheStoredProviderIdentity`,
  `TestRetireJiraProjectAsTeamRowsClosesTheDerivedRepoOwnershipOfARetiredTeam`,
  `TestTeamReachesItsJiraProjectsWorkItemsThroughOwnership`, `TestAPartialJiraSnapshotClosesNoOwnership`,
  `TestAnArchivedJiraProjectKeepsItsOwnership`, `TestAnInactiveTeamTakesNoWorkItemForEveryProvider`
  ({jira, gitlab, github, linear} × active / inactive / never active / active again × project key, team id,
  native team key), `TestRetireJiraProjectAsTeamVerbDryRunThenRetireThenZero`,
  `TestDiscoverJiraListsOnlyStoredActiveAtlassianTeams` (all real ClickHouse).

Tests: `TestConnectedContainersReadThroughTheRealClient` (the real vendored client against a fake gateway
that serves the measured answer shape: 11 teams, 10 links, one team with none),
`TestTheTeamSearchAsksForEmptyTeams`, `TestATeamToProjectLinkIsManyToMany`,
`TestConnectedContainersFollowEveryPage`, `TestAFailedLinkReadOfOneTeamDegradesOnlyTheLinkLeg`,
`TestARefusedOptInIsAFailedReadNotZeroLinks`, `TestEveryLinkTypeIsWrittenSkippedOrMakesTheSnapshotIncomplete`,
`TestALinkAnswerInAnUnknownShapeDoesNotFailTeamsAndMembers`, `TestALinkReadThatNeverEndsStopsAtItsBound`,
`TestALostLinkIsClosedOnlyByACompleteSync` and `TestTheConnectedSpacesOfASiteBecomeOwnershipRows` (real
ClickHouse), `TestTheWorkerStepCountsLinksAndDegradesAnIncompleteLinkLeg`,
`TestAnEmptyAtlassianTeamSearchIsADegradedLegNotSilence`, `TestAJiraProjectLinkThatIsNotWrittenNamesItsTeam`,
`TestATeamWithAProjectLinkThatGotNoRowIsNamedUnreadable`, `TestALinkAnswerWithNoListOfLinksIsAFailedRead`,
`TestATeamSearchAnswerWithAMissingPartIsAFailedSearch`, `TestTheLinkDecoderRefusesAnAnswerWithAMissingPart`,
`TestTheTeamSearchDecoderRefusesAnAnswerWithAMissingPart`, `TestTheProjectLinkLegNamesWhyItIsNotComplete`
and `TestALinkTheProviderStillReturnsIsNeverClosed` (real ClickHouse: a link with no key, an ARI this code
does not read beside one it reads, two ids, no `edges`, null `edges`, a team search with no `pageInfo`;
controls: a link that is gone and an explicit empty list are closed).

#### 0.4d A project of several teams: every active team takes the item

> **Rule of record: one main owner, lesser owners keep their own share (2026-10-12):** *"it's not
> 'equal shares', the entire history keeps one team as the main owner, and the others who have a lesser percentage
> share as the share they have."* The measure (from the ranking in section 1.1): a team's share of a
> repository is its **linked share**, the link counts per tier (`native`, then `explicit_text`, then `heuristic`); the
> team with the largest linked share is the main owner and keeps `is_primary` over the whole history, and every other
> owning team gets a row with its own share. **Co-owner share floor (2026-10-15): *"Drop them if
> they're < 1%"*.** A co-owner whose linked share is below 0.01 gets no row (`teamRepoOwnershipCoOwnerShareFloor` in
> `internal/providersync/team_repo_ownership_derivation.go`); a co-owner at exactly 0.01 keeps its row, and the main
> owner (every tied main owner too) keeps its row whatever its share. The kept rows store their linked share over all
> links of the repository, dropped teams included. An open row of a dropped co-owner, and an open row that no current
> link supports, is retracted by the derivation's own diff (`diffTeamRepoOwnershipRetractions`: a replacement row
> with `valid_to` set and a newer `updated_at`, never a delete), under the retraction guard. The run logs
> `team_repo_ownership_derivation.co_owner_below_share_floor` with the count (tests:
> `team_repo_ownership_co_owner_floor_test.go`, every provider pair). **A dropped co-owner holds no share on any day
>.** The share is a measure over the whole history, so a co-owner below the floor now was below it
> on every day: its rows, the open one and every earlier closed one, are voided (`valid_to = valid_from`, the
> supersede tombstone form), not closed at the run, and as-of readers (`teamownership.OwnerSharesByRepo`, filter
> `valid_from <= asOf < valid_to`) give it nothing on any day, so a trailing recompute of a daily team table cannot write
> its share back. Logged as `team_repo_ownership_derivation.co_owner_voided`, stat `CoOwnersVoided`; test
> `TestADroppedCoOwnerHoldsNoShareOnAnyDay` (real ClickHouse, jira, linear, github and gitlab). Every other retraction
> (no supporting link left, a reassigned project) still closes at the run and keeps the history. The writer stores the share (`team_repo_ownership.share`, section 1.1)
> and the investment and quadrant readers weigh a co-owned repository by it (`teamscope.OwnerShares`,
> next to "The team review quadrant" and "Every analytics team grouping on the investment path" below). Other text
> below that says "same rank", "owners at the winner's rank" or "shared equally" about the attribution cascade
> describes the code as it is on main and does not yet implement this rule.
>
> A team-scoped read has two parts. `teamscope.RepoCondition` says WHICH repositories the team owns
> (membership: a listing, a per-entity read, a median or a rate, which is a property of the repository and not a
> quantity split among its owners). `teamscope.RepoShare` says HOW MUCH of a repository the selected teams hold, the sum
> of their own shares, and a reader that SUMS a measure over the scope multiplies each repository's measure by it: the
> Investment page's breakdown, theme effort and sunburst, the Home investment-by-theme tile, the investment flow of the
> sankey, and the summed repository metrics of Home and Explain (deploy frequency, code churn). A co-owner holding
> 0.4 of a repository reads 0.4 of it, a tied owner its equal half, and the owners of one repository together read it
> once. An owner with no measured share (`provider_access`, `native` or `manual` rows) is the known limit: the owners
> of that repository split it equally.
>
> **The daily team tables read the owner shares too.** `teamownership.OwnerSharesByRepo` is the one Go
> reader of "who owns a repository": the main owner (every tied team of a full tie) first, then every lesser
> owner, each with its own share (`team_repo_ownership.share`, the largest non-NULL share of the team's open rows,
> divided by the sum over all owners; equal where any owner has no measure; no rounding, threshold or cap in the reader; the writer's co-owner floor above decides which rows exist).
> `AuthoritativeOwnersByRepo` is the same read cut to the main owners. A caller picks its rule by the kind of measure:
> - **A TestOps rate and the counts beside it** (the pipeline, test and coverage measures of the analytics series, breakdown and sankey, and the scoped TestOps tiles, including the release confidence, quality drag, pipeline stability and quadrant reads of `testopsRisk`) read the owners at the request, by the same ownership rule as every team scope (`teamscope.RepoCondition`), and take a co-owned repository IN FULL for each owner team, never at its share: a team's rate is the sum of the numerators over the sum of the denominators of its owned repositories, and the case and run counts shown beside a rate are sums over the same owned repositories, taken unscaled, so the count always describes the repositories the rate describes. The series of a team and its scoped tile are therefore one number. The organization series counts each repository once, never the sum of the team series. Every day of a window is attributed to the owners as of the request: a repository that changed owner reads under its owner today for the whole window.
> - **A team that owns no repository** answers empty with a reason of its own, `filterEmptyReason` = `team_owns_no_repository`, on the analytics answer, `testopsTestWindow`, `testopsJobFailures` and `testopsRisk`. The server sets it when the selected teams (a team scope, `scope.level` TEAM or `teamIds`) hold no repository of the organization as of the request, by the same ownership rule (`teamscope.RepoCondition`); several teams count together, so one owning team clears it. It is one value for the whole answer and a client never derives it. A team with one or more owned repositories and no rows in the window gets no reason: that stays the empty-window state. A request with no team scope gets none, and the organization series is read as before (under a team scope it reads that team filter, so it is empty too). A series is never zero-filled and a window rate stays null: the reason says why, it does not replace the missing value with 0. The statement behind it is sent only when the operation selects `filterEmptyReason`. The analytics reason is set only when every sub-request of the batch reads repository ownership (a TestOps measure off the investment path, or an investment-path read); a batch that holds a read of the stored team column, a sankey or a flow matrix gets no reason (a named limit, pinned by `TestResolveSelected_MixedBatchWithAStoredTeamColumnReadHasNoReason`). Asserted on real ClickHouse by `TestTeamOwnsNoRepositoryOnARealClickHouse`.
> - **A TestOps P95 duration or the queue time** (PIPELINE_DURATION_P95, TEST_SUITE_DURATION_P95, PIPELINE_QUEUE_TIME of the analytics series, breakdown and sankey) is pooled over the raw runs (`ci_pipeline_runs`) or suites (`test_suite_results`) of the repository-days the daily writer computed, never a mean of the stored per-repository-day values: a P95 is one 95th percentile over every run of the team, repository or organization in the bucket, and the queue time is the mean of the queue samples (their total seconds divided by the number of runs with a queue sample). The owners are read at the request by the same rule as the rates, and a co-owned repository counts WHOLE for each owner team: all its runs are in each owner's pool, never a share. The organization series pools each run once, under the request's repository and team filters, never a mean of the team series. A pooled read is bounded (`analytics.TestopsPooledMaxRowsToRead`); past the bound the answer is unavailable (code `UNAVAILABLE`, reason `testops_pooled_read_bound`), never a partial value.
> - **An additive measure** (a sum over repositories) takes each owner at its share. `team_cognitive_load_daily`
>   does so: the pull-request interruption load, the review request load and the context-spread count are the sums
>   of the repository values times the owner's share, and the after-hours and weekend ratios are recomputed from the
>   share-weighted commit counts. The counts of repositories and authors stay whole. `team_complexity_daily`
>   (lines of code, cyclomatic total, the two function counts) and `team_metrics_daily` (the commit, after-hours and
>   weekend counts, written per team and repository by the wellbeing executor) do the same since migration 124
>: their counter columns are Float64, a co-owning team holds a fraction of a count, nothing is
>   rounded, and the ratios are recomputed from the weighted sums. The cognitive-load executor reads
>   `team_metrics_daily` per repository and sums the rows of one generation, so the owners' shares of a repository
>   (which sum to 1) give the whole repository back before the cognitive-load share is applied once.
>   `ai_impact_metrics_daily` does the same since migration 128: its twelve count columns are
>   Float64 and the AI impact GraphQL count fields are `Float!`. A pull request that the ownership read gives to a
>   team counts in that team's rows at the owner's share (`total`, `merged`, the bucket counts, rework, follow-up
>   commits, reverts, test-gap pull requests, and the leverage pull-request component; incidents are not shares, see below); the ratios, the
>   averages (cycle time, reviews per pull request) and the baselines are the repository's own and are never scaled,
>   so a lesser owner reads the repository's rates and a fraction of its counts. The readers that add rows (the impact
>   summary, the comparison, the risk breakdown, the review load) add the fractions and weight the averages by them.
>   An incident is not a pull request and is not split by ownership share: it counts
>   once, for one team, on one row, so `incidents_count` is always a whole number and, over every row of a
>   repository and day, adds up to the incidents that started that day. The team is the first of:
>   1. the team the incident source names: the owning team of the incident's service, a provider reference mapped
>      through the team catalog (the active team of the organization with that provider and `native_team_key`). A
>      reference that is not in the catalog, or names several teams, names none; it is never matched by equality with
>      a team id;
>   2. the team that owned the triggering pull request: the pull request of the deployment the incident is linked to
>      (`work_graph_deployment_incident_edges` of the best tier, native > explicit_text > heuristic, then
>      `deployments.pull_request_number`), owned by the primary team of the work item linked to it in
>      `work_graph_issue_pr` (best tier only: a native link shadows a lower one, for the owner and for the pull request's
>      AI bucket and work type alike, and the day's pull request facts read the same best-tier link, so an incident and its triggering pull request share one row; the work item's attribution row of the pull request's own repository wins, and
>      rows of other repositories count only when they all name one team; a pull request whose best-tier links name no
>      team or several has no owner);
>   3. the main owner of the repository. Among tied main owners the incident goes to the tied team that owned
>      the most recently merged pull request of the repository before the incident started, else to the lowest team
>      id. A repository no team owns keeps its incidents in its no-team rows.
>      An incident whose service maps to several repositories is one incident: it sits on the repository of its
>      triggering pull request when the service maps to it, else on the lowest repository id the service maps to, whichever
>      partition computes the day, so it is counted once. `ai_impact` runs after `work_item_attribution` and
>      `work_graph_edges`, whose rows it reads.
>
>   The row is the triggering pull request's own (team, repository, `work_type`, AI bucket). An incident without a
>   triggering pull request has no AI evidence: it sits on the `human` bucket with `work_type` `incident` (a value of
>   the work item type enum). Every other row of the repository and day carries 0 of it, a team that attribution rows
>   name but that owns neither the triggering pull request nor the repository takes none, and a group with no pull
>   request of the day gets an empty row so the incident still counts. `incident_drag_rate` is the row's incidents over
>   the row's merged pull requests (it was the repository's incidents over the group's). The source's team reference is mapped only through the team catalog; no Postgres mapping bridges the two.
> - **The share is the weight of a repository in a team's aggregate.** `compounding_risk_daily`
>   (team scope) gives every owner, main and lesser, a row. Its additive columns are the pooled review-window counts
>   (`merged_prs_30d`, `reviewed_prs_30d`, Float64 since migration 124): the sum over the team's repositories of the
>   repository's count times the owner's share. Its intensive columns are the six raw inputs (`rework_churn`,
>   `complexity_delta`, `bus_factor`, `ownership_gini`, `single_owner_ratio`, `review_latency_p90h`) and, derived from
>   them, the four norms, `compounding_risk` and `severity`: each input is the share-weighted mean over the team's
>   repositories (only over the repositories that carry that input), and the norms, the score and the severity are
>   recomputed from those inputs with the same formula. `review_share_30d` is reviewed over merged of the weighted
>   counts. A share is never multiplied into a score, a norm, a mean or a percentile: a team that owns one repository at
>   0.3 reads that repository's intensive values and score, and only its counts are fractional (risk intensity is a
>   property of the repository; the share scales exposure counts). A sole owner of every repository it owns (share 1)
>   is unchanged, bit for bit. Resolved through `teamresolve.ResolveOwnerSharesThenPatterns`.
> - **A table with one row per repository** (the four TestOps families, one row per organization, repository and
>   day) stores the main owner only, as of the end of the day; a full tie stores the first tied team by rank. A second team has no row to live in, so the analytics series, breakdown and sankey do not group or filter by that stored team: they take the owners at the request (see "A TestOps rate and the counts beside it" above). The benchmarking job takes its team series from the owners at the run instant, like the analytics series. The AI report charts of the pipeline, test and coverage tables take the owners at the report run too, a co-owned repository whole for each owner: the duration and queue charts over the raw runs, the counts, rates and coverage values over the stored rows (`repositoryOwnedTables` in `internal/jobs/report/pooled.go`).

A project (a Jira space connected to several Atlassian teams, a Linear or GitLab project with several owning
teams, any provider) can belong to more than one team. An item of such a project is the work of EACH active
team that owns the project, not of the first team by id. The item's own native team still wins over its
project (section 0.1): a native team key gives one team.

- **Where it is decided.** One shared seam in `internal/teamattribution/cascade.go`, the same for every
  provider: a project key maps to every ACTIVE team that holds it (`projectKeyTeams`, catalog order
  (provider, id)). `IssueProjectCandidates` gives an `issue_project` candidate for each holder of the key for
  the item (section 0.4e): the first is the primary, the others are co-owners. A key string held by a team of
  another provider does not make that team an owner of the item's project (a team reaches an item only through
  ownership of its project), so it takes no row. `project_ownership` facts are
  looked up by the item's provider. When the winning source of an item is `issue_project`, `project_ownership`
  or `repo_ownership`, every other team of that source is a co-owner, at ANY rank (`projectCoOwners`: every owning team of the project or repository gets a row of the item, the rank decides only which ONE is
  the primary row). A repository owner beside the main owner (a co-owner fact, `is_primary = 2`) is never the
  primary row, even when it outranks a `provider_access` grant by specificity: it is a co-owner row. A repository
  with several main owners (a full ownership tie) attributes its items to each of them, and so
  does a repository or project whose top owners tie at equal rank (`specificity`, `priority`) with no main row
  (`is_primary = 1`), such as two `provider_access` grants (a tied rank): every tied
  owner is an owner, the first by the cascade's deterministic order (`RankDerivationCandidates`) is the primary row
  and the others are co-owner rows, so a donor's team of that day is any tied owner (the attribution matrix,
  `tiedOwnersAt`). No new tie-break picks one of them; that would be a data decision. An empty
  team id, a membership source and `native_team` give no co-owner. Pinned by `TestEveryOwnerOfTheProjectIsACoOwner`,
  `TestEveryOwnerOfTheRepositoryIsACoOwner` and `TestLoadReposCarriesCoOwnerRows`. An
  inactive team takes no row (section 0.4c).
- **The values of `work_item_team_attributions.is_primary`** (`AttributionNotPrimary`, `AttributionPrimary`,
  `AttributionCoOwner`; the column is `UInt8`, no migration):

  | value | meaning | who reads it |
  |---|---|---|
  | `0` | a candidate the cascade found and did not choose (provenance only) | the provenance list |
  | `1` | the ONE primary row of the item: the winner by rank, the same team as before this change | every organization-level reader, the daily rollups and their inputs, the one-team-per-work-unit votes (`is_primary = 1`) |
  | `2` | a co-owner: another active team that owns the item's project at the winner's rank, with its own source and evidence | team-scoped and team-grouped reads only (`is_primary IN (1, 2)` with a team filter, or a query that gives each team its own row, point or node) |

  An item has exactly one `1` row, so an organization total counts it once. A team view (a filter on one team)
  and a team(s) view (a filter on several teams) read `IN (1, 2)` and show the item under each of their teams
  that owns it. A team-grouped view (one row, point or node per team, not summed into an organization total)
  also reads `IN (1, 2)`. The team cycle/throughput quadrant is the exception that weighs: it splits the item among
  its teams, see "The team quadrants weigh by owner share" below. Team-scoped and team-grouped readers today: the issues drilldown with a team scope
  (`internal/queryapi/drilldown/issues.go`), the aggregated-flame throughput with a team
  (`internal/queryapi/aggflame/clickhouse.go`), the team cycle/throughput quadrant
  (`internal/queryapi/quadrant/quadrant.go`, one point per team), the TEAM and REPO flow-matrix dimensions
  (`internal/queryapi/analytics/flowmatrix.go`: a node per team; repository pairs joined through the team) and the
  work-item half of the landscape (`ic_landscape_rolling_30d`, one point per team and person, through the team split
  of `work_item_user_metrics_daily`).
  Readers that stay on `= 1` although they name a team: the organization flame (a breakdown of the
  organization total by primary team), the daily rollup inputs and the investment team-repository donors
  (one team per item, section "Known limit" below), and the one-team-per-work-unit votes
  (`internal/queryapi/workgraph/teamattribution.go`, the
  investment explanation's majority team). GraphQL `isPrimary` is `true` for `1` only.
- **The census.** `TestWorkItemTeamAttributionIsPrimaryPredicateCensus` reads every production Go file that
  names this table and fails on any `is_primary` form other than `= 1` and `IN (1, 2)`: `!= 0`, `> 0`, a bare
  truthy flag, an aggregate over it, or Go code that reads a scanned flag as not-zero. `IN (1, 2)` is accepted
  only in a package-level const. Per package (`go/ast`), the census then follows every use of a source: a
  template const that reaches a source is checked as one query (a team-scoped source needs a team grouping
  or a team filter; a primary source with either fails); in a function, a team-scoped source is named in
  the then branch of `if <team> != ""` / `if len(<team>) > 0` (a team variable, or the result of a package
  function that returns a team filter), or the function's query always groups by team and reads no primary
  source; a primary source in a query that groups or filters by team needs that bound team branch (it is
  then the organization path). The two work-unit votes are an allowlist with a reason; a stale entry fails. A primary source const whose
  own query groups or filters by team fails too.
  "Groups by team" is read from the SQL text: a `GROUP BY` and a joined team column (`t.team_id`) or
  `toString(team_id)`, outside the newest-`computed_at` fence. A new reader must take one of the two forms. The census reads SQL text in Go files; it does
  not see an `is_primary` alias read later in the query or a Go `bool` scan of the column.
- **The write dedupe.** Each producer collapses rows that share the sort key `(repo, item, team, source)` before
  the insert (`workItemAttributionSortingKeyDedupe` in `internal/jobs/metrics/remaining`,
  `githubWorkItemDerivedSortingKeyDedupe` in `internal/providersync`, also for the readback expectation). The
  newest `computed_at` wins; at one version both break the tie with ONE shared function,
  `teamattribution.AttributionRowPreference`: `1`, then `2`, then `0`. A team that owns the project through
  two ownership facts at the top rank gets one `2` row and one `0` row under one key; the preference keeps
  the `2` row.
- **A team that moves between 1 and 2.** The table is `ReplacingMergeTree(computed_at)` ordered by
  `(org_id, repo_id, work_item_id, ifNull(team_id, ''), source)`; `is_primary` is not in the key. A team whose
  row goes from `1` to `2` (a new team ranks first) keeps the same key, and the newer `computed_at` replaces the
  row. The readers in this repository also fence each (repository, item) to its newest `computed_at` (§0.8); the context-fabric
  readers read `FINAL` with `is_primary = 1` and rely on that key replacement only (a `2` row never reaches
  them). Before a merge both versions are stored; `FINAL` and the fence read the new one.
- **A team that leaves the project.** Its old co-owner row keeps its own key `(…, team, source)`, so no newer
  row replaces it and it stays stored. The next attribution run of the item (the daily run, or the remaining
  backstop that re-attributes the scope on a `team_project_ownership` change and the organization on a
  `teams` change) writes the item's rows with a newer `computed_at` and without that team. The team-scoped
  readers fence each (repository, item) to its newest `computed_at`, so from that run on the old row is not read. Until that
  run the team still shows the item; the organization total is not changed at any time (the old row is a `2`).
- **Known limit: the daily rollups show the item under one team.** The rollup tables
  (`work_item_metrics_daily`, `work_item_state_durations_daily`, `work_item_cycle_times`,
  `issue_type_metrics_daily`, `work_item_completion_daily`, `work_item_user_metrics_daily`) are sums keyed by one
  `team_id`. Their writers keep the primary team (`Resolve()` and the `is_primary = 1` loaders
  `LoadWorkItemPrimaryTeamAttributions` / `loadWorkItemScopeAttributions`), so organization totals do not
  change. A rollup-based team view shows a co-owned item under its primary team only, until the rollup rows
  carry the team set with one organization-counted row per set. `work_item_metrics_daily` and
  `work_item_state_durations_daily` carry it: their team rows (`row_view = 'team'`) count each item of the org set once for its primary team
  (unassigned too) and once for every other team of any live copy of the item (a copy that passes the day predicate of the org winner read)
  (`workitemmetrics.FanOutToOwningTeams`), under the work scope of the item's org row; a state-duration team row holds the
  full hours and items of each item its team owns (an item is not split between its teams); a team reader takes them
  through `rowview.TeamSource`, which prefers a live team row to the org row of the same key. A reader grouped by team
  (one row per team, with no team or a team set: the Home driver rows of the summary sentence and the signal captions,
  the explain contributor and driver rows, the benchmarking job's team series, the flow opportunities of each team with no team named, a report chart grouped by team) reads the same team view, so the row of each team is that team's one-team
  read. The value of no team keeps the org view (each item once). The `work_item_metrics_daily` writer stores the team-set rows
  (`workitemmetrics.KeyByOwningTeamSet`, same compute as the org view over the same items, same insert block and stale-key
  retraction): each item of the org set once, under the set of its owning teams (an unassigned primary team is left out of a set
  that has another owner), forward only from the day it is computed. The value of a team set (Home, explain, the operating review's work items and state durations, the sankey expense and state counts, the capacity
  and throughput forecasts) reads the
  team-set rows (`row_view = 'teamset'`, key = the sorted owning team ids joined by U+001F) through
  `rowview.ServedTeamSetSource`: an item counts once when any team of the set owns a live copy, also when its primary
  team is outside the set. A (day, provider, work scope) with no live team-set row (a day before the team-set writer,
  or retracted team-set rows) reads the org form, the org rows of the set's teams. A non-additive measure (cycle time
  p50, average WIP) is averaged over the team-set rows, one per owning set: approximate, as over the org rows. A report chart
  filtered to several teams and not grouped by team reads the same rows through `rowview.TeamSetSource` (the job form: the
  chart's own org_id filter), from the next report run after the team-set writer. The work item cycle, lead and WIP age
  percentile charts do not read these rows: they pool the items (`internal/jobs/report/pooled.go`, metrics definitions). A
  forecast read of each key's newest day (backlog, current WIP, WIP ages) chooses the form per (provider, work scope)
  over every row it reads (`rowview.ServedTeamSetPick`), so an org key's day before the team-set writer never adds
  to a team-set key's newest day. Both forecasts serve `doublySeen` for a team set: per day of the throughput history,
  the completed items that two or more teams of the set own; a day of the org form has no entry. So the
  per-team rows can sum above the set / org value: a co-owned item counts once in each of its teams' rows. Linked-issue inheritance (section 2) also
  passes the primary team only. One exception holds the team set: the `team_split_*` arrays of a
  `work_item_user_metrics_daily` row, which the work_item family fills from one more read,
  `loadWorkItemScopeTeamSets` (`is_primary IN (1, 2)`, one row per item and team), for the landscape only; the row's
  `team_id` label and its counts keep the primary team.
- **The team review quadrant reads repository ownership.** At the team grain the quadrant's
  `user_metrics_daily` metrics (review load, review latency, and churn, which the churn/throughput pair reads at the
  repository grain unless `scope_type=service`) group a row by the team that owns its repository now
  (`teamscope.OwnerShares`, active teams only), never by the row's stored `team_id`: that id is the PERSON's
  membership team. A team's review load and review latency
  are the reviews in the repositories the team owns, not the reviews by its members. A repository with no owner is no
  team's point. Selected teams narrow the owners, after the shares are computed over every owner. Asserted on real
  ClickHouse by `TestTheTeamReviewQuadrantGroupsByTheRepositoryOwner`.
- **The team quadrants weigh by owner share.** A co-owned unit is split among its owners
  so the team points conserve the organization's total (the sum of the additive axis over the team points equals the
  organization's count) and a sole owner reads the unweighted value.
  - Review load x review latency: each `user_metrics_daily` row of a repository has the weight `owner_share` of the
    owning team (the shares of one repository's owners sum to 1). The load is the sum of reviews x share over the sum,
    over the distinct reviewers of the team's point, of the reviewer's largest share in it; the latency is the
    share-weighted mean over the rows that carry a latency. Asserted by
    `TestTheReviewQuadrantTeamPointsWeighEachRowByOwnerShareAndConserveTheOrgReviews`.
  - Cycle time x throughput: the attribution row has no share column, so an item's weight for a team is the team's
    `owner_share` of the item's repository, renormalised over the item's teams so the weights of one item sum to 1. A
    team that does not own the item's repository (a project-only co-owner) holds no repository share: no weight is
    invented and the item's teams split it equally. An item of one team weighs 1. Throughput is the sum of the item
    weights over the team's distinct items; cycle time is the weighted mean over the items that have one. Asserted by
    `TestTheCycleThroughputTeamPointsSplitAnItemByOwnerShareAndConserveTheOrgTotal`.
  - Churn x throughput at the team grain (`scope_type=service`, the one route that serves a team-keyed churn, read by
    the Landscape Teams tab; the org and team scopes force the repository grain): churn is additive, a
    team's churn is the sum over its repositories of the repository's churn x the owner's share. Scope ids sent with `scope_type=service` on the quadrant are ignored: `service` selects the team grain, not a service.
    Throughput on that route stays the rollup's team. Asserted by
    `TestTheTeamChurnQuadrantSumsEachRepositoryTimesOwnerShareAndConservesTheOrgChurn`.
  - Known limit: owners whose team is inactive hold a share that no point shows, so the organization's units in a
    repository with an inactive owner are partly in no point.
- **`user_metrics_daily.team_id` is a membership label, NOT team attribution; ownership-based team answers must not read it.** The row the finalize step writes for a person holds the person's first team membership on the day, else `unassigned`: the git row is always written with `unassigned`, and the IC finalize step puts the membership team over it. Limit: a person who is a member of several teams gets only the FIRST of them, in the rank order of the attribution (primary first, then the more specific, then the lower priority number, the newer row, the team id); the other teams are not in the column. The rank applies after the teams whose newest row is inactive are left out: the next active membership is taken, else `unassigned`. This is the rule of a live row the finalize step writes; a retraction row (the row of zeros of the stale-key rule) carries the `team_id` stored on the row it retracts. The column is a label, never team attribution. A team answer takes its team from repository or project ownership (for a per-person table, through `repo_id` and the owner shares), never from this column. The AI analytics reviewer concentration (`aiReviewLoad`) and the cognitive load reader follow this rule: a team scope is the repositories the team owns (`teamscope.HeldRepoIDs`), and the census `TestNoAIAnalyticsOrCognitiveLoadReaderScopesUserMetricsDailyByTeamID` (`internal/queryapi/aianalytics`) fails on a read of `user_metrics_daily` in those packages that filters `team_id`. The recommendations review-concentration rule follows it too: its reviewer Gini reads the reviews given in the repositories the team owns at the window end (`teamownership.OwnedRepoIDs`, the same repositories as its review latency), by anyone, and a co-owned repository counts whole in each owner team. A team that owns no repository has no Gini (no read is made), so the rule does not fire for it. The census `TestNoRecommendationsReaderScopesUserMetricsDailyByTeamID` (`internal/jobs/metrics/remaining`) fails on a read of `user_metrics_daily` in that package that filters `team_id`. The AI report charts of the 32 per-person metrics take the team from the owners of each row's repository at the report run, a co-owned repository whole for each owner (`repositoryOwnedTables` in `internal/jobs/report/pooled.go`); the two work-item metrics, whose rows hold no repository, are not applicable to a team.
- **The person quadrant reads only that person's own rows.** At the person grain the quadrant resolves the
  person id to the person's identity strings and binds each read (`user_metrics_daily.identity_id`,
  `work_item_user_metrics_daily.user_identity`) to them. There is no membership-team lookup (`identities.team_ids`) and
  no cohort: the response holds no other person's identity or points, and a person with no rows gets an empty point list,
  never the organization. Asserted by `TestGoldenPersonScopeOwnRowsOnly`.
- **Known limit: the team of a work unit follows one team per work unit in the work-unit team list.** A co-owner
  team sees the item in the item views (the issues drilldown, the aggregated flame, the team quadrant, the flow-matrix
  TEAM and REPO activity). The GraphQL work-unit team list (`workUnitTeamAttributions`) takes the team from the
  work-unit vote over the items' primary rows (`resolveWorkUnitTeamAttributions`): one team per work unit. The census holds
  every reader of the vote's team to a named list (`workUnitVoteConsumers`); a new reader must be classified there,
  and a stale entry fails. Every **analytics team grouping on the investment path** reads repository ownership instead
: the TEAM dimension of the sankey (the Investment flow), breakdown, timeseries and the flow matrix, and
  the flow matrix's team bridge, all through the one `ut` context of `investmentContextFor`. So do the **team scope**
  of the analytics theme readers and the investment-path sankey `teamCoverage` (the
  non-investment path, `useInvestment` unset or false, still counts the `team_id` of `work_item_completion_daily`): a
  unit is in a team's scope when the team owns one of the unit's repositories (`teamscope.RepoCondition` over
  `team_repo_ownership`; `AnyTeamRepoCondition` for the coverage), and a repository scope reads the unit's repository
  rows (`teamscope.UnitScope`), with effort allocated per repository.
  The grouping's team is the owner of the repository of each effort row (`teamscope.OwnerShares`, the same ownership
  statement; an ownership row with an empty team id owns nothing): a repository with no owner is `unassigned`; a
  repository owned by several teams is **shared by linked share** among its owners (the stored
  `team_repo_ownership.share` of each owner, the largest non-NULL share of its open rows, divided by the sum over ALL
  owners of the repository; the main owner keeps its own share and each lesser owner its own lesser share, never an equal
  split; a full tie is stored as equal shares and reads equal; a single owner holds the repository whole;
  when any owner of the repository has no measured share (NULL: a `provider_access`, `native` or `manual` row, or a row written
  before migration 122) or the shares sum to nothing, no weight is invented and the owners of the repository split equally),
  so the THEME and REPO nodes keep their totals; under a team scope the owner rows are narrowed to the teams in view
  AFTER the shares are computed over every owner, so a selected co-owner reads its own share of a
  repository, never the whole of it, and the selected teams of one repository together read it once. The unassigned share of the flow equals `1 - teamCoverage` except for a unit that touches an owned and an
  unowned repository: the coverage assigns that unit whole (a per-unit flag), the flow splits its effort by repository.
  See [Investment data model](../../reference/data-models/investment.md).
Tests: `TestAProjectOfSeveralTeamsAttributesTheItemToEveryActiveTeam` and
`TestOnlyOwnersAtThePrimaryRankAreCoOwners` and `TestRepositoryAndNativeTeamHaveNoCoOwners` and
the section 0.4e tests (the cascade, every provider);
`TestAnItemOfAProjectOfSeveralTeamsIsWrittenForEveryActiveTeam` (real loaders, real writer, real
ClickHouse, every provider; a team that moves from 1 to 2 with merges stopped);
`TestACoOwnerWithTwoOwnershipFactsIsStoredAsACoOwner`, `TestAKeyOfAnotherProvidersTeamIsNeverStoredAsACoOwner`
and `TestATeamThatLeavesTheProjectHasNoCoOwnerRowAfterTheNextRun` (the same real path);
`TestTheAttributionWriteDedupeKeepsACoOwnerRowOverAProvenanceRow` and
`TestTheWriteDedupeKeepsACoOwnerRowOverAProvenanceRowOfTheSameKey` (both write dedupes, both batch orders);
`TestAStaleCoOwnerRowIsNotInTheTeamView` and `TestAStaleCoOwnerRowIsNotInTheTeamFlame` (the fence of the two
team-scoped readers);
`TestTheTeamQuadrantCountsAnItemOfAProjectOfTwoTeamsForEachTeam` and
`TestTheTeamFlowMatrixCountsAnItemOfAProjectOfTwoTeamsInEachTeamNode` (the team-grouped readers, rows from the
real producer, every provider);
`TestAnIssueOfAProjectOfTwoTeamsIsInEachTeamsViewAndOnceInTheOrgView` and
`TestThroughputOfAProjectOfTwoTeamsCountsInEachTeamAndOnceInTheOrg` (team A, team B, team(s), inactive team C,
organization once and equal to the store without co-owner rows);
`TestTheDailyAttributionReadersIgnoreACoOwnerRow`; `TestWorkItemTeamAttributionCoOwnerRowIsNotPrimary`.

#### 0.4e A key string is not a link across providers

`native_team` and `issue_project` resolve a key string (the item's native team key; its scope and project keys)
to the teams that hold it, as their id, their `native_team_key` (section 0.4f) or in `project_keys`. A team reaches an item only through ownership of
the item's project, and a key string held by a team of another provider is not that ownership. So both tiers
read the holders of a key through ONE shared function, `keyHoldersOfProvider` in
`internal/teamattribution/cascade.go` (it applies `teamsForItemProvider`), the same for every provider:

- The holders of a key for an item are the ACTIVE teams that hold it whose `provider` equals the item's
  `provider` (both trimmed, as `AttributionMapKey` compares them). When no such team holds the key, the holders
  are the ACTIVE admin teams that hold it: teams with an empty `provider`. Admin create
  (`teamsidentity.Store.CreateOrUpdateTeam`) and admin import (`teamsidentity.Store.projectTeam`, which copies
  the discovered provider team's `associations.project_keys`, section 0.4a) write `provider = ""`. A team of
  another provider is never a holder. An item with an empty `provider` takes the admin teams only.
- The admin fallback is per key, and it is a key tier: an admin holder takes `issue_project` (rank 1) or
  `native_team` (rank 0), so it outranks a `project_ownership` fact of a team of the item's provider when no
  team of the item's provider holds the key. This is as on main, where the first holder of any provider took
  the row.
- `native_team`: the first holder in catalog order (provider, id). When the key has no holder, there is no
  `native_team` candidate.
- `issue_project`: the item looks up its scope key, then its project key; the first of these keys that has a
  holder decides (an admin holder of the scope key decides before a team of the item's provider that holds
  only the project key). Each holder of that key gives a candidate: the first is the primary, the others are
  co-owners (section 0.4d). When neither key has a holder, the tier gives no candidate and the cascade goes on
  to its next source (`project_ownership`, then the sources below it), as it does when no team holds the key
  at all.
- Teams are (provider, id): a team of another provider with the same id that holds the same key does not hide
  the item's own team from the key, and an inactive team of another provider with the same id does not drop
  it (`dropInactiveTeamCandidates` picks the team a candidate id means with the same `teamsForItemProvider`).

**Every tier that reads a key string.** The cascade tiers that pick a TEAM by a key string held in `teams`
(its id or `project_keys`) are exactly `native_team` and `issue_project`; both read `keyHoldersOfProvider` and
nothing else reads `projectKeyTeams`. The other key lookups of the cascade are not key-string holders:

- `project_ownership`, `repo_ownership`, `assignee_membership` and `author_membership` read ownership and
  membership facts keyed by `AttributionMapKey(provider, key)`: the fact's provider is part of the key, so
  they are same-provider by construction.
- `linked_issue` resolves an `extkey:` dependency target (a real `work_item_dependencies` row) to the one
  linear or jira work item with that key (a key held by two items is ambiguous and dropped) and inherits that
  item's primary team. It links an issue, not a team, and crosses providers on purpose (section 2).
- `manual_fallback` with scope `issue_key_prefix` is an explicit admin record and is provider-neutral by
  contract: a rule matches the item's issue-key prefix whatever the rule's `provider` (the other scopes need
  the rule's provider to be empty or the item's). The row stores a bare `team_id` (its `provider` column is
  the scope's provider, part of the row's replacement identity). The team it names is decided for the item in
  this order:
  - (a) an ACTIVE team of the item's provider has the id: the row binds to that team and takes its name;
  - (b) else an ACTIVE admin team (empty `provider`) has the id: the row binds to that team and takes its name;
  - (c) else the row stays provider-neutral, exactly as on main: the rule's `team_id` and the rule's
    `team_name` (the id when the name is empty), kept only when no team of ANY provider with the id is
    inactive, else the rule gives no candidate. A team of another provider never gives the row its name, also
    when it is the only active team with the id. `TestAManualFallbackThatNoActiveOwnOrAdminTeamHoldsIsServedAsOnMain`
    enumerates every catalog of case (c) for the four providers and asserts main's rows; it passes on main's
    code unchanged.
  An id that no catalog row has stays as the rule names it (unknown, not inactive). Rows that differ from main:
  an inactive admin team and an active team of the item's provider with the same id give the item's team
  (main gave no candidate); an inactive team of the item's provider and an active admin team with the same id
  give the admin team (main gave no candidate); a row bound by (a) or (b) carries the bound team's name (main
  carried the rule's name).

**Effect on stored rows.** Before this change, the first active holder of a key by (provider, id), of any
provider, took the row. An item whose key a team of another provider (or an admin team) also held could
therefore have that team as its primary (`is_primary = 1`). From the first attribution run after this change,
such an item has its primary on a team of its own provider; when no team of its provider holds the key, on an
admin team that holds it; else on the next source. An item of a team whose id an inactive team of another
provider shares is attributed to its team again (before, it was dropped). Each item still has exactly one primary row, so organization totals do
not change. Per-team totals move: the daily rollups keyed by the primary team (`work_item_metrics_daily`,
`work_item_state_durations_daily`, `work_item_cycle_times`, `issue_type_metrics_daily`,
`work_item_completion_daily` (which replaced `investment_metrics_daily`), `work_item_user_metrics_daily`), the primary-team views and the one-team-per-work-unit
votes move such items from the other provider's team (or an admin team that a team of the item's provider
outranks) to the team of the item's provider, to an admin team, to a `project_ownership` or lower source, or
to `unassigned`.

Tests: `TestIssueProjectPrimaryIsATeamOfTheItemsProvider`,
`TestAKeyHeldOnlyByOtherProvidersGivesNoKeyTierRow`,
`TestAnAdminTeamHoldsTheKeyOnlyWhenNoTeamOfTheItemsProviderDoes`,
`TestTheProviderMatchIsTrimmedAndAnItemWithNoProviderTakesAnAdminTeam`,
`TestTheFirstKeyHeldByATeamOfTheItemsProviderDecides`, `TestAnAdminHolderOfTheFirstKeyDecides`,
`TestATeamIDOfAnotherProviderDoesNotHideTheItemsTeam`, `TestNativeTeamIsATeamOfTheItemsProvider`,
`TestAnInactiveTeamOfAnotherProviderWithTheSameIDDoesNotDropTheItemsTeam`,
`TestAnIDOfOnlyOtherProvidersFollowsTheirActiveFlag`,
`TestAnInactiveAdminTeamIsDroppedWhenNoTeamOfTheItemsProviderHasItsID`,
`TestAManualFallbackIsBoundToAnActiveTeamOfTheItemsProvider` (the cascade, every provider against every other provider
and the empty provider); `TestProjectAndNativeKeysAttributeOnlyToTeamsOfTheItemsProvider` (real loaders, real
cascade, real writer, real ClickHouse, every provider, the admin cases included);
`TestAnInactiveTeamDropsOnlyTheTeamOfItsOwnProviderWithTheSameID` (real loader, every pair of providers);
`TestProviderTaggedTeamTwinsMatchTheFrozenAnswersForEveryProvider` (the frozen answers, written for admin teams,
also hold for a team of the item's provider).

#### 0.4f Team ids carry a provider prefix

A team is its id, and the id is unique in an organization because it carries its provider's prefix. The
`teams` sorting key is (org_id, id), without `provider`, and every reader that uses `FINAL`, `GROUP BY id` or
a bare `team_id` key treats one id as one team; so two providers must never write the same id. ONE function
builds every provider team id: `teamid.Of(provider, key)` in `internal/teamid`. It is idempotent: an id that
already carries ANY known provider key (`gh:`, `gl:`, `linear:`, `jira:`, `ms-teams:` and every `team.v1`
system prefix) keeps it, whatever system writes it, and gets no second one. A custom id with no known key gets
`<system>:`. The `atlassian:` form folds into `jira:`.

**Custom teams.** A team the web admin writes and a team the `team.v1` system `custom` pushes are
the same kind of team (an override), in ONE namespace, `custom:<id>` (`teamid.Custom`): an admin team `eng` and a
pushed `custom` team `eng` are one team, `custom:eng`, and a push and an admin write of it address that team; the
last write wins, as for any team. Both writers store a custom team with provider `""` (`teamid.StoredProvider`):
that is the provider-neutral layer of the attribution cascade (`teamsForItemProvider`, an item takes the teams of
its own provider, else the teams with no provider), so a custom team holds its project keys and its id for the
work items of every provider, as an admin team always did. A pushed custom team written before this rule has
provider `custom` until its next push.

**Origin of a team row.** Every writer names its integration (its origin), and the seam keys
a bare id by it the same way for every integration (`linear:`, `gl:`, `custom:`); nothing infers an origin from
provider `""`. `teams.provider`, `native_team_key`, `parent_team_id` and `source_id` are the row's origin. An
admin write of an EXISTING team (create-or-update, update, member writes, a drift approval, an import) addresses
that team's id and keeps its origin: an admin edit of `linear:ENG` stays provider `linear` with its native key.
Only a NEW team takes the writer's origin: a custom team for an admin create, the `provider_type` for an import
(a custom import is a custom team; native key NULL on the `teams` row, the observation row carries it).

| Writer | `provider` | `id` | `native_team_key` |
|---|---|---|---|
| GitHub team catalog | `github` | `gh:<slug>` | the slug |
| GitLab team catalog | `gitlab` | `gl:<full_path>` | the full path |
| Linear reference catalog (team row, memberships, project ownership) | `linear` | `linear:<team key>` | the team key |
| Atlassian Teams (`dho sync teams --provider jira`, the automatic Jira team import) | `jira` | `jira:<team uuid>` | the team ARI |
| External ingest `team.v1` | the source system; `""` for the system `custom` (a custom team) | `gh:`/`gl:` for github/gitlab, `jira:` for jira and atlassian (the pushed team is the native Atlassian team), `<system>:` for every other system, then the pushed `id`; an id that carries a known key stays | the pushed `nativeTeamKey`, else the pushed `id` without its prefix (`teamid.NativeKey`); NULL when the id holds another provider's key |
| Jira ops-team links (`jira_legacy` rows of `team_project_ownership`) | `jira` | `jira:<ops team id>` | n/a |
| Admin import (`POST /teams/import`) | a new team: the `provider_type` (`""` for `custom`); an existing team: its own | `teamid.Of(provider_type, provider_team_id)`: the same id as the provider's catalog; a `provider_team_id` with another provider's prefix is refused (422) | a new team: NULL (observation: `provider_team_id`); an existing team: its own |
| Admin create, update, delete, identity `team_ids` | a new team: `""` (a custom team); an existing team: its own | the write seam (`providersync.ResolveTeamID`, integration `custom`): a prefixed id as given; a bare id the one active prefixed team that holds it, else a new `custom:<id>` (409 when two hold it; an update of an id no team holds is 404) | a new team: NULL; an existing team: its own |

- `team.v1` also prefixes `parentTeamId`, and `identity.v1` prefixes its `teamIds`, with the record's system.
- The Linear team-key ownership row keeps `project_key` = the team key and `project_id` =
  `<org>:linear:<team key>`; only its `team_id` is the prefixed id. A Linear project whose owning team node has
  no key gives no ownership row (the result counts it as `ownership_teams_without_key`): the team's Linear
  uuid never named a stored team.
- A `team.v1` default `native_team_key` is the id WITHOUT its prefix: the Jira project-as-team retire treats a
  Jira team whose `native_team_key` equals its `id` as a retired project, so a pushed `jira:platform` must not
  store `jira:platform` there. An id that holds ANOTHER provider's key (for example `linear:ENG` pushed by
  `jira`) stores NULL, also when the record pushes a `nativeTeamKey`. A pushed id that is only a known prefix (`jira:`, `atlassian:`, `gh:`) is refused (`TestAPushedJiraTeamSurvivesTheJiraProjectAsTeamRetire`).
- The `jira_legacy` ops-team links are written as `jira:<ops team id>`. The first complete snapshot after the
  deploy closes the unprefixed link and writes the prefixed one (the carry moves the first-seen `valid_from`).
- Jira team discovery (`GET /teams/discover?provider=jira`) returns `provider_team_id` without the prefix, as
  before; the import adds it again.
- **Write-time refusal.** The Linear effect validators (team, membership and ownership rows) and the Atlassian
  `Write` (before any read or write) refuse a provider team id without its prefix (`teamid.Check`). The
  `team.v1` writer first prefixes a pushed id with its system (`teamid.Of`), so a bare id such as `ENG` from
  `linear` is written as `linear:ENG`; it then refuses only an id that is empty or is only a known prefix
  (`teamid.CheckPushed`).
- **One owner test for a native key.** `teamid.NativeKey(provider, id)` is the one function that tells
  whether a team id belongs to a provider and gives its native key: the key after the provider's own prefix,
  or the id itself for a bare id written before the prefix. An id with ANOTHER provider's key is refused. Every
  reader and writer that takes a native key from a team id uses it: the `team.v1` writer (NULL
  `native_team_key` for a foreign id), the cascade key index (a foreign id's `native_team_key` indexes
  nothing), the repository-ownership derivation (a `linear` row with a foreign id is not a Linear team), and
  Jira team discovery (a `jira` row with a foreign id is not listed).
- **Readers of a native key.** The cascade loads `native_team_key` (`LoadTeams`) and indexes it with the id and
  the `project_keys`, so a work item's native team key (`native_team`) and scope key (`issue_project`) reach
  the team by its native key, not by its id (section 0.4e). The repository-ownership derivation
  (`resolveWorkItemTeamID`) maps a Linear item's `native_team_key` to the id of the known Linear team with that
  native key; when two teams hold one key, the prefixed id wins.
- **Old rows.** Rows written before this change hold bare ids. The carry (below) moves them to the
  prefixed form. It runs before every write path of a prefixed team id reads or writes one (the seam below),
  and the two changes reach a deploy together, so no prefixed row is written beside an active bare row of the
  same team.

**The carry.** `providersync.CarryTeamIDs` (`internal/providersync/team_id_carry.go`) moves one
organization's bare team ids to the prefixed form. `providersync.CarryTeamIDsBeforeWrite` calls it with the
time of the call. It runs at ONE seam per write path, before the path reads or writes a team id; an error stops
the path before it writes:

- **Team catalog sync.** `providersync.CarryFirstTeamCatalogCollector` (`team_id_carry_seam.go`) runs it before
  the collector it wraps starts. Every registered collector is wrapped: the worker registry
  (`newNativeTeamCatalogCollectors`, `internal/workerservice/sync_dispatch.go`; Linear, GitHub, GitLab, and Jira =
  the project-as-team leg then the Atlassian Teams leg) that both the reference discovery and the post-sync
  team auto-import run, and the `dho sync teams` catalog verb (`buildCatalogCollector`,
  `internal/synccli/teamscatalog.go`). Both worker dispatch sites (reference discovery and post-sync team auto-import)
  refuse an unwrapped collector entry with `providersync.ErrTeamCatalogCollectorNotCarried` before they call it, so a
  collector type registered outside the registry function fails loud and does not run. A collector reads sync policies, manual memberships, fallbacks and drift
  rows by the prefixed id in its guards, and closes and opens links by it, before its first team write; a carry
  inside a writer would run after those reads and lose the bare rows' policy, members and first-seen dates.
- **Writes outside a collector**, at their entry: the external ingest sink when a batch holds `team.v1` or
  `identity.v1` records, the admin import (`POST /teams/import`), and the Atlassian Teams verb
  (`dho sync teams --provider jira`) before `atlassianteams.Write`.

`TestEveryTeamIDWriteSiteRunsBehindTheCarryCensus` (`internal/providersync`) lists every production line that runs
or builds a team catalog collector or writes Atlassian team ids, and fails on a new one. The operator verb
`dho workers providersync carry-team-ids` runs the same function (section 1.1).

**One resolver.** `providersync.ResolveTeamID` (`internal/providersync/team_id_resolve.go`) is the one
rule that turns a team id into the id a writer writes, given the integration of the caller (never inferred: a
bare id with no integration is `ErrTeamIDNoOrigin`): the carry (a team's own id, an admin team, an admin edit, a
parent) and the write seam call it. A prefixed id keeps its canonical form; an owner's (`TeamIDOwner`: a
provider's team, an import, an admin's own team the carry moves) is refused when its prefix is not the owner's.
A bare id goes, for an owner, to its integration's id; for an address (`TeamIDAddress`: the web admin) to the one
active holder, a conflict when two hold it, else a new team of the writer's integration (`custom:<id>`). A
parent resolves against the teams its id moves to, narrowed to
the child's provider when the id is not one team.

**The write seam.** A writer that takes a team id from outside, not from a provider's own key, writes
only what `providersync.KeyTeamIDsForWrite` (`internal/providersync/team_id_write_seam.go`) returns. It runs the
carry first, on the writer's own ClickHouse login: for the api that is `dho_api_ch`, whose manifest
(`clickhouse.APIPosture`) grants select and insert on every table the carry reads and writes (a
missing grant made every admin team write a 500). It then keeps a prefixed id in its canonical form and resolves a bare id to the ONE active prefixed team
of the organization that holds it (`teamid.Candidates`: every known prefix plus the id). A bare id that no
active prefixed team holds is a new custom team, `custom:<id>`, the id the carry gives an
admin's bare team: `POST /teams` with `team_id: "eng"` writes and answers `team_id: "custom:eng"`, and a later
write that names `eng` lands on it, also when a push of the `custom` system wrote `custom:eng` (one team). A
plain id that one active team holds is an edit of that team, which keeps its origin (an update of an id that no
team holds is 404). A Jira project-as-team row holds a bare id, which is no prefixed team, so an admin write that
names that id is a new `custom:<id>` team, not an edit of the row; the retire of that class (section 0.4c)
retires the row and leaves the custom team. It refuses, before any write but the carry:

- a malformed id (`teamid.Malformed`: empty, only a prefix such as `gh:` or `atlassian:`, or a prefix followed by
  only another one such as `linear:gh:`): HTTP 422;
- a bare id that more than one active prefixed team holds (for example `linear:eng` and `custom:eng`): HTTP 409;
- an import `provider_team_id` that carries another provider's prefix (`provider_type: jira`, `linear:ENG`): HTTP 422.

An admin edit of a pushed `custom:<id>` does not stop the next push of its source, which writes the team and
keeps the admin's manual members.

A read that names one team (`GET /teams/{team_id}`, `GET /teams/{team_id}/discover-members`,
`GET /teams/{team_id}/infer-members`) resolves its id with the same rule and lookup
(`providersync.ResolveTeamIDForRead`), without the carry: a prefixed id is read as given, a
bare id reads the one active prefixed team that holds it (HTTP 409 when two do), and a bare id that no prefixed
team holds is read as given, so a row the carry has not moved yet is still found and no row is a 404.

**Team uuid.** `teams.team_uuid` derives from the team id: every provider writer and the
`team.v1` sink write `uuid5(URL, "team:" + id)` at every write, the admin store gives a new team
`uuid5(URL, "team:" + org_id + ":" + id)` and keeps the stored value on an edit, and the carry writes the
writer's rule for the new id. It is not a stable identity across an id change: the admin REST `id` field
(`GET/POST/PATCH /api/v1/admin/teams*`), its only reader, changes when the team id changes. The team id is the
identity; the web admin addresses teams by `team_id`.

So a bare id never reaches a write, and a bare id of a carried team lands on the prefixed team, not on the
inactive bare row (which a write would make active again). The admin writers (`internal/api/teamsidentity`) all
call it through `keyTeamIDs` before their first read or write of a team: team create (`POST /teams`) and update
(`PATCH /teams/{team_id}`), team delete (`DELETE /teams/{team_id}`, so a bare id of a carried team deletes the
prefixed team), identity create or update (`team_ids`), the two member confirmations
(`/teams/{team_id}/confirm-members`, `/confirm-inferred-members`), the import (`POST /teams/import`, over
`teamid.Of(provider_type, provider_team_id)`), and a drift decision (`/teams/{team_id}/approve-changes`,
`/dismiss-changes`). The store refuses a bare or malformed id at its own writes too (`insertTeamRow`, and an OPEN
`team_memberships` or manual fallback row; closing a stored row is allowed). An identity that leaves a team it
names by a stored bare id (an ambiguous id the carry leaves) skips that team and logs `team_id_write_skipped`.
A refusal logs `team_id_write_refused` with the writer and the reason, never the id. The writers that build an
id from a provider's own key do not take an outside id and stay on `teamid.Of`: the native catalogs and the
Atlassian Teams write behind the carry, and the external sink (`team.v1` and `identity.v1` ids go through
`teamid.CheckPushed`, so a prefix-only `identity.v1` team id is refused as a `team.v1` id is). No team id writer
is on Postgres. `TestEveryTeamIDWriterGoesThroughTheWriteSeamCensus` (`internal/api/teamsidentity`) lists every
production line that writes a team-keyed table with its route (plain or backquoted table name, or an INSERT built
from a table variable), and every function of the admin package that writes or deletes a team id; the one listed
exception is `dho fixtures generate` (`internal/fixturescli`), which writes the frozen fixture world's rows as they
are (contrived CI data) into an organization that holds no synced data; it fails on a new writer, on an admin writer that does not run the seam before its first
write, and on a store write that does not refuse a bare id before its batch.

- **Source.** The raw `teams` rows, not `FINAL`: the newest row of each (provider, id) whose id is not empty
  and holds no known key (`teamid.HasKey`), and whose newest row is active. `teams` holds one row per id after
  a merge, so only the raw rows tell two providers' rows of one id apart.
  - A provider's team moves to `teamid.Of(provider, id)`: `linear:<key>`, `jira:<uuid>`, `<system>:<id>` for a
    pushed team.
  - A Jira project-as-team row (provider `jira`, `native_team_key` = id, not a team ARI) does not move:
    `RetireJiraProjectAsTeamRows` retires it (section 0.4c).
  - An admin team (provider `""`) moves to `teamid.Of(provider, id)` when exactly one provider's observation
    names its id (it came from that provider's import; it keeps provider `""` and its `native_team_key`). Any
    other admin team is a custom team and moves to `custom:<id>` (counted as
    `admin_teams_to_custom`), the id the write seam gives a plain admin id; when a pushed `custom` team already
    holds `custom:<id>`, that row stays (`teams_already_keyed`), takes the admin row's manual members it does not
    hold yet, and the bare admin row goes inactive: one team.
    An admin row counts only while it is the team's current row (`teams FINAL` of that id is an active admin row): an older admin edit of a team whose
    newer row is inactive is not carried, so the inactive team does not come back as `custom:<id>`. An admin
    edit of a Jira project-as-team row (the same id) stays (counted as `admin_teams_not_carried`): it is that
    row, not a Jira team, and `RetireJiraProjectAsTeamRows` owns it.
  - A new id that already has a row (`teams_already_keyed`): the moved row is not written under it, but when the
    moved row holds manual members the kept row does not, a new version of the kept row takes them
    (`manual_members_folded`), written at the stored version (ReplacingMergeTree keeps the last inserted row
    of an equal version), so a later write of its own writer stamped at or after that version still wins. Manual members are an admin's statement that no other writer restores; the kept row and
    the moved team are one team. The new version is written by `teamprovider.Restate`: ONE
    `INSERT INTO teams ... SELECT ... FROM teams FINAL` of the kept ids, which takes every column from the stored
    row in that statement (the members it gains added once, `is_active`, the oldest `created_at`, and the provider
    identity by the 0.4i rule), so a write of the kept row that commits after the carry's read, even at the same
    version, is the row it copies and is kept. The carry's read only decides what to write and counts it. A kept
    row deleted after that read is not written (the statement selects no deleted row): the delete stands, and the
    carry counts the planned rows the server did not write as `kept_teams_not_restated` (Info
    `team_id_carry_kept_teams_not_restated`, counter `dev_health_team_id_carry_kept_teams_not_restated_total`).
    The window left is the one statement (section 0.4i).
    A custom team (an admin's own or a pushed one, stored with provider `""`) carries as the ACTIVE team
    (a custom team is the admin team is the push API team): when the kept row's current version is inactive, the
    same new version of the kept row is written with `is_active = 1` (`keyed_teams_activated`), also when it
    holds every member already, so one active team holds the admin team and its members. When an admin
    deleted the kept row, that id has no team (a write under the id of a deleted team is a new team, as in the
    admin store): the custom team is written under the id as a new team, with its own values and a version
    past the delete (`deleted_keyed_teams`). Nothing is folded into a deleted row: a new version of it would
    not carry `deleted_at`. A provider's own team that moves onto an inactive or deleted row of its id leaves
    that row as it is (the provider's newer word).
  - An admin edit of a provider team (the same id, provider `""`) moves with that team; the newer of the two
    rows gives the new row's values, and the team's origin (provider, native key, parent, source) stays the
    provider row's. An admin edit of an id that two providers' teams hold is neither team: it
    moves to `custom:<id>` with its members (the providers' teams move to their own ids).
  - A custom team the carry writes is stored with provider `""` (`teamid.StoredProvider`), also a bare team an
    older push of the `custom` system wrote with provider `custom`.
  - A parent (`parent_team_id` of a team row or an observation) moves with the same rule as the row that names
    it: to the parent's team of the row's provider; for a parent id that is one team, to that team; else it
    keeps its id.
  - An id that two providers' teams hold (or a provider's team and an active Jira project-as-team row) is
    `ambiguous`: each provider's rows move to that provider's id, and the rows that name the id without a
    provider (sync policy, drift changes, `identities.team_ids`, manual fallbacks) stay.
  - An id that already holds a key is never rewritten. When the new id already has a row (a
    prefixed writer wrote it), that row is kept and the old row goes inactive; the kept row only takes the old
    row's manual members it does not hold yet (see `manual_members_folded` above), so an admin's
    members are not lost, and a custom team makes an inactive kept row active (see
    `keyed_teams_activated` above).
  - An id that is only a provider prefix (`gh:`, `linear: `, `atlassian:`) is no team of any provider:
    `teamid.Of` would give it a second prefix (`linear:gh:`). The carry leaves it, counts it as
    `malformed_team_ids` (the team rows and observations of such an id) and logs `team_ids_malformed_skipped`
    with the count on every run; the guard refuses a planned malformed id.
- **Writes.** Append-only: no `DELETE` and no `ALTER UPDATE`. Every read runs before the first write, so a
  failed read fails the carry with nothing written. The carry inserts with `optimize_on_insert = 0`: with it, an
  insert block that holds two rows of one `(org_id, id)` (the old rows of two providers' teams of one bare id,
  or of a team and its admin edit) is collapsed to one, the other provider's older active row stays the newest
  raw row of its group, and every later carry would move it again.
  - `teams`: the new row (the old row's values; `team_uuid` = the writer's rule for the new id, see "Team uuid"
    below;
    `native_team_key` = the old id when it was empty; `parent_team_id` mapped), then the old row again with
    `is_active = 0`.
  - `team_memberships`, `team_project_ownership`, `team_repo_ownership`: each OPEN row is written again under
    the new id with the FIRST `valid_from` the old id ever had for that link (closed rows included), and the
    old row is closed at the carry time, truncated to the second (a reader that keeps a row while
    `valid_to > now()`, second precision, sees it closed at once; a later `valid_from` closes it there). A row whose provider has its own bare team of that id that does not
    move (an inactive team, a Jira project-as-team row) stays. When the prefixed twin is already open, the
    old row is closed and no second open row is written.
  - `team_provider_observations`: every observation with a bare team id is written again with
    `teamid.Of(provider, team_id)` (same key, so it replaces the row).
  - `team_sync_policies`: copied to the new id unless the new id has one. The old row stays.
  - `team_drift_changes`: every field change of the old id is written again under the new id with the change
    id the drift review computes for it, keeping its status (a dismissed change stays dismissed); a pending
    change of the old id is superseded. A pending identity membership change (`entity_type = 'identity'`) of a
    team that moves is superseded and not written again: the review resolves only the changes of the teams it
    observes (the prefixed id), and its change id holds the membership row with its `updated_at`, so no later
    review could match a copy. The next review of that provider stages the conflict again under the new id if
    it is still there; in a catalog sync that is the same run, as the carry runs before the collector.
  - `identities.team_ids` and `manual_attribution_fallbacks.team_id`: the old id is replaced.
  - The team rows and then the observations are written last, so after a failure part way the old team is
    still found and a re-run moves what is left.
- **Idempotence.** No marker table. With nothing to carry, the carry is one count read and no
  write; a second run reports zero.
- **Not rewritten: computed rows.** Attribution and metric rows (`work_item_team_attributions`,
  `team_metrics_daily` and the other daily tables keyed by `team_id`) keep the old id. The full-history
  recompute that writes them under the new id is a separate step after the carry. Until it runs,
  team trend lines break at the carry.
- **Counts only.** The outcome and the log line `team_ids_carried` hold counts, never an id or a name.

Tests (`internal/providersync`): `TestCarryTeamIDsMovesEveryBareProviderTeamID` (every row class; bare count 0;
first `valid_from` kept; keyed ids and another organization untouched; a second run is zero),
`TestCarryTeamIDsMovesDriftChangesWithTheirDecision`, `TestCarryTeamIDsKeepsRowsAKeyedWriterWrote`,
`TestCarryTeamIDsSplitsAnIDTwoProvidersHold`, `TestCarryTeamIDsDryRunWritesNothing`,
`TestCarryTeamIDsFailedReadWritesNothing`, `TestTheBareIDConditionMatchesHasKey`,
`TestTeamIDCarryGuardRefusesAnUnkeyedID`, `TestCarryTeamIDsMovesAnObservationWithoutABareTeam`,
`TestCarryTeamIDsKeepsTheDecisionOfAnOldDecidedChange`, `TestCarryTeamIDsNamesATeamOnceInAnIdentity`,
`TestCarryTeamIDsMovesTheParentOfAnObservation`, `TestCarryTeamIDsClosesAFutureLinkAtItsStart`,
`TestCarryTeamIDsLeavesAnAdminEditOfAProjectAsTeamRow`, `TestCarryTeamIDsSupersedesAPendingIdentityChangeOfAMovedTeam`,
`TestCarryTeamIDsClosesALinkForAReaderOfNow`, `TestCarryTeamIDsSkipsAPrefixOnlyID`,
`TestCarryTeamIDsMovesAnAdminsOwnTeamToCustom`, `TestCarryTeamIDsLeavesAnAdminRowOlderThanItsInactiveTeam`,
`TestCarryTeamIDsResolvesAnAmbiguousParentInTheChildsProvider`, `TestCarryTeamIDsKeepsAnAmbiguousAdminEditAsTheAdminsTeam`,
`TestCarryTeamIDsMovesAnAdminTeamOntoThePushedCustomTeamOfItsID`, `TestCarryTeamIDsFoldsAnAdminEditIntoTheKeptProviderTeam`, `TestCarryTeamIDsKeepsAParentThatIsNotOneTeamOutsideItsProvider`
(`TestCarryTeamIDsSplitsAnIDTwoProvidersHold` and `TestCarryTeamIDsMovesEveryBareProviderTeamID` also assert a
second run writes nothing).
The seam: `TestTheCarryRunsBeforeTheCollectorAndAFailureStopsIt`, `TestEveryTeamIDWriteSiteRunsBehindTheCarryCensus`;
through the real collectors, `TestTheLinearCatalogReadsTheBareTeamsPolicyAndManualMembersAfterTheCarry`,
`TestTheLinearCatalogKeepsOneTeamForAnAdminTeamItNames`, `TestTheJiraProjectAsTeamCatalogKeepsTheFirstSeenOfALink`;
every registered collector (`TestEveryRegisteredTeamCatalogCollectorCarriesFirstCensus`, `internal/workerservice`;
`TestEveryCLITeamCatalogCollectorCarriesFirstCensus` and `TestTheAtlassianTeamsVerbCarriesBeforeItWrites`,
`internal/synccli`); the entries outside a collector: `TestATeamV1PushCarriesTheBareTeamFirst` and
`TestTeamIDCarryRunsBeforeAnIdentityOnlyPush`, `TestAdminImportCarriesTheBareTeamFirst`. The write seam
(`internal/api/teamsidentity`): `TestAnIdentityAssignOfACarriedBareTeamIDWritesTheKeyedTeam` (jira, github, gitlab,
linear), `TestAnAdminTeamCreateCarriesTheBareTeamFirst`, `TestAnAdminTeamWriteOfABareIDWritesTheKeyedTeam`,
`TestAnAdminTeamWriteRefusesAnAmbiguousOrMalformedID`, `TestAnAdminTeamCreateOfAPlainIDWritesTheCustomTeam`,
`TestTheMemberAndDecisionWritersKeyTheirPathTeamID`, `TestTheAdminImportRefusesAPrefixOnlyTeamID`,
`TestTheStoreRefusesABareTeamIDWrite`, `TestAnIdentityLeavingAStoredBareTeamSkipsIt`,
`TestTheWriteSeamResolvesOnlyToAnActiveTeamAndKeysAMixedRequest`, `TestADriftDecisionByABareIDDecidesTheKeyedTeamsChange`,
`TestADeleteByABareIDDeletesTheKeyedTeam`, `TestTheAdminImportRefusesAnotherProvidersPrefixedID`,
`TestAnAdminWriteOfAPushedCustomTeamsIDAddressesThatTeam`, `TestAnAdminEditOfAProviderTeamKeepsItsOrigin`,
`TestANewAdminTeamIsACustomTeam`, `TestAnAdminCustomTeamHoldsAProjectKeyForEveryProvider`, `TestAnAdminReferenceByABareIDResolvesToTheOneExistingTeam`,
`TestAnAdminWriteNamingAProjectAsTeamIDIsANewAdminTeam`, `TestAnImportedTeamHasItsProviderOrigin`, `TestResolveTeamIDDecidesEveryCase` (`internal/providersync`),
`TestAPushAfterAnAdminEditOfAPushedCustomTeamUpdatesIt`, `TestAnAdminTeamAndAPushedCustomTeamOfOneIDAreOneTeam`, `TestAPushAfterAnAdminTeamBesideAKeyedCustomTeamKeepsTheAdminsMember`,
`TestAPushedCustomTeamHoldsAProjectKeyForEveryProvider` (`internal/streamhandlers`),
`TestStoredProviderIsEmptyOnlyForACustomTeam` (`internal/teamid`),
`TestEveryTeamIDWriterGoesThroughTheWriteSeamCensus`; `TestIdentityV1RefusesAPrefixOnlyTeamID`
(`internal/streamhandlers`); `TestMalformedNamesNoTeamOfAnyProvider`, `TestCandidatesAreEveryPrefixOfABareID`
(`internal/teamid`).

Tests: `TestOfPrefixesEveryProviderOnce`, `TestCheckRefusesABareOrEmptyProviderTeamID` (`internal/teamid`);
`TestEveryLinearTeamIDWriteSiteWritesAPrefixedID` (the route, one row class per write site);
`TestTheLinearEffectsRefuseABareTeamID`; `TestAtlassianWriteRefusesABareTeamID`;
`TestTeamV1WritesTheSystemPrefixedTeamID`; `TestAPushedJiraTeamSurvivesTheJiraProjectAsTeamRetire`; `TestCheckPushedAcceptsAnyKnownKeyAndRefusesAnEmptyOne`; `TestIdentityV1KeepsAKnownKeyAndLeavesBlanksAlone`; `TestImportedTeamIDPrefixesEveryProvider`;
`TestNativeTeamResolvesThroughTheNativeTeamKey` (the cascade); `TestLinearTeamKeyArmResolvesToThePrefixedTeamID`
(the ownership derivation).

#### 0.4h Team creation time (`teams.created_at`)

`teams` is a `ReplacingMergeTree(updated_at)`: every write is a new version and the newest wins. A creation time therefore lives only if each writer copies it onto the version it inserts. Migration 113 adds `created_at Nullable(DateTime64(6))` (the precision of `updated_at`, so a new team has `created_at = updated_at` exactly). There is no `DEFAULT`: a default would stamp the new version's time on every update.

- **Carry.** Every Go writer of `teams` reads `internal/teamcreated.Carry` before its INSERT: `min(coalesce(created_at, updated_at))` over every stored version of the team (not `FINAL`, so unmerged older versions count). A team with no stored row gets `created_at = updated_at` of its first write. A failed read aborts the write. The writers are the admin API (`internal/api/teamsidentity`), the GitHub, GitLab, Jira and Linear catalog sinks, `internal/atlassianteams`, the `team.v1` push sink and, as column copies, the team id carry and the Jira project-as-team retire. A census test fails when an `INSERT INTO teams` drops the column.
- **Legacy rows.** Rows written before migration 113, and rows written by a Python writer, have `created_at = NULL`. No mutation backfills them (versions already merged away cannot be recovered). The carry fills the column from the oldest surviving version at the team's next Go write. Until then readers show `coalesce(created_at, updated_at)`, so for such a team `created_at` can equal `updated_at`; this is a fallback, not a measured creation time.
- **Reader.** The admin teams API (`GET/POST/PATCH /admin/teams`) renders the stored `created_at` and an unchanged `updated_at`. `identities` still render `created_at = updated_at`.

#### 0.4i A team's provider identity (`teams.provider_team_id`, `provider_name`, `gone_at`)

Migration 137 adds three columns to `teams`. `provider_team_id` is the provider's immutable id of the team as text (the
GitHub team id, the GitLab group id, the Linear team uuid, the Atlassian team uuid), `provider_name` is the name the
provider reports (the `name` column can be edited by an admin under the team's sync policy), and `gone_at` is the time
a run proved the team gone at the provider; NULL = not gone. The row id is minted once from the first slug, path or key
the sync saw and is never changed: a rename at the provider changes `native_team_key`, and the stored provider id is
what tells the sync it is the same team (the rename change builds on it). `is_active` is not touched by `gone_at`: a
gone team keeps its past reads and attribution (a gone team is never deactivated).

- **Carry, inside the write.** Every Go writer of `teams` writes through `internal/teamprovider.Insert`
  (or `teamprovider.Restate`, which writes a stored team again from its own stored version: the team id carry's
  kept rows):
  one `INSERT ... SELECT` that reads the stored values of the three columns in the same statement. `provider_team_id`
  and `provider_name` are the run's own value when it has one, else the newest NON-EMPTY value over every stored
  version (a writer that does not know the provider's id never erases it); `gone_at` is NULL for a catalog write of a
  listed team, the moved team's own value for the team id carry's new row, else the newest version's value. A read
  before a separate insert is not allowed: a catalog write that commits between the two is overwritten by the newer
  version, and after a merge (ReplacingMergeTree keeps one row per id) no read can find it again. Residual window: the
  SELECT reads a snapshot taken when the statement starts, so a write that commits while that one statement runs is
  still overwritten (ClickHouse has no transaction); `provider_team_id` and `provider_name` are written again by the
  next catalog sync that lists the team, `gone_at` is not. The fix stays inside `teams` (no
  second table, no duplicated columns). The Python `insert_teams` writers (not run by any deployed workload: the
  chart runs only the `dho` image) still read before they insert. A census test (`internal/teamprovider`) fails when a
  Go writer of `teams` does not write through `Insert` (or an `INSERT ... SELECT` that joins
  `teamprovider.StoredIdentityOfOrganization` and selects the three columns), and
  `Carry` is left for the catalog writers' Tally only.
- **Fill.** The GitHub, GitLab and Linear catalog writers store the provider's id and name of each listed team on every
  run, so an existing row gets its provider id on the first sync that lists the team (no backfill job). A team listed
  under a key whose stored provider id differs is logged at Warn with counts (`team_provider_identity_written`).

#### 0.4g A stored day after a team id changes

A daily table whose sorting key holds a team id keeps one row for each team id. The tables are append only and a
reader takes the newest row of each KEY. So when a later compute of a stored day gives the day's work to another team
id, the row under the old id is another key and stays the newest row of that key. A read with no team filter then
counts the day under both ids. A team id changes for a stored day when a team is set inactive (a carry of a bare id to
a provider-keyed id, section 0.4f; a retired project-as-team row, section 0.4c; an admin delete) and when an item or a
repository moves to another team.

Two rules keep a recomputed day right. Each is held by a census, not by a list someone must remember: a new
team-keyed table with no decision fails `stale_team_keys_census_test.go`, and a new read of the `teams` table in the
daily job that does not apply `internal/teamactive` fails `team_active_census_test.go`. A resolver that takes a team id
from another source (an ownership row; a stored row of an earlier day, as `ic_finalize` does, see the limits) is held
by its own test, not by a census.

**1. No resolver resolves to an inactive team.** A team whose newest `teams` row has `is_active = 0` takes no work
item (`dropInactiveTeamCandidates`, section 0.2) and, with the same test of the newest row
(`internal/teamactive`, `NewestRowInactive`), gives no repository, no repository pattern and no member to a daily
metric family:

- `teamownership.AuthoritativeOwnersByRepo` skips an ownership row of an inactive team. A lower-ranked row of an active
  team for the same repository then wins; a repository with no active owner gets no team (no daily family falls back
  to `teams.repo_patterns`, D7013b).
  Callers: testops, `ai_impact`, `team_cognitive_load`, `team_complexity`, `compounding_risk_team`, `team_wellbeing`.
- `LoadWellbeingTeams` (`team_wellbeing`, for the team names) and `LoadAIImpactTeams` (`ai_impact`, for the incident
  attribution) read id and name only, and drop the inactive teams after their read.

`team_wellbeing` (`team_metrics_daily`) takes the team of a repository from its owner rows only
(`teamownership.OwnerSharesByRepo`); a repository with no owner is `unassigned`. It does not fall back to
`teams.repo_patterns` (D7013b), the same rule as the TestOps families. It never resolves a team through `teams.members` (a declared difference from the Python reference). The
census `TestNoDailyFamilyResolvesATeamThroughTeamMembersExceptICFinalize` names `ic_finalize` as the one daily family
that still does. A day computed before this change keeps its `unassigned` rows until it is computed again;
a new compute of the day leaves each of them as a row of zeros under the stale-key rule.

The SQL text of these reads is the Python reference's and is not changed: the inactive ids are a second read
(`teamactive.LoadInactive`) and are applied in Go. With no inactive team the result of every resolver is the
reference's. A failed read of the inactive ids fails the family; it is never taken as "no inactive team".
Asserted on real ClickHouse by `TestNoTeamResolverResolvesToAnInactiveTeam`.

**An admin delete is a team set inactive.** `DELETE /api/v1/admin/teams/{team_id}` does not remove the
team row. It writes a new version of the row with `is_active = 0` and `deleted_at` = the time of the delete
(`teams.deleted_at`, ClickHouse migration 115; NULL = not deleted). Rule 1 then holds for a deleted team as for any
inactive team: at the next compute it takes no work item, owns no repository and has no member, and the rows stored
under its id get rows of zeros (rule 2). When the delete removed the row, the id had NO row, which reads as "unknown,
not inactive" (section 0.2), so the rows that still named it (memberships, ownership, fallbacks, identity team ids)
went on giving it work.
- `deleted_at` is for the admin routes only: the list (with and without `active_only`), the read of one team, an
  update, the member routes and a second delete answer as for a team that is not there (`Team not found`), as they
  did when the row was removed. A team that is inactive for another reason is still served there. The filter options
  and their team names read `is_active = 1`, so they never listed either.
- What brings the id back: an admin create under the same id is a NEW team (it takes no member, project key or
  repository pattern of the deleted row; its `created_at` is the first creation time of that id, carried by
  `internal/teamcreated`); a provider sync or a push that writes the team row again writes a version with no
  `deleted_at`, so the team is there again, with the manual members of the stored row (a writer carries those from
  the row it replaces). Only the admin store names `deleted_at` in an insert
  (`TestOnlyTheAdminStoreWritesDeletedAt`).
- An approval of a staged drift change of a deleted team is refused with `Team not found`: nothing is written and
  the change stays pending (it can be dismissed). The Python reference applies it; this is a declared difference in
  the admin API only.
Asserted with the real handlers on real ClickHouse by `TestATeamAnAdminDeletedIsNoTeam`,
`TestADeletedTeamIsNotServedAndComesBackOnlyByANewWrite` and `TestAnApprovalOfAChangeOfADeletedTeamIsRefused`.

**2. A run writes a row of zeros over each key it no longer produces.** The rule reads the live keys of a scope and
day (a key is live while its newest row holds a measure), takes away the keys the run produces, and writes one row
over each key that is left: the key, `computed_at`, 0 in every count and value, NULL in every Nullable measure. It
writes nothing for a day or a team with no data, and a second run writes nothing.

WHERE the rule runs depends on who can write a key:

- **A table whose keys two partitions of one run can write is decided once for the run**, at the finalize, after
  every partition is done and before the finalize families (`RunStaleKeyRetractor`,
  `internal/jobs/metrics/daily/stale_team_keys_run.go`; the step is `FinalizeHandler.retractStaleKeys`). A partition
  computes every work scope that its repositories have an item in, from the items of every repository, with the
  attributions that are stored when it reads. So two partitions that share a work scope both write the rows of that
  scope, and the read of one can be older than the attribution write of the other. A partition that decided "the keys
  I did not produce" from its own read wrote a row of zeros over the row the other partition had just written. The
  run-level step reads the live keys FIRST, THEN computes the keys of the day from the stored inputs with the same
  compute the family runs, and supersedes live minus computed. A key that is right holds its inputs before its row is
  written, so it is in the computed set whatever wrote it and whenever: no clock and no insert order decides which
  key is superseded. For the three work-item tables the step also STORES the rows it computed: two partitions that
  share a work scope both write the real rows of the scope, each from the attributions stored at its read, and the
  rows of the step are computed once, after every partition wrote its attributions, so they are the rows of the day.
  Every row the step writes is strictly newer than every stored row of the day in that table: its version is the
  clock of the host, or one unit of the table's `computed_at` column after the newest stored row when the clock is not
  later (a partition can run on a host whose clock is ahead, and several tables keep `computed_at` to the second).
  The step reads the work scopes of the run's repositories in chunks of the repository list (`internal/jobs/metrics/
  querybound`): the list of a run has no bound, and the driver writes a list into the statement text.
- **A table whose key scope is the partition's own repository keeps the rule in its family**: a repository is in one
  partition of a run.
- **A table that a finalize family writes** is written once for a run already; the family applies the rule after its
  write.
- **A run of the whole organization owns the whole day** (`Run.FullOrg`; the scheduled fan-out and a run started with
  no repository list). A work scope that the organization has no item in any more is computed by nothing, so the rows
  an earlier compute stored under it (under a team id, and under `unassigned`) would stay counted for ever under a
  rule that looks only at the scopes a run produced. So the end of an organization-wide run (a) reads the work scopes
  from EVERY work item of the organization for the day, not through the run's repository list, and, when the day
  holds a stored measure in the table, computes and settles them all (on a day with no live key in a table the step
  writes nothing there: the partitions are the writers of a new day); (b) supersedes every live key of the day that it did not compute, of any provider and any work
  scope; and (c) in the tables whose keys a partition decides inside its own repositories (`team_metrics_daily`,
  `ai_impact_metrics_daily`; `OrganizationRunStaleKeyTables`) supersedes the live keys of a repository that is in no
  partition of the run AND that the organization does not hold any more, the `team_metrics_daily` rows with no
  repository among them. A run of some repositories does none of this: it stays inside the work scopes its
  repositories reach, and a key of another scope is never its to supersede. The scope of a run is read from the store
  at the end of the run (`LoadRun`), not from the claim.
- **A retraction never hides a key that can be true.** The repository list of a run is the one of its dispatch, so
  "in no partition of the run" does not say that a repository is gone: a repository the organization got later, which
  a run of its own computed for the day, is in no partition too, and so is a repository of a newer run when an older
  run ends late or its end is driven again. For (c) the end of an organization-wide run therefore reads the
  organization's repositories AGAIN, with the read that makes the list of a run
  (`ClickHouseRepositoryDiscoverer.RepositoryIDs`), and supersedes a key only when its repository is in NEITHER the
  run's list NOR that present set. The order is part of the rule: for each of the two tables the present set is read
  AFTER the live keys of that table, so a repository whose key the live-key read saw is in the set unless it is gone
  (a set read earlier would not hold a repository that got its row and its keys while the step ran). A key of a
  repository that is present and in no partition stays as it is; the run logs one WARN line with the count and the
  ids of such repositories and the keys left in each table, and the repository's own run or the next
  organization-wide run decides them. The line of the run names the repositories a row of zeros hides (the empty id
  is the rows with no repository). Both lists hold at most 20 ids; the count beside them is whole. The step reads the
  repositories once at its start, and fails there with nothing written when that read fails; when a later read
  fails, the step fails (`ErrOrganizationRepositoriesNotRead`) and the table of that read gets no row of zeros: no
  key is superseded on a list that is not proven.

A row of zeros is strictly newer than the row it supersedes, never of the same `computed_at`: with an equal
`computed_at` only a FINAL read follows the order of the inserts, and a reader that takes the newest row by `argMax`
or by `LIMIT 1 BY` may take either row. A family's row of zeros gets the family's `computed_at`, or one unit of the
table's `computed_at` column (a second, a millisecond or a microsecond; `staleKeyVersionSteps`, checked against the
schema by a test) after the newest stored row of its key when that is not earlier. The step is the smallest one that
is strictly newer: a larger step would put the row of zeros ahead of the clock. One table is different: in `team_metrics_daily` the row of
zeros that the FAMILY writes carries exactly the `computed_at` of the rows the family wrote for the same repository,
because two readers of that table keep only the newest generation of a repository and would lose the live rows
behind a newer row of zeros. The row of zeros that the end of an organization-wide run writes for a repository
outside the run (in `team_metrics_daily` and `ai_impact_metrics_daily`) is different again: no family wrote a
generation for that repository in this run, so its version is the clock, raised above every stored row of the day.
It is then the newest generation of its repository, for any clock of the worker.

| Table | Family | Where the rule runs | Scope |
| --- | --- | --- | --- |
| `work_item_metrics_daily` | `work_item` | once for the run | a run of some repositories: the work scopes of its repositories; a run of the whole organization: every work scope of the organization's day |
| `work_item_state_durations_daily` | `work_item_state` | once for the run | the same |
| `estimate_coverage_metrics_daily` | `work_item_estimate` | once for the run | the same |
| `ai_governance_coverage_daily` | `ai_governance` (every partition computes the organization's day) | once for the run | the organization's day |
| `team_metrics_daily` | `team_wellbeing` | in the family, for its partition; and once at the end of a run of the whole organization | the repositories of the partition; at the end of an organization-wide run the repositories that are in no partition and that the organization does not hold, and the rows with no repository |
| `ai_impact_metrics_daily` | `ai_impact` | in the family, for its partition; and once at the end of a run of the whole organization | the same |
| `team_cognitive_load_daily` | `team_cognitive_load` | in the finalize family | the organization's day |
| `team_complexity_daily` | `team_complexity` | in the finalize family | the organization's day |
| `ic_landscape_rolling_30d` | `ic_finalize` | in the finalize family | the organization's day |
| `compounding_risk_daily` (rows of scope `team`) | `compounding_risk_team` | in the finalize family | the organization's day |

`issue_type_metrics_daily` and `work_item_completion_daily` hold the same rule in their own writers
(`withIssueTypeMetricsZeroRows`, `withWorkItemCompletionZeroRows`; `investment_metrics_daily` is no longer written). They are plain `MergeTree` tables: a row of zeros
replaces nothing there, so the rule holds only for a reader that takes the newest row of a key by `computed_at`.

The tables are declared once, in `internal/teamkeytables`. The writer (`supersedeStaleTeamKeys`,
`internal/jobs/metrics/daily/stale_team_keys.go`) builds its read and its row from the declaration, and so does the
predicate for readers: `Table.LiveRow` (one newest row) and `Table.LiveHaving` (a `GROUP BY` over the key). Readers
take it through `internal/storage/clickhouse/liverow`, and the rule there is: a row of zeros reads as an absent row.

- A reader that gives ONE sum for its whole scope is right with a row of zeros: the row adds 0.
- A reader that takes an average over rows of a NOT NULL column, a minimum, a maximum or a quantile, counts rows or
  days, or lists the team ids of a table must leave the superseded keys out with the predicate, or it takes a row of
  zeros as a sample of 0 or as a key.
- A reader that sums INTO A LIST (one row for each day, status or theme) must leave them out too. The sum of a day
  is right, but a day, a status or a theme whose keys in scope all hold a row of zeros would be listed with a value
  of 0. That is what a read with a retired team id in its scope returns for the days computed again, and a team that
  was not measured is not a team with 0 work. These reads hold the predicate: the throughput and capacity forecast
  histories and the mean WIP, the aggregated flame, the sankey status counts, the home theme allocation, the
  cognitive load of one team, and the per-day reads of the recommendations loader and the capacity forecast job.
- The predicate is applied to the newest row of the key THE WRITER WRITES, before any roll-up of the reader's own.
  A reader that first rolls stored keys up to a coarser one (the investment areas of a theme, the scopes of a team,
  the repositories of a day) and tests the rolled row takes a newer row of zeros of ONE stored key as the row of
  all of them, and drops the measured ones with it. The home theme allocation reads the stored investment area
  (day, repository, team, area, project stream), applies the predicate there, and only then takes the theme.

**The two user-level daily tables.** `user_metrics_daily` and `work_item_user_metrics_daily` hold the team
in a VALUE column (the sorting key is scope, person and day), so a key that a run no longer produces cannot be told
from a key the run measured as zero: a person whose measured row is all zero is a real row (a person assigned only
to an item created that day). They take an explicit marker instead: `retracted UInt8 DEFAULT 0`
(`teamkeytables.Table.Retracted`, ClickHouse migration 116). The stale-key rule writes a row with `retracted = 1`, 0 in
every count, and the `team_id` and `team_name` of the newest row it retracts (`Table.Carried`), so a reader that
filters on a team BEFORE it takes the newest row still sees the retraction next to the row it retracts. A measured row
of zeros keeps `retracted = 0` and stays a real row.

- Who writes it: the repository partition family retracts the `user_metrics_daily` keys of its repositories; the
  organization run retracts the keys of repositories that are gone, and skips the keys the finalize family
  synthesized; `ic_finalize` retracts those synthesized keys (`icfinalize.SynthesizedRepoID`);
  `work_item_user_metrics_daily` is a run-level step with the other work-item tables.
- Who reads it: every reader of either table takes the newest version first and THEN filters
  (`liverow.Predicate`, `liverow.NewestPredicate`); the census in `internal/storage/clickhouse/liverow` fails for a
  reader that does not. `ResolveRepoIDsForTeams` leaves out a key whose newest row of the team is a retraction.
- Roll order: apply migration 116 first, then the code. After the roll, a recompute of the days is needed: a stale key
  stored before the roll is only retracted when its day is computed again.
- Not covered: `work_item_blocked_durations_daily` has the same kind of stale key and takes a follow-up.
- A reader that takes the state on the newest day of each key (a backlog, a current WIP, a stored risk score) must
  NOT filter before it picks the newest row: the row of zeros is what says the key holds nothing now, and a filter
  that ran first would serve the older row. It then gives 0 or no value, as for a key with no row.

**The pooled daily tables of one row per (repository, day).** `testops_pipeline_metrics_daily`,
`incident_metrics_daily`, `deploy_metrics_daily` and `repo_metrics_daily` store, with each row, the pooled samples of
the day (ClickHouse migration 161). A recompute of a day that finds no sample any more (deleted runs, an expired
incident mapping, a cancelled deployment, a moved merge) produced no record, so the old row and its samples stayed the
newest row of the key. Each table has `retracted UInt8 DEFAULT 0` (ClickHouse migration 164); the family writes a row
with `retracted = 1` over such a key of its own partition's repositories, at the instant of its read, so a newer
measured row stays live.

- `testops_pipeline_metrics_daily` is in the registry (`teamkeytables.TestopsPipelineMetricsDaily`, team and service
  carried). The other three are read with the rule (`liverow`), and their writers follow.
- Only the partition that computes a repository retires its day: the end of a run of the whole organization does not
  retire these keys of a repository that is in no partition (`runScopeOnlyTables` in the census).
- Every pooled report and tile source takes one live gate over both of its arms (`testopspooled.LiveRepoDays`): a
  retired day is neither read from its stored samples nor from its raw rows, whatever its `pooled_samples_stored`. A
  same-second tie of a live row and a retraction row keeps the day: it is left out only when every row at its newest
  stamp is a retraction (`liverow.NewestAnyLivePredicate`), so every read of the same rows gives the same answer.
- Roll order: the migration first, then query-api and the report job, then the workers.

The census `TestEveryReadOfARegisteredTableAppliesTheRule` (package `liverow`) reads the source and fails for a read
of one of these tables that holds no predicate and is not listed there with its reason.

A job that checks at startup that the schema holds every column its statements read (the capacity forecast job, the
recommendations job) and a reader that answers "not available" for a missing column (the sankey state flow) take the
columns of the predicate from `liverow.Columns`: the predicate is built into the statement at run time, so its
columns are in no query text.

The census (`stale_team_keys_census_test.go`) reads the schema and the source and fails when a table with a
`team_id`, a `scope_id` or a `scope_key` column has no decision (the shared rule, its own rule, or a written exemption),
when a declaration does not agree with the table's columns, when a declared table has no call of the rule, when a
file that is not a declared writer holds an INSERT of one of the tables, and when a partition family calls the rule
for a table whose key scope is not the repository (such a table is decided once for the run).

**Tables outside the registry.** These tables hold a team id and take no row of zeros; the rule for
them is in their readers:

| Table | Team id | Why no row of zeros | Reader rule |
| --- | --- | --- | --- |
| the five testops daily tables (`testops_test_metrics_daily`, `testops_coverage_metrics_daily`, `testops_release_confidence`, `testops_quality_drag`, `testops_pipeline_stability`) | a VALUE of the (org, repository, day) key: the repository's authoritative active owner | a recompute writes the key again and replaces the team; there is no stale team key | the analytics readers take the newest row of the KEY (org, repository, day) and read the owners of the repository at the request; no analytics reader reads the stored team. The benchmarking job takes the newest row of the KEY first (`benchmarking.FetchMetricSeriesByScope`; `TestEveryMetricGroupsByTheKeyOfItsTable`) and then reads the owners of the repository at the run instant, with the same join as the analytics team series: a co-owned repository counts in full for each owner team and a rate is not scaled. A stored output row keeps the owners of the moment it was computed, so a later ownership change moves it only when the job runs again |
| the six benchmarking outputs (`testops_metric_baselines`, `testops_metric_anomalies`, `testops_maturity_bands`, `testops_metric_correlations`, `testops_period_comparisons`, `testops_benchmark_insights`) | `scope_key` of a row of `scope_type = 'team'` | append-only results, read by no reader; a row of zeros would be a result that was not computed. The one retraction the family writes is on a daily run of the whole organization with no repository: every key of the day gets a row with `retracted = 1` (migration `160_testops_benchmarking_retracted.sql`); a reader takes the newest row of a key and leaves the key out when it holds 1 | the job writes no team series of an inactive team (`teamactive`): an inactive team is not a target. Rows written before the fix stay; no reader shows them. A team row of `testops_metric_correlations` pairs the TestOps owner team at the run with the stored work-item team (a named limit): a correlation pair exists only where the TestOps owner team and the work-item team are the same team id; a co-owner team or a team that only has work items gets no pair row (`TestCorrelationPairNeedsTheSameTeamOnBothSides`). A reader of these rows names this limit in its own plan before it ships |
| `capacity_forecasts` | a value of the forecast | one forecast per row, replaced by the next forecast of the same id | the forecast list with no team named lists the active teams and the forecasts with no team (`activeteams.ListablePredicate`); a named team is read as named |
| `recommendations_daily` | in the key | a rule result (fired or not), not a count | the readers read only the team ids a request names (no rule) |

Asserted on real ClickHouse by `TestTestopsTeamSeriesHoldNoSupersededTeam` (the benchmarking reader: the inactive team is no target), `TestTestopsTeamSeriesTakeTheOwnersAtTheRun` (the benchmarking reader takes the owners at the run instant), by `TestTestopsTeamSeriesCoOwnedRepoShowsInFullInBothOwnerSeries`, `TestTestopsTeamSeriesAttributesAWholeWindowToTheOwnersToday` and `TestTestopsTeamSeriesFollowTheOwnershipRules` (the analytics team series, which read the owners at the request), by `TestTestopsPooledP95IsOnePercentileOverThePooledRuns`, `TestTestopsPooledQueueTimeIsTheMeanOfTheQueueSamples` and `TestTestopsPooledTeamReadsTheOwnersAtTheRequest` (the pooled P95 and queue series, a co-owned repository whole for each owner), and by `TestForecastListHoldsNoSupersededTeam`. A new query-api reader that groups or filters one of the three TestOps daily tables by the stored `team_id` fails `TestNoQueryAPIReaderGroupsOrFiltersTestopsDailyByTheStoredTeam`, a source census over the string literals of `internal/queryapi`.
The acr readers of `capacity_forecasts` and `recommendations_daily` are the acr surface's own.
The recommendations job evaluates three sets of teams: the teams with a live `work_item_metrics_daily` row of the last
30 days, the teams that own a repository at the end of the evaluation window (`teamownership.OwnerCandidatesByRepo`,
the same instant as the owned repositories the loader reads), and the teams that own a project at that instant
(the project ownership read of the attribution cascade, `LoadProjects`). Co-owners are owners in both owner sets. A team
in several sets is evaluated once. One activity snapshot (`teamactive.LoadInactive`), read after the work item and
project sets, decides for the whole union: the repository owner read takes the snapshot as a bound set (the first
record of its validity window leaves out the teams the snapshot names inactive, and it reads no `teams` row), and
every team the snapshot names inactive is dropped. No set reads activity on its own, so a team retired at the start of
the run and active at the snapshot is evaluated, also when its first ownership record is after the window end. So a team that owns repositories or projects but has no work items is evaluated, and
a rule it fired before gets the `fired=false` row that clears it. When the project ownership read is past its row bound,
the run keeps the other two sets, skips the project owners, and logs one WARN and adds 1 to
`dev_health_recommendations_discovery_total` (outcome `project_owners_skipped_bound`).

The benchmarking line coverage of a point is the covered lines over the total lines of the point's repositories, times 100 (a repository-day weighs by its lines), not the mean of the stored percentages. A repository-day with a NULL line count, or with no lines, is in neither sum, and a point with no such repository-day has no value. The branch coverage is pooled the same way over `branches_covered` and `branches_total`; a repository-day written before the counts existed is in neither sum and reads as not measured until its day is recomputed.

Limits:

- `estimate_coverage_metrics_daily` and the `unknown` bucket of `ai_impact_metrics_daily` hold real rows with every
  count 0 (a group whose items are all closed; a group with no pull request of unknown origin). Such a row and a row
  of zeros are equal.
- A reader with no FINAL and no `argMax` sees the old row and the row of zeros until a merge.
- `ic_landscape_rolling_30d`: the team of a point's git half is the team that OWNS the repository of the
  person's row, never the person's membership and never a team id stored on the row. A person's 30-day git numbers in a
  team (churn, merged pull requests, cycle time) are the person's `user_metrics_daily` rows in the repositories the team owns (`teamownership.OwnersByRepo` as
  of the last millisecond of the day: the ownership rule of the query API's team groupings -- FINAL, the bitemporal
  window, the `repos` name join with its matched sentinel, a non-empty team id, a repository `repos` holds -- and an
  inactive team owns nothing). A repository owned by several teams counts whole in each of them; a person who worked
  in repositories of two teams has a point in each, ranked among the people of that team's repositories. A row of a
  repository no team owns is `unassigned`; the row of a person with work items and no git row (the synthesized
  repository) is no git fact and gives no point; a blank or `unknown` identity keeps a blank team. Ownership is provider-
  agnostic: a GitHub access grant, a GitLab group's project grant and a Jira or Linear team's project, each derived
  into repository ownership, give the same answer (tested per provider).
- The work-item half of a landscape point (completed items in `delivery_units_30d`, `wip_max_30d`) takes the team of
  the ITEMS, for every provider: section 0.1's primary team (`is_primary = 1`, `unassigned` for an item
  with none), and each co-owner team of section 0.4d (`is_primary = 2`) takes the item WHOLE, as a co-owned repository
  row counts whole in each owner (the landscape is a team-grouped view; one item counts once in the organization).
  The work_item family stores, on each person's `work_item_user_metrics_daily` row, a team split (four parallel
  `team_split_*` arrays: team, 1 or 2, completed, open at the end of the day); the primary entries add up to the row's
  counts. The landscape reads the split (FINAL, the org view rows, the live rows): the git half takes `delivery_units`
  less `work_items_completed` and no WIP, so an item never counts on the owner of the person's repository too; WIP is
  the largest daily sum over the person's work scopes. What a row's primary entries do not hold (a row written
  before the split existed) is `unassigned`; a remainder of 0 gives no entry, so a person with work items and no
  count in the window has no work-item point. An item with no assignee (the person `unassigned`) stays on team
  `unassigned`, and counts once (its primary entry). Membership plays no part. The rollup tables keep the primary team only (the known limit above).
- The cycle of a landscape point (`cycle_p50_30d_hours`) is the median over the days of the window that
  hold a cycle: a git row with a merged pull request (`delivery_units` less `work_items_completed` above 0). A day with
  no merged pull request has no cycle (its stored `cycle_p50_hours` 0 is not a cycle of 0 hours); a merged pull request
  of 0 hours is a cycle of 0 and counts. Work items give no cycle. A person with no such day has no 30-day cycle: the
  column is `Nullable(Float64)` and holds NULL, the person has no `cycle_throughput` point (the ranks of that map are
  over the people with a cycle), and a mean over points leaves the person out. The whole-person report chart reads the same days. Past days get the value when ic_finalize recomputes them (a roll step); a stored 0 of an
  older day stays until then. Asserted on real ClickHouse by
  `TestTheLandscapeCycleReadsOnlyTheDaysWithAMergedPullRequest` (jira, gitlab, github, linear).
  Past days get the split when the work_item family recomputes them and the landscape when ic_finalize recomputes
  them (a roll step). Asserted on real ClickHouse by `TestTheLandscapeTakesAWorkItemsTeamFromTheLadder` (jira,
  gitlab, github, linear). What stays:
  - a stored point of a day the run does not compute keeps the team it was stored with until that day is computed
    again (a recompute of history is a separate decision);
  - a report chart of a person metric of the landscape (churn, delivery, cycle time, WIP, the raw axes) that is NOT
    grouped by team counts each person once with the person's WHOLE value: the person's live
    `user_metrics_daily` rows of the 30 days ending on the point's day, never a value rebuilt from the team rows (a
    shared repository is in two teams, and a median or a max does not add). The chart's own filter (organization,
    days, teams) only selects which people of which day are in it. A chart grouped by team reads the team values;
    the normalized coordinates are ranks inside one team and keep one value per (person, team).
- The person's `user_metrics_daily` row of the day still takes its team from membership: the team of a person for a
  day comes ONLY from the `team_memberships` rows that are valid at that day (the attribution's provider membership
  read, `LoadProviderMembers`, as of the day: `valid_from` at or before the day, and no `valid_to` or a later one),
  and only from ACTIVE teams. The row of the day holds ONE team: the first by the attribution's rank (primary, then
  specificity, priority, the newer row, the team id). A person with no membership valid at the day is `unassigned`,
  id and name. The NAME of the row's team comes from the same read as its id: the name of the newest
  membership fact of that team that has one, so the id and the name of one row never come from different teams (a
  team no fact names keeps its id as its name; the reference passed the stored name through, a declared narrow
  divergence). The team a STORED row holds is never a source: after the first run of a day the newest stored row is
  the family's own output, and a person who left a team would stay in it. What stays:
  - an id with NO row in `teams` counts as active, so a membership of a deleted team still gives a row;
  - only the membership table is read: a person an admin added to a team by hand (the manual roster of the team)
    gets no team here;
  - a member the provider reports with no email is stored with the provider name only, which no commit email
    equals: that person's git rows stay `unassigned`;
  - a membership is valid from the time of the sync that first saw it, so a day before that sync gives no team;
  - the membership read fails the run above 100 000 membership rows of an organization: loud, not silent;
  - a row of a day the run does not compute keeps the id it was stored with.
- A family writes its real rows at its own clock. A real row of a key that an EARLIER row of zeros superseded (the key
  comes back) is the newest row of its key only when the family's clock, cut to the unit of the table's `computed_at`
  column, is later than that row of zeros. The row of zeros is at the later of its family's clock and one unit after
  the row it superseded. So the real row loses when the key comes back inside one unit of the row of zeros (a second
  in `ic_landscape_rolling_30d` and `compounding_risk_daily`, a millisecond or a microsecond in the other tables), or
  on a host whose clock is behind the row of zeros, or after a row from a host whose clock was ahead. The next run of
  the day settles it. This does not apply to the three work-item tables: the end of a run stores their rows strictly
  newer than every stored row of the day.
- Two runs of one day that end at the same time and do NOT read the same inputs (two runs with different repository
  lists that share a work scope; the "change" is the other run's own attribution write) can leave the rows of the run
  whose rows are on the later version, and for equal versions the rows of the later insert. Seen in a test of this
  shape: one key of an inactive team stays counted beside the right keys (an over-count, no key lost). The next run of
  the day settles it. Two runs of the whole organization read the same inputs and leave the day right.
- The end of a run computes the three work-item tables once more in one process, with no row cap: about 1.5 MiB of
  heap for each 1,000 open or day-completed items, for each table in turn. A run of some repositories reads the items
  of every work scope its repositories have an item in; a run of the whole organization reads the open and
  day-completed items of the WHOLE organization.
- `team_metrics_daily` rows with no repository (`repo_id = ''`, the form from before the table held one) are
  superseded by every run of the whole organization: the empty id is in no list. A day whose only rows are of that
  form, and for which the recompute counts no commit, reads 0 after the run.
- A run of the whole organization whose scope read gives no work item supersedes the stored keys of the day only
  after a second read (a count of the same items) gives 0, and logs a WARN line; otherwise the step fails
  (`ErrOrganizationDayNotProvenEmpty`) and the finalize is tried again. A day that stays in that state needs a look
  at the store.
- A stale key of a repository that the organization holds and that is in no partition of an organization-wide run
  stays until that repository's own run or the next organization-wide run. The WARN line is the sign. The check reads
  the `repos` table: a repository whose row is deleted while its rows of the day are true is superseded.
- A worker of an older version that computes a stored day again writes under the old id once more. The next run of a
  current worker for that day supersedes the key again.
- Between the last partition and the end of a run, a shared work scope can hold the rows of a partition whose read
  was older than another partition's attribution write. The end of the run replaces them. A run whose finalize does
  not complete leaves them until its retry or the next run of the day.
- `work_item_cycle_times` (keyed by the item; its row holds the work scope and team of the daily row that counts the
  item) is written by the partitions and settled by the end of a run, with its `work_item_metrics_daily` rows: for each
  item its compute completes on the day, the end of the run writes the cycle row of that compute when the stored newest
  row of the item and day differs in a written column (or two rows share the newest version), strictly newer than every
  stored cycle row of the item. A partition whose read was older than another partition's attribution write can store
  an item's cycle row last under the old team; after the end of the run the cycle row and the counting daily row hold
  one key. A second end of a run with no change writes no row. `work_item_blocked_durations_daily` (keyed by the item
  and day; its row holds the team as a snapshot field) is settled the same way, with the
  `work_item_state_durations_daily` rows of the end of the run. `work_item_user_metrics_daily` is settled at run scope
  (retraction marker).
- Two runs of one day that are in progress at the same time each settle the day from the inputs stored when they end.
  When the inputs change between the two ends, the rows of the run that ended on the later version stay.
- `team_metrics_daily`: a row of zeros has the `computed_at` of its batch. When another run wrote the superseded key
  at that same microsecond or later, the old row stays the newest row of its key until the next run of the day.
- The run-level step reads the items of every work scope of the run once more and writes their rows once more. Its
  cost is about one more read and write of the work-item families for each run.

#### 0.4i A push batch: the team rows before the identities that name them

- **Order.** A push batch (`internal/streamhandlers`) writes its kinds in the order of the Python sink
  (`write_batch`): repository, commit, pull request, review, team, identity, the operational kinds in the order of
  the sink's own list, then work item, work item transition, work item dependency. The kind of this port only
  (the project membership transition) is last. Before, the kinds were written in the order of their names, so the
  `identity.v1` records of a batch, which name team ids (`identities.team_ids`), were stored before the `team.v1`
  records of the same batch. Each kind is still written on its own: a failed kind is skipped whole, the others are
  written, and the batch fails and is retried whole. A test reads the order from the sink's source and fails when
  the two differ; a second test holds that every kind a source may push has one place in the order.
- **An identity can name a team the source never pushes.** The identity is stored as pushed, no team row is
  made up for it, and the record is not refused. After the batch the sink writes ONE WARN line, `external push:
  identities name team ids that have no team row`, with counts only: `identities` (identity records of the
  batch), `team_ids_named`, `team_ids_with_no_team_row`, the organization and the source system. It holds no
  team id and no identity id: either can be a person's own words. A failed count read is logged at WARN too
  and does not fail the write, because the rows of the batch are stored.
- **Not changed here.** What a reader makes of a team id with no team row (section 0.4c: the cascade keeps it
  as an unknown team).

#### 0.4j The day whose facts give an item its team

Ownership and membership rows are bitemporal (`valid_from`, `valid_to`). An item takes its team from the rows
valid on **the item's day**, never from the rows valid when a job runs. Ownership starts when it was first
known, and a later change of owner does not rewrite the items of earlier days.

**Time rule of an inferred ownership row:** the first snapshot of a claim back-dates its row to the
claim's earliest evidence, and a change a later derive run observes (a new owner, a retraction, a claim that wins
again, a change of main owner) starts and ends at that run, so a repository has one main owner at a time (§1.1).
Only another ACTIVE team's tenure delays a start: an inactive team owns nothing for any reader (§0.4g rule 1).

> **Superseded (2026-10-12):** for a day before the first recorded ownership
> of a repository, the repository's FIRST recorded owners apply backward; the earlier rule ("an item of a day
> before the first known ownership stays unassigned", 2026-10-10) no longer holds. The one rule is
> `internal/ownershipwindow`: the instant a reader tests an ownership row at is clamped up to the
> repository's first record, so the rows valid at the first record are the owners. It is rendered by the shared
> readers (`OwnedRepoIDs`, `OwnersByRepo`, `OwnerSharesByRepo` and `AuthoritativeOwnersByRepo` of
> `internal/teamownership`), by `internal/queryapi/teamscope` (`RepoCondition`, `OwnerShares`, `RepoShare`, and
> `OwnershipFromWhere`, which the cognitive-load team + repository gate reads) and by the
> work-item cascade `LoadRepos` (it keeps the rows of an inactive team, the cascade drops them), which is the
> only ownership read of `work_item_attribution` (the backstop and the daily family, at the item's day), and by the
> investment materialize donor set (`TeamRepoDonorSet.DonorsAt`; the one-shot `FetchTeamRepoDonors` keeps the
> plain window and is tests-only). The recommendations repository owner read (`OwnerCandidatesByRepo`) renders the
> same rule over the caller's activity snapshot (`WindowBoundInactive`: the inactive team ids are a bound
> `Array(String)` parameter, not a read of `teams`). The
> first record of a repository is the earliest `valid_from` of its rows of ACTIVE teams (an inactive team owns
> nothing, section 0.4g rule 1, so it does not set it, in `teamscope` too); an instant at or after the first record
> reads as before, and an instant in a gap between two records has no owner. Not yet applying it: the investment team
> ownership read of `queryapi/analytics`. The catalog writers
> start a link at its evidence (section 0.4b), the inferred derivation at its own.

- **The item's day** is the start (UTC) of the day the item was completed (`status = 'done'` with a
  `completed_at`), and the start of the current day for an item that is not completed. A done item with no
  `completed_at`, or with a `completed_at` after the current day, takes the current day.
- **The daily family** (`work_item_attribution`, `internal/jobs/metrics/daily`) reads the facts at the start of
  the partition's day. A day's partition holds every item created before the day's end that is not done or was
  completed on or after the day's start; the newest row of an item is read. So the last partition that holds a
  completed item is its completion day, and an item that is not completed is in the partition of each new day.
  The rule above is this day.
- **The backstop** (`internal/jobs/metrics/remaining`, `ComputeOrg`) runs when an ownership or membership row
  changes and rederives every item of the changed scope, of any age. It groups the items by their day and reads
  the facts once per day (`WorkItemAttributionItemDay`). It gives an item the same row as the daily family
  (held by `TestTheBackstopAndTheDailyFamilyGiveAnItemTheOwnerOfItsOwnDay` and, per provider and kind of fact,
  `TestTheOwnerOfAnItemsDayHoldsForEachProviderAndKindOfFact`).
- **Consequence for an item that is not completed:** a change made within the current day (a `valid_from`
  after the start of today) reaches it with the next day's partition, not with the backstop run of today. The
  two writers agree on the current day too; before this rule the backstop wrote the new owner at once and a
  later daily run of the same day wrote the old one again.
- **An item another writer already wrote today:** the backstop writes no second row for it on the same UTC day
  (`alreadyCoveredToday`). The run then publishes its markers just before the earliest of those rows
  (`workItemAttributionMarkerAt`), not at its own time: when the change came after such a row, the next run sees
  the change again and rederives the scope, so a deferred row older than the change is replaced the next day (one
  more run of the scope; its markers then pass the change). A deferred row newer than the change already holds it,
  and the markers pass the change at once. The daily family would not replace such a row: it rewrites only the
  open items, and the items completed on its day, of a repository in `repos`; a done item, an item with no
  repository and an item of a repository outside `repos` keep their row. Held by
  `TestWorkItemAttributionScopedRunRetriesTheItemsItDeferredOnTheNextDay`,
  `TestWorkItemAttributionOrgWideRunRetriesTheItemsItDeferredOnTheNextDay`,
  `TestWorkItemAttributionScopedRunHoldsItsMarkerAtTheEarliestDeferredRow` and
  `TestWorkItemAttributionScopedRunDefersAnItemWrittenAfterTheChangeOnce`.
- **What a back-dated row does:** an ownership row written now with a `valid_from` in the past changes the
  items whose day is on or after that `valid_from`. This is the case the backstop exists for; the daily family
  does not compute old days again.
- **The table has these two writers only.** The provider sync derivation computes with the facts at the sync's
  time (it mirrors the reference job, which loads its context once per run), but it stores no team attribution:
  the work-items sync sink of every provider refuses the nine tables computed from stored work-item rows,
  `work_item_team_attributions` among them (`TestWorkItemSyncSinksRefuseEveryDailyJobTable`).
- **The investment materialize job** reads no team ownership. Its former team-ownership fallback was removed
; the ownership windows of this section still govern the team readers (`teamscope`,
  `analytics/investmentownershipteam.go`), not the allocation of a unit to a repository.

#### 0.4a Provider × entity **consumption** (functional — what `run_team_autoimport` actually pulls)

| provider | teams | projects | members | repo ownership | member store written |
|---|---|---|---|---|---|
| linear | ✓ `discover_linear` | ✓ `associations.project_keys` | ✓ `discover_members_linear` | — | edges **+ roster** |
| jira   | ✓ `discover_jira` | ✓ `associations.project_keys` | ✓ `discover_members_jira_bulk` | — | edges **+ roster** |
| github | ✓ `discover_github` | n/a (repo = scope) | ✓ `discover_members_github` | ✓ `team_repo_ownership` | edges **+ roster** (this CS) |
| gitlab | ✓ `discover_gitlab` | ✓ (GitLab project paths) | ✓ `discover_members_gitlab` | — | edges **+ roster** (this CS) |

**GitHub `provider_access` repo ownership is a snapshot, not an append.** Each GitHub team catalog run
(`GitHubTeamCatalogClickHouseEffects.SnapshotTeamRepoOwnership`, `internal/providersync/github_team_catalog_effects_clickhouse.go`)
writes the grants `GET /orgs/{org}/teams/{slug}/repos` returned and closes (writes the same sort key again with
`valid_to` set) every open `team_repo_ownership` row that GitHub no longer returns. It goes through the one snapshot
rule, `PlanOwnershipSnapshot` (a repo full name stands in for the project id). Scope of a close, all of it required:

- org = the run's org, `provider = 'github'`, `source = 'provider_access'`, and the run's GitHub org: only rows whose
  `repo_full_name` starts with `<github org>/` (the prefix `Collect` builds) are read or closed, because a team id
  `gh:<slug>` holds no GitHub org and one tenant can sync several GitHub orgs with the same slug. A row of another org,
  another GitHub org, another source (`inferred`, `manual`, `native`) or another provider is never read and never closed.
- only the teams whose repo listing reached a confirmed end in this run (`githubTeamCatalogRows.RepoListedTeamIDs`, less
  the close gate's exclusions below). A team whose
  listing failed fails the whole run (nothing is written, nothing is closed). A run that listed no team, and a run that
  did not select teams (members-only), closes nothing: "the measurement did not happen" is never read as "GitHub returned
  nothing". A team that is listed with an empty repo list is a real, complete answer, and its rows close.
- a team that GitHub no longer lists (deleted, or hidden from the credential) is a DROPPED team: its open rows close
  under the rule "A team that is no longer listed" below.
- a failed read of the open rows fails the run before the ownership write. It does not fail the run before every write: the
  catalog collector writes the team rows (and the other rows it selected) earlier in the same run, and only the
  `team_repo_ownership` write waits for the read.
- a grant that is still returned keeps the `valid_from` of its earliest open row, so a repeat run replaces the row instead
  of adding one, and an older open duplicate of the same grant is closed.

**GitLab `provider_access` project ownership is a snapshot, not an append.** GitLab writes
`team_project_ownership` (`source = 'provider_access'`), not `team_repo_ownership`. Each GitLab team catalog run that
selects projects (`GitLabTeamCatalogCollector.CollectTeamCatalog`, `internal/providersync/gitlab_team_catalog_route.go`)
asks `GitLabTeamCatalogClickHouseEffects.SnapshotOwnership` for the rows of the ownership write: the grants the group
`/projects` listings returned, plus a closing version (the same sort key written again with `valid_to` set) of every
open row GitLab no longer returns. It is the same one rule as GitHub and Jira, `PlanOwnershipSnapshot` (the project id
is the catalog id `{org}:gitlab:{native id}`); only the open-row read and the listed-team set are GitLab's.
The absence question for a catalog-keyed row asks GitLab by the numeric id (`GET /projects/:id`, a rename does not
hide it): the project still in the group's namespace holds the row; another namespace, or GitLab's own
`404 Project Not Found`, proves it gone; any other answer proves nothing. A row of the older path form is asked by
its path as before. Scope of a close, all of it required:

- org = the run's org, `provider = 'gitlab'`, `source = 'provider_access'`. A row of another org, another source
  (`manual`) or another provider (jira, linear, github) is never read and never closed, even with the same team id and
  project id.
- only the teams whose group `/projects` listing was read to a confirmed end in this run
  (`GitLabTeamCatalogRows.OwnershipListedTeamIDs`: the root group and every subgroup of the walk, less the close gate's
  exclusions below). A group that GitLab no longer lists (a deleted subgroup) is a DROPPED team: its open rows close
  under the rule "A team that is no longer listed" below. A group listed with no project is a
  real, complete answer, and its rows close. A project held by a group and by its subgroup is closed only where the
  listing dropped it.
- a failed listing closes nothing: under non-strict the whole walk is skipped (no write at all), under strict the run
  fails, and a listing that hit its page cap fails the collector (`ErrPaginationCapExceeded`) before any write. A run
  that did not select projects (teams-only, members-only) writes no ownership and closes nothing.
- a failed read of the open rows fails the run before the ownership write. The team, membership and project rows the
  run writes earlier are not undone.
- a grant that is still returned keeps the `valid_from` of its earliest open row: a repeat run replaces the row instead
  of adding one, and an older open duplicate (the writer before this change stamped each run's time) is closed. A closed
  row is not read as open, so a repeat run keeps its `valid_to` and a re-grant opens it again.

Tests (real ClickHouse, seeded through the real writers and the collector): `TestGitLabTeamCatalogClosesProviderAccessRowsGitLabNoLongerReturns`
(in `gitlab_team_catalog_ownership_snapshot_integration_test.go`); the census `TestJiraOwnershipWriterCensus`
names `SnapshotOwnership` and its planner `gitlabOwnershipSnapshot`.

**The close gate, GitHub and GitLab alike.** Every `provider_access` close goes through ONE gate,
`decideOwnershipClose` (`internal/providersync/ownership_close_gate.go`), before the snapshot is planned. A close runs only
when both of these hold; otherwise that scope closes nothing (its grants are still written, on their first-seen
`valid_from`), and the skip is loud: one WARN line `ownership_close_skipped` (org, provider, reasons, counts), a
`DegradedLeg` (`leg = ownership_close`, `outcome = skipped`) on the run's result, which the post-sync dispatcher stores in
`sync_runs.result.degraded` and counts as `native_failed_nonfatal` on `dev_health_team_catalog_dispatch_total`.

- **The listing is proven complete** (`ownershipListingProvesEnd`): the walker stopped on the provider's own end-of-list
  signal and no bound stopped the walk (`PageCollection.EndProven`, `internal/providerfoundation/pagination.go`). ONE
  reading of the continuation headers per walker decides both "follow the next page" and "the end is proven", so the two
  can never disagree: `githubPageStep` / `linkHeaderNext` for GitHub, `gitLabPageStep` for GitLab. GitHub: the `Link`
  header is read over every field line, with `rel` tokens space-split and compared without case (`rel="next last"`,
  `rel=NEXT` and a `rel="next"` in a second `Link` line are all followed). The end is proven only when no entry is
  `rel="next"` and every entry is `<URL>` with a non-empty URL, followed only by `;` parameters whose `rel` names at least one relation (`rel=""` proves nothing); with no `Link` at all, only on a page shorter
  than `per_page`. GitLab: the end is proven only when `X-Next-Page` is sent once and empty and no well-formed `Link`
  announces a next page; a malformed or non-positive `X-Next-Page`, no header (an end inferred from a short page) or a
  `Link` with `rel="next"` leaves that group's listing unproven. A caller bound (`StopAt`, `StopAfter`, `MaxItems`) never
  proves an end. Every page must decode as a JSON array: a 200 body `null` or an object is an error
  (`decodePage`), never a page with zero items. A page error, a non-2xx page and a page cap still fail or skip the run as
  above. Reason `listing_incomplete`; only the unproven teams keep their rows.
- **No other integration of the provider in the org.** The rows carry no integration key, and two integrations'
  configured scopes cannot be compared safely (a subgroup of the other's group, a numeric group id, a trailing `/`, an
  escaped path, another case), so when the org has ANY other ACTIVE integration of the same provider, the run closes
  nothing (reason `scope_shared`), whatever scope that integration names. Known limitation: the rows carry no per-integration key.
  The census is `teamCatalogScopeCensus.CountActiveSiblingIntegrations` (`internal/workerservice/team_catalog_clients.go`):
  the count of the org's other active integrations whose provider matches without case or surrounding space. A failed
  census read (`scope_census_failed`), no census, or a run with no integration id (`scope_census_unavailable`: the
  `dho sync teams` CLI verb, whose collectors carry no census) closes nothing; the CLI shows only the WARN line.

**A team that is no longer listed.** The GitHub, GitLab and Linear catalog writers do not deactivate a team
the provider stops listing (only Atlassian Teams does, and its close of a deleted team's memberships and links is its own
kind; the Jira catalog has no team of its own), so the team's `teams` row stays active and no reader's inactive-team rule
hides it. Earlier the gate read the open rows of the LISTED teams only, so the open ownership and membership
rows of such a team kept owning repositories, projects and members for ever. The gate now also takes the DROPPED teams of
the close: the teams that hold an open row of the close's table, `provider` and `source` (GitHub ownership: under the run's
`<github org>/` repository prefix; GitLab: under the run's root group, team ids starting `gl:<root>/`; memberships: the
provider's team ids) and that the run's TEAM LISTING does not return (`TeamListingEvidence`: GitHub `GET /orgs/{org}/teams`,
GitLab the root group's subgroups, Linear the workspace's teams). A dropped team's open rows close only when ALL of these hold:
1. the same scope proof as every close: no other active integration of the provider in the organization;
2. the team listing came in whole: its end proven (`ownershipListingProvesEnd`), and at least one team in it (a listing
   with no team is more often an access change than an empty organization: reasons `team_listing_incomplete` and
   `no_team_listed`);
3. the team is proven GONE: the team listing was ONE response (nothing can move inside one response), or the provider's
   own answer for that one team says so: GitHub `GET /orgs/{org}/teams/{slug}` answers its own 404 (`Not Found`, the
   body GitHub documents), GitLab `GET /groups/:id` (the full path) answers its own 404 (`404 Group Not Found`). A
   listing read by page number or offset loses a team that still exists when another team is removed between two
   requests, so for a listing of more than one response the absence is a CANDIDATE until the provider answers. For a
   cursor walk (Linear) the end of the walk is no proof either: the team is a candidate until Linear's own
   answer (`teams(filter: {key: {eq: KEY}})`, an empty node list) says it is gone.
A 200 (the listing lost the team: reason `team_absent_from_listing_still_there`), an answer for another slug or path (a
renamed team), a 404 with another body (a gateway), a 401/403/429/5xx, a failed read and a candidate past the run's
budget (`TeamAbsenceLookupBudget` = 100 per run, one answer per team for ALL closes of the run) close nothing and are
counted in a degraded leg (`leg = team_absence`) and one log line `team_catalog_dropped_teams` (counts only: no team id).
A member of a team proven gone is proven gone with it, without a lookup of its own (`teamGoneAbsence`); the writer's own
rules (a row newer than the run's read stays open) still apply. A team that comes back is a new fact on a new
`valid_from`. Not done here: the dropped team's `teams` row is NOT deactivated (its `members` and `repo_patterns` columns
keep the last roster and repositories the provider gave).

Tests: `TestDecideOwnershipCloseClosesOnlyProvenListingsOfAnUnsharedScope` (the gate),
`TestDroppedTeamsAreDecidedByTheListingTheScopeAndTheProviderAnswer` and the `...ThatIsNoLongerListed...` tests of
`dropped_team_close_integration_test.go` (the providers),
`TestGitLabPaginationEndProvenOnlyWhenXNextPageIsSentEmpty`,
`TestGitHubLinkPaginationEndProvenOnlyWhenTheWalkersLinkReadingFindsNoNext` and
`TestGitHubLinkPaginationEndNotProvenWhenACallerBoundStopsTheWalk` (the end signal and the page decode), the provider
subtests of `TestGitLabTeamCatalogClosesProviderAccessRowsGitLabNoLongerReturns` and
`TestGitHubTeamCatalogClosesProviderAccessRowsGitHubNoLongerReturns`, `TestGitHubOwnershipCloseFollowsEveryLinkFormItReadsAsNext`,
`TestOwnershipCloseNeverReadsANullOrObjectPageAsAnEmptyListing` and
`TestGitLabOwnershipCloseNeedsNoLinkNextBesideAnEmptyXNextPage` (real ClickHouse),
`TestTeamCatalogScopeCensusCountsTheOrgsOtherActiveIntegrationsOfOneProvider` (real Postgres, the migrated schema), and
`TestOwnershipCloseSkipsForAnyOtherActiveIntegrationEndToEnd` (real Postgres census into both collectors and real
ClickHouse).

One path: `run_team_autoimport` → `team_autoimport_<provider>.populate()` → `discover_*` → ClickHouse. (`LinearClient.iter_projects` is vestigial dead code, never a path.)

> **Three (legacy bridge) + three (native) chains reach `team_autoimport_<provider>.
> populate()` or bypass it entirely.**
>
> The first two rows name `src/dev_health_ops/api/internal/worker_sync.py`, which was removed with the Python api.
>
> | Producer | Chain | Honours the 3 flags? | Providers |
> |---|---|---|---|
> | Go post-sync River job → HTTP bridge → Python `populate()` | `internal/syncdispatchruntime/worker.go:93` (`RegisterTeamAutoimportWorker`, the one bounded-registry River kind this runtime hosts) → `internal/syncdispatchruntime/bridge.go:113` (`POST /api/internal/worker-sync/team-autoimport`) → `src/dev_health_ops/api/internal/worker_sync.py:269-278` (removed with the Python api) (`team_autoimport_reference`) → `workers/team_autoimport.py:228` (`run_post_sync_team_autoimport`) → `team_autoimport_<provider>.populate()` (file:line above) | **Yes** — reads `sync_options`' three independent booleans | jira always; github/gitlab/linear only when their native collector degrades (resolver/collector error, or no registered native collector) — see `teamCatalogAutoimportBridge` below |
> | Go reference-discovery River job → HTTP bridge → `run_team_autoimport_strict` | `internal/syncdispatchruntime/worker.go:83` (`referenceDiscoveryWorker`, registered unconditionally, unlike the gated team-autoimport kind above) → `internal/syncdispatchruntime/bridge.go:137` (`POST /api/internal/worker-sync/reference-discovery-populate`) → `src/dev_health_ops/api/internal/worker_sync.py:287` (removed with the Python api) (`reference_discovery_populate_reference`) → `workers/reference_discovery.py:226,217` (`run_reference_discovery_populate_for_sync_run` calling `run_team_autoimport_strict`) → `team_autoimport_<provider>.populate()` | **Yes** — `run_team_autoimport_strict` now threads `import_categories` from the canonical `SyncConfiguration.sync_options` the same way the post-sync path does (`workers/team_autoimport_categories.py`'s module docstring). Dispatch-blocking sprint/cycle discovery (Jira, Linear) stays unconditional regardless of category selection — dispatch itself only checks the `SyncRunReferenceDiscovery.status` column, never CH team/sprint rows directly, so gating the team/project/member WRITE is safe. Also used by backfill. | jira always; github/gitlab/linear only when their native collector degrades, same fallback as above |
> | Linear Go-native route — `internal/providersync` | `LinearTeamCatalogCollector` behind the SAME claim-free `TeamCatalogCollector` seam as github/gitlab below (`TeamCatalogDiscoveryExecutor` for reference-discovery, `teamCatalogAutoimportBridge` for post-sync) → `LinearReferenceCatalogRouteHandler.CollectReferenceCatalog` (GraphQL walk: teams, members, projects, cycles/sprints) → `LinearReferenceCatalogClickHouseEffects`, `source='native'` | **Yes**, plus the drift-review engine (`team_drift_review.go`/`identity_drift_review.go`, shared by all three native routes): every observed team ALWAYS records a `team_provider_observations` row; `applyTeamSyncPolicyGuard` excludes a non-auto-apply-`sync_policy` team from the write and (policy 1 only — policy 2 stages nothing) diffs it against the persisted row, staging/superseding/resolving `team_drift_changes` rows; `applyTeamMembershipConflictGuard` excludes a membership conflicting with an active manual membership/fallback to a different team AND stages the conflict as an identity `team_drift_changes` row, resolving/superseding stale pending rows for members no longer observed. Sprints/cycles stay unconditional, same rule as the bridge row above. | linear, when its native collector is reached |
> | GitHub Go-native route — `internal/providersync` | native (`TeamCatalogCollector`, both guards — sync_policy + membership-conflict, same shapes as Linear's, both now backed by the staged-review engine — plus `team_repo_ownership` via `provider_access`) | **Yes**, same staged-review behavior as Linear | github, when its native collector is reached |
> | GitLab Go-native route — `internal/providersync` | `GitLabTeamCatalogCollector` (registered `Native["gitlab"]` + `case "gitlab":` in `ResolveClient`, same shape as Linear/GitHub) walks root/subgroups/per-group-projects/native-projects in `discover_gitlab`'s ONE unified walk → writes `teams`/`team_project_ownership`/`team_memberships` (`source='provider_access'`) + native `projects`, same tables Linear's native route uses. `applyGitLabTeamSyncPolicyGuard` and the shared `teamDriftMembershipViewConflictsWithManualState` (one check for every provider) mirror Linear's corrected any-other-team-differs guards, both backed by the staged-review engine. **Non-strict walk failure ≠ Linear's partial-prefix preservation**: Python's `_populate_async` has no inner per-stage catch (`team_discovery.py:225-278`), so a non-strict failure anywhere in the walk returns a clean `TeamCatalogResult{Skipped: true, SkipReason: "<stage>_fetch_failed"}` -- no writes, no partial rows -- reported as `TeamCatalogOutcomeSkipped`, never a silent zero-row "native" success. Strict re-raises unchanged. A group's `/members` read is the one per-group arm: under non-strict, a classified rate limit on it ends the walk with that error before any write, so the worker snoozes the auto-import (outcome `rate_limit_deferred`, as for the GitHub roster); any other class skips only that group's memberships (`SkippedTeamMemberships`, `gitlab_team_catalog_member_fetch_failed`). The direct departure lookup of a member the list lacks (GitLab and GitHub) follows the same rule: under non-strict, a classified rate limit on it ends the run with that error before the membership write, so the worker snoozes; plain 403 and 5xx stay unproven and the member stays open. | **Yes** | gitlab, when its native collector is reached |
>
> **Drift-review parity:** the three rows above use the drift-aware projector, ported (`team_drift_review.go`, `identity_drift_review.go`), shared by all three native collectors via the same guard wrapper seam, canonical-JSON-encoding and change-id-hashing byte-parity with `clickhouse_team_drift_projector.py`/`clickhouse_identity_drift.py` proven by 4 live-python-oracle pairs (`team-catalog/drift/*`, `identity-drift/review/*`). Not yet ported: `resolve_missing_provider_changes` (no native call site ever passes it `True`, confirmed by reading every `team_autoimport_<provider>.py` call site — genuinely out of scope, not a gap).
>
> ```mermaid
> flowchart LR
>     subgraph bridge["Legacy bridge (unchanged)"]
>         PS["Go post-sync River job"] -->|"HTTP"| PYPOP["team_autoimport_&lt;provider&gt;.populate()"]
>         RD["Go reference-discovery River job"] -->|"HTTP"| PYPOP
>     end
>     subgraph native["Native"]
>         TCDE["TeamCatalogDiscoveryExecutor<br/>(reference-discovery)"] --> COLL{"registered native<br/>collector?"}
>         TCAB["teamCatalogAutoimportBridge<br/>(post-sync)"] --> COLL
>         COLL -->|"linear"| LTCC["LinearTeamCatalogCollector"]
>         COLL -->|"github"| GTCC["GitHub collector"]
>         COLL -->|"gitlab"| GLTCC["GitLab collector"]
>         COLL -->|"no / degraded"| PYPOP
>         LTCC --> GUARDS1["sync_policy + membership-conflict guards"] --> CH[("ClickHouse: teams,<br/>team_memberships,<br/>team_project_ownership,<br/>members, projects, sprints")]
>         GTCC --> GUARDS2["sync_policy + membership-conflict guards<br/>+ team_repo_ownership"] --> CH
>         GLTCC --> GUARDS3["walk-parity skipped outcome"] --> CH
>     end
>     PYPOP -.->|"source='native' rows stop<br/>once a provider's bridge<br/>fallback never fires"| CH
> ```
>
> **`alembic/versions/0112_split_auto_import_teams_into_three_categories.py`** replaced
> the single "Auto-import teams, projects & members" checkbox with three independently-selectable
> `sync_options` keys (`auto_import_teams`/`auto_import_projects`/`auto_import_members`, each off by
> default). Both chains that reach `populate()` honour that selection for the
> WRITE side (teams/team_memberships/team_project_ownership rows); only the always-on reference-data
> paths (Jira/Linear sprint and cycle discovery) run unconditionally, because dispatch depends on
> the `SyncRunReferenceDiscovery` ledger status, never on those CH rows existing. See the Manual QA
> walkthrough in §4 for the sync-config UI path.
>
> **The switches stay independent, and a link needs an imported team.**
> A run with members or projects on and teams off writes a `team_memberships` or `team_project_ownership`
> row only for a team that already has a `teams` row (in any version: an inactive or deleted team was
> imported); a team the same run writes (teams on) counts too. The open link rows of a team that was never
> imported are not written; a closed row is always written, because it closes a row the store holds. One
> shared helper decides it for every catalog (`providersync.KeepLinksOfImportedTeams`: GitHub, GitLab,
> Linear and Jira catalogs, and the Atlassian teams write), and it logs `team_links_of_unimported_teams_not_written`
> with counts. The `jira_legacy` ops-team ownership rows are exempt: they name `jira:<ops team id>` (the ops-team
> links row of "Team ids"), an id no writer of `teams` holds by design.
>
> **A fourth, architecturally SEPARATE `team_repo_ownership` producer: the sync-derived `inferred` row, never routed through `team_autoimport_<provider>.populate()`
> at all.** Triggered as a sibling writer in `NativePostSyncService.Fanout`
> (`internal/syncdispatchruntime/native_post_sync.go`'s `publishTeamRepoOwnershipDerivation`,
> pattern = `publishTeamAutoimport` just above), publishing a new bounded-registry River kind
> (`sync.team_repo_ownership_derivation`, `internal/jobcontract/types.go`) consumed by a Go worker
> (`internal/syncdispatchruntime/worker.go`) that calls
> `internal/providersync/team_repo_ownership_derivation_clickhouse.go`'s
> `TeamRepoOwnershipDerivationService.Derive` -- pure ClickHouse read + derive + write, no provider
> fetch, fires on every sync (see §1.1's diagram for the resolution logic). Unlike every row in the
> table above, this producer never calls `populate()` and is not gated by the three `sync_options`
> flags: it derives from already-synced `team_project_ownership` (however THAT got populated -- any
> row of the table above, or the Linear-native route, §1.1) joined against `work_items`/
> `work_item_dependencies`/`work_graph_issue_pr`, so it runs for every provider combination, not just
> GitHub. It also carries no prerequisite completion key against those OTHER producers (2026-08-28): a brand-new org's first qualifying sync
> can run this producer before team-autoimport's async Python bridge or the workgraph builder have
> landed their own writes, observed as the `inputs_not_ready` telemetry outcome rather than an
> error -- it converges on that org's next qualifying sync, since this producer is idempotent and
> re-triggered by every sync with git-or-work-items data.
>
> **Deploy ordering:** this producer's
> `worker_job_routes` route row (alembic migration seeding `sync.team_repo_ownership_derivation`,
> river/unconditional/no Celery rollback) must land in Postgres BEFORE or WITH the worker image that
> carries this code -- if the worker image ships first, every publish attempt hits a deterministic
> outbox rejection (`publish_not_permitted_for_route`) that `publishTeamRepoOwnershipDerivation`
> swallows by design (non-fatal, same as team-autoimport), so the fanout's OTHER
> handoffs keep succeeding while this one silently never queues. "Non-fatal" does not mean "silent": the swallow also records the `route_missing` telemetry outcome (ERROR-level
> slog too) -- but the deploy-ordering requirement itself does not go away: land the migration
> first or with the image, every time.

**Two member representations — do not conflate:** `team_memberships` (edges) — auto-import's own record of provider-observed membership, all 4 providers — feeds drift/conflict review (§0.5) **and** is the PROVIDER (fallback) attribution layer: consulted only when an identity has no admin mapping at all (see the callout under "Why this exists"). (A third, the mixed-provenance roster column `teams.members`, is removed: no reader, no writer.) `teams.manual_members` (roster) = the genuinely admin-EXCLUSIVE facet roster, written only by `ClickHouseTeamAdminService.add_members`/`remove_members`/`set_members` (the admin Identities screen and drift-approval); together with `identities.team_ids` it forms the ADMIN (override) layer the ladder tries FIRST. **Chain:** members → assignee identity → issues → PRs/MRs → (maybe) commits; commit authors are a separate git-side source, member↔author reconciliation deferred.

> **Identity must match what the assignee path produces — UNDER THE ORG ALIAS MAP.**
> Both consumers key on the *resolver-consumed* identity. Auto-import resolves each member through the
> **same** `IdentityResolver` the assignee path uses — `load_identity_resolver()` (the global
> `identity_mapping.yaml` / `IDENTITY_MAPPING_PATH`) — via `IdentityResolver.membership_facets`, so an
> **aliased** member resolves to the **same canonical identity** an aliased assignee does (e.g.
> `github:lead` → `lead@example.com`), and a non-aliased member stays `github:<login>` /
> `gitlab:<username>` / `jira:accountid:<account_id>`. Deriving the identity directly (bypassing the
> alias map) is the bug that broke aliased orgs. `membership_facets` returns *every* identity an
> assignee for this member could resolve to — the no-email identity, the provider-qualified id, AND
> (when the member has an email) the resolver-mapped canonical + normalized **email**. ALL of them are
> persisted to the `team_memberships.identity_facets` `Array(String)` column (migration **060**); the
> loader `argMax`-reads it and fans **every** facet into the ladder's `member_by_identity` (alongside
> the legacy `raw_provider_user_id` = `facets[0]` + `raw_email` slots), **and** writes them to the
> provider team roster (`TeamResolver`; the `teams.members` column was removed). This closes the deferred
> **email-alias-distinct-canonical** edge: when an org maps a member's provider id and
> email to *different* canonicals (`github:lead` → canonicalA, `personal@…` → canonicalB), an assignee
> resolving to canonicalB now hits the canonical ladder directly with `assignee_membership` provenance
> instead of the weaker roster fallback. The `member_id` **primary** keeps its `gh:`/`gl:`/`jira:<id>`
> form (untouched — it is the ReplacingMergeTree dedup key). A `members` cell is `yes` only when this
> end-to-end resolution is **proven** (a no-email assignee — aliased AND non-aliased — resolves to the
> auto-imported team via *both* paths —
> `tests/workers/test_team_autoimport_e2e_sync_surface.py` (removed with the Python api)), not when a row is merely written.

- **Resolver row (CS2):** the precedence resolver (`resolve_team_attribution`) is exercised for all
  four providers — Linear (`test_issue_project_wins_over_linked_issue`,
  `test_assignee_membership_wins_over_linked_issue`), GitHub (`gh:` items in
  `test_project_ownership_wins_over_linked_issue` / `test_repo_ownership_wins_over_linked_issue`),
  GitLab (`test_gitlab_mr_resolver_precedence_with_gitlab_donor` — MR as item + GitLab issue as
  same-provider donor), Jira (`test_jira_issue_project_wins_over_linked_issue`,
  `test_assignee_membership_wins_over_jira_linked_donor`). (Provider *link-capture* — distinct from
  the resolver — is also tested per provider, e.g. `test_gitlab_captures_external_key_*`.)
- **Chart and drilldown team attribution:** Investment Sankey, GraphQL TEAM
  flow-matrix/chord, GraphQL REPO flow-matrix's cross-repo team bridge, team
  Cycle Time × Throughput quadrant axes, work-unit investment team evidence,
  issue drilldowns, and flame issue details read the primary
  `work_item_team_attributions` snapshot before rolling up or displaying team
  identity. Cycle-time rows can still provide activity windows, durations,
  work-scope/repo/type bridges, and unassigned/no-WITA detail rows, but not the
  owning team identity.
  The Investment team **scope** and the investment-path sankey `teamCoverage` are the exception:
  they read repository ownership, not this snapshot. The non-investment coverage path
  (`useInvestment` unset or false) counts `work_item_completion_daily.team_id`.
- **Which edges linked-issue inheritance considers:** the donor
  preload in `metrics/job_work_items.py` unions the **stored** inheritable
  edges for the items being recomputed with this run's **fresh** ones. Fresh
  edges remain authoritative for their own
  `(source, target, relationship_type)` key, and
  `build_linked_issue_team_resolver`'s `latest_edge` collapse settles any
  conflict by `last_synced`, so a relationship retyped `relates_to` →
  `blocked_by` still supersedes the stored inheritable row. On an equal
  `last_synced` the inheritable row wins: one sync can write a native
  `relates_to` and a text `Blocks` link for the same pair, and the native donor
  stays. Before this,
  only the fresh edges were considered: because attribution rows are
  re-stamped on every run, a PR whose edge had aged out of the sync window
  was rebuilt as `unassigned`, superseding its own earlier correct
  `linked_issue` attribution (69 items org-wide at the time of the fix).
  Removed links do NOT resurrect, even though `work_item_dependencies` is
  insert-only and carries no tombstone. The providers re-extract an item's
  links on every sync and stamp them `last_synced=now`, so a link still
  present upstream reappears among this run's fresh edges. A stored edge is
  therefore discarded when the same item produced a fresh edge with the **same
  `relationship_type_raw`** this run — positive evidence that *that* extractor
  ran and simply did not re-emit the link. The proof is per provenance, not
  per item, and the distinction is load-bearing: GitHub edges come from the PR
  body (always parsed) and from Linear linkback comments (gated by
  `GITHUB_FETCH_COMMENTS`, capped by `GITHUB_COMMENTS_LIMIT`), so a fresh body
  edge is no evidence about comment extraction — treating it as such would
  delete stored `github_comment_linear_url` edges and decay precisely the
  linkback population this fix protects (`linear_attachment` is the dominant
  edge kind in the store). Where that per-extractor evidence is absent,
  "removed" and "that extractor did not run" are indistinguishable, so the
  stored edge is kept rather than risk re-introducing the decay. A retype
  changes the raw value, so `latest_edge`'s recency collapse remains the
  backstop there.
  (Verified in the dev store: 1,263 edges are stamped in the same pass as
  their source item, and all 25 that lag their item belong to items that also
  have fresh edges — i.e. the extractor ran and those links were genuinely
  dropped upstream.) Residual: removals are detected per provenance, so an
  item that loses its LAST edge of a given kind emits no fresh edge of that
  kind and its stored one keeps donating until another appears. Closing that
  needs a sync-layer "this extractor ran and found nothing" marker (an
  empty-snapshot tombstone), a known limitation. The residual errs
  toward *preserving* a team — the opposite failure direction from the decay
  this fix removes.
  A teamed → `unassigned` transition across recomputes is counted by
  `devhealth_work_item_team_attribution_downgrades_total` and logged at WARN
  — it is always a bug, never a precedence change.
- **Cross-provider donor edges:** the same union now exists in the
  Go work-item writer (`internal/providersync`), which had never read
  `work_item_dependencies` at all — original design, not a regression.
  Per-provider fresh-edges-only was sound *within* a provider and wrong across
  providers: `ghpr:…#1794 --relates_to--> linear:ENG-3914`
  (`relationship_type_raw = linear_attachment`) is minted **exclusively by the
  Linear sync** from a Linear attachment, and the GitHub writer never mints a
  `linear:` target, so the edge was structurally invisible to the side that
  would inherit from it. Because every sync run re-stamps a row per item,
  `unassigned` included, and a sync row always outranks the daily on
  `max(computed_at)`, the last writer to touch the item was always the one
  incapable of seeing the edge — deterministic, not a race. 85 prod items on
  2026-08-23 (82 on 2026-08-20; the population was growing).
  The Go loader now reads the stored inheritable edges for the items being
  recomputed **before** it resolves donor targets, so the donor item is loaded
  too, and prunes them on the same
  `(source_work_item_id, relationship_type_raw)` provenance key Python uses.
  That key shape is pinned by test on BOTH sides
  (the sync-time loader test is removed with the loader; `tests/metrics/test_cross_provider_donor_edges.py` is removed with the Python api): both runtimes write
  `work_item_team_attributions` for the same items, so a divergence in it
  would silently change attribution from whichever side drifted.
  **Failure policy differs from Python deliberately:** the Go read retries once
  and then FAILS THE UNIT (D17). Degrading would re-stamp `unassigned` over
  correct rows with nothing in the row saying the run was blind; Python's
  degrade-and-continue at the equivalent site is catalogued as a
  silent-degradation defect, not a precedent.
  **The sync unit no longer runs this derivation.** A work-items
  sync unit writes raw rows only. It writes no `work_item_team_attributions`
  row, and each provider's sync sink refuses one. The daily family
  `work_item_attribution` (`internal/jobs/metrics/daily`) is the one writer of
  the table, from stored rows. The unit result payload no longer carries
  `team_inheritance` (`{stored_edges_merged, donor_rescues,
  cross_provider_rescues}`), nor `team_attribution_written`,
  `derived_destinations_implemented`, `derived_destinations_unimplemented` and
  `watermark_held_for_derived_gap`. A unit logs
  `providersync.work_items.derived_tables_left_to_daily_job` and counts
  `dev_health_work_item_derived_tables_left_to_daily_job_total{provider}`.
- **Which evidence refs bridge a work unit to a team:** the
  Investment `unit_team` resolution reads **both** the `issues` **and** the
  `prs` arrays of `work_unit_investments.structural_evidence_json`. A `prs`
  entry is a work-graph node id (`{repo_uuid}#pr{number}`, minted by
  `work_graph/ids.py:generate_pr_id`), a different id space from
  `work_items.work_item_id`; it is resolved through the `repos` table into the
  provider's work-item namespace (`ghpr:{owner}/{repo}#{n}` for GitHub,
  `gitlab:{group}/{project}!{n}` for GitLab MRs) and then joined against the
  same primary `work_item_team_attributions` snapshot. A repo UUID that
  resolves to more than one provider fails closed and bridges nothing, since
  electing one by `argMax` could attach the other provider's team; that guard
  only covers the window before the two `repos` rows merge, and making the id
  seed provider-aware is a known limitation. This adds no attribution
  logic of its own — it reuses the team the resolver already computed for the
  PR/MR work item, with that resolver's precedence and provenance — so a unit
  whose PR has no primary attribution row still resolves `unassigned`. Before
  this, `issues` was the only bridge and a unit with an empty `issues` array
  collapsed to a false `TEAM:unassigned` even when its PR was already
  attributed (49.6% of the unassigned effort in the 2026-08-22 prod probe).
  The CTE has exactly one definition —
  `api/queries/investment.py:build_unit_team_subquery` — rendered by the five
  investment fetchers, `fetch_investment_quality_stats`' team-scope join and the
  GraphQL Sankey compiler (the analytics coverage resolver does not use it
  and reads repository ownership); it was
  previously copy-pasted into all eight, where a partial edit made the views
  disagree about which units have a team. Person cohort selection reads ClickHouse `identities`
  membership (`team_ids`) instead of metric rollup team snapshots so a person's
  current team comparison does not lag behind admin/team-autoimport membership.
- **Why it matters:** the team/project/member **dimension** is populated by the per-provider
  team/project/member sync. **"Auto Import" is a UX option** (checkboxes to import teams, projects,
  and members from an integration → `run_team_autoimport`, writing ClickHouse directly); manual
  fallback is the separate explicit-override option. Because jira/github/gitlab work items carry
  `native_team_key = None` (only Linear sets it real), non-Linear attribution depends *entirely* on
  this dimension — so its coverage cells are the highest-risk. 
- **Test coverage:** the dimension's test holes are asserted —
  gitlab/members (was normalized but never asserted), gitlab epics (`gitlab_epic_to_work_item`), jira
  team/member coverage (403-skip + member de-dupe), linear **and** jira native `ProjectRecord` fields
  (linear native projects ARE ingested via `team.associations.project_keys` — the prior "not ingested"
  note was wrong; it was only a *test* gap, now closed), and gitlab nested-subgroup specificity.
  **Plus an attribution-correctness fix:** github/gitlab/jira auto-import now write the
  *resolver-consumed* member identity (see the §0.4a identity callout), so a no-email assignee actually
  resolves to its team via both the canonical ladder and the roster — previously the roster stored a
  bare login the resolver never matched, so member attribution silently missed for no-email
  github/gitlab/jira assignees. The matrix above is the source of truth for what is/ isn't proven.
- **Email-alias-distinct-canonical edge:** the canonical ladder now indexes
  *every* facet a member resolves to via the `team_memberships.identity_facets` `Array(String)` column
  (migration 060) + loader fan-out, so a member mapped to *two different* canonicals (provider id →
  canonicalA, email → canonicalB) attributes via the ladder on **either** canonical — previously only
  `facets[0]` + `raw_email` were indexed, so an assignee resolving to canonicalB missed the ladder and
  fell back to the weaker roster path. Proven in `tests/test_team_autoimport_executor.py` (removed with the Python api) (canonicalB
  ladder hit) + the provider×entity writer assertions in
  `tests/workers/test_team_autoimport_{github_gitlab,jira,linear}.py`.

### 0.5 Drift-review reconciliation (on ClickHouse)

Drift review is the admin workflow that detects when provider discovery disagrees with the curated/manual config and
lets an admin approve or dismiss each change. It runs natively on ClickHouse; the four admin endpoints and the web
`PendingChangesPanel` serve it.

**Provider-observed vs curated split.** Two layers are kept apart: provider-observed state and curated state. The CH `teams` `ReplacingMergeTree` holds a single curated
row. Three sidecar `ReplacingMergeTree` tables hold the review state, while `teams FINAL` stays the
resolved catalog every reader (§0.1–0.2) keeps using:

| Table | Role |
|---|---|
| `team_sync_policies` | per-team drift policy sidecar (`sync_policy`, `managed_fields`); kept off `teams` because `ClickHouseTeamAdminService.create_or_update` rewrites the whole team row (`provider=""`, `native_team_key=None`) on every update and would clobber any policy stored there |
| `team_provider_observations` | provider-observed truth layer — what discovery last saw, keyed `(org_id, provider, native_team_key)` |
| `team_drift_changes` | pending-review read model (decision table) keyed `(org_id, change_id)`; `status ∈ pending / approved / dismissed / resolved / superseded` |

**Policy (low-cardinality, default-safe).** `sync_policy = 0` (auto-apply) is the default, so
existing orgs see **no behavior change** — discovery writes straight to `teams`. Only `policy 1`
(flag-for-review) routes managed-field changes (`name`, `description`, `project_keys`,
`repo_patterns`) into the pending lane instead of clobbering the catalog. Provider membership
imports also gate attribution-impacting `team_memberships` rows when they conflict with a manual
membership or `manual_attribution_fallbacks(scope_type='member')`; the
`teams.manual_members` roster is then updated surgically on approval (the `teams.members` roster is gone; a staged change for the retired field `members` is superseded). `policy 2` is
manual/none. `status` / `change_type` are
low-cardinality strings, not `Enum8`, to avoid enum-widening migration ordering before new values
can be emitted.

**Drift-aware projector.** The final team write in the four auto-importers
(`workers/team_autoimport_{github,gitlab,jira,linear}.py`) **and**
`ClickHouseTeamAdminService.import_teams` route through one projector instead of scattering policy
logic: it always records the latest `team_provider_observations` row, reads the team's policy, then
either applies observed values into `teams` (policy 0, current behavior) or emits/refreshes a
`team_drift_changes` pending row per changed managed field (policy 1).

**`change_id` value-fingerprint + lifecycle (correctness-critical).** `change_id =
hash(org_id, entity_type, entity_id, change_type, field, old_value_json, new_value_json)` —
it fingerprints the *values*, not just `(team, field)`, so a dismissed `A→B` does not wrongly
suppress a later `A→C`. The projector enforces:

- **No resurrection** — if a `change_id` already exists as `dismissed` or `approved`, do NOT
  re-insert a `pending` row for the same value pair; only a *different* fingerprint creates new
  pending drift.
- **Supersede** — a provider value change for the same `(team, field)` marks the prior `pending`
  row `superseded` and inserts a new `pending` row.
- **Resolve** — drift that disappears from discovery marks stale `pending` rows `resolved`.

**Endpoints repointed by `change_id`.** `ClickHouseTeamDriftService` backs the four endpoints over
`team_drift_changes FINAL`: `GET /admin/teams/pending-changes` lists flagged drift; approve/dismiss
act **by `change_id`** (`{change_ids: [...], approve_all|dismiss_all}`, replacing the old racy
index-based wire) — approve applies the observed value into `teams` via `create_or_update` and marks
the change `approved`, dismiss marks it `dismissed` (catalog unchanged). `POST
/admin/teams/trigger-drift-sync` is removed: it dispatched a `sync_team_drift` Celery task that has
had no consumer since the task itself was deleted as dead code. The web side adds `FlaggedChange.change_id`
and sends `change_ids`. All three tables join the org-deletion purge path.

> **Identities/members slice.** Member/identity drift +
> `manual_attribution_fallbacks(scope_type='member')` reconciliation reuses `team_drift_changes` via
> `entity_type='identity'`, `change_type='membership_changed'`, and `field ∈ {'team_memberships',
> 'manual_attribution_fallbacks.member'}`. Provider auto-import gates the `team_memberships`
> attribution dimension before write-through whenever the
> provider row would replace a manual membership or member fallback. Approving inserts the provider
> membership, expires the conflicting manual row/fallback, and adds the incoming member facets to
> `teams.manual_members` (via
> `ClickHouseTeamAdminService.add_members` — see below); dismissing leaves both the catalog and
> attribution dimensions unchanged.
>
> **Cross-reference.** `team_memberships` is the PROVIDER (fallback) attribution layer (see the callout in "Why this exists" above and §0.2 rows 4/6) — read
> only when an identity has no ADMIN mapping (`identities`/`teams.manual_members`) at all. Approving a
> pending identity change here inserts the provider's row into `team_memberships` under ITS OWN
> auto-import `source` (`provider_access`/`native`/`jira_legacy`) — it does not relabel the row
> `manual` and does not touch `identities.team_ids`. **This is one of the two genuinely
> admin-exclusive writers of `teams.manual_members`** (the admin Identities screen is the other;
> `/org/admin/teams` itself has no member-editing endpoint at all — confirmed by tracing every write
> site): `apply_identity_membership_change` calls
> `team_admin.add_members`/`remove_members` directly, which writes `teams.manual_members`. So approving a drift change here DOES mint an admin
> (override) mapping — a human clicking "approve" is itself the admin action that earns override
> status, even though the underlying data originated from provider auto-import.

### 0.6 Provenance of attribution rows

**The table has no writer/origin column.** `work_item_team_attributions` is
`ReplacingMergeTree(computed_at)` (migrations 051, widened by 053) with no column recording which
transport or code path wrote a given row. A row written by a future non-authoritative path (a stray
direct Go write, a manual backfill script, a different environment) is indistinguishable from an
authoritative Python-computed row after the fact — there is nothing in the schema to tell them apart.
Anyone adding a second writer to this table must either add a provenance column first or accept that
divergence will be silent.

### 0.7 Python compute deleted entirely (2026-09-06)

`compute_work_item_
team_attributions` (and its `work_item`/`work_item_state` siblings, `compute_work_item_metrics_
daily`/`compute_work_item_state_durations_daily`) is deleted from the codebase entirely —
`WorkItemAttributionExecutor`/`WorkItemExecutor`/`WorkItemStateExecutor` (native Go,
`internal/jobs/metrics/daily/`) are the only writers of `work_item_team_attributions`/`work_item_
metrics_daily`/`work_item_user_metrics_daily`/`work_item_cycle_times`/`work_item_state_durations_
daily` for the daily-partition path. The HTTP compatibility bridge to Python does not carry
these three families; `families.json`'s `python` field now reads `"DELETED
-- ..."` for each.

Python was also the oracle ("Python is still authoritative for the precedence
ladder's correctness... the Go port... is verified against it") for the SEPARATE ingest-time
derivation this section does not cover (`internal/providersync`'s `resolve()`, run per-provider at
sync time, not at daily-partition time) — that oracle relationship is gone too, and the work-items sync unit no longer runs that derivation: it writes raw rows only. Prod Celery has
been stopped since 2026-08-19, so the Python callers that used to invoke `compute_work_item_team_
attributions` (`job_daily.py`'s daily job, `job_work_items.py`'s `run_work_items_sync_job` via
webhook/backfill Celery tasks) never execute in production regardless. The live-Python comparison
tests (`internal/providersync/*_oracle_test.go`'s `Test*MatchesLivePythonProduction` functions for
these three families) are converted to frozen-golden comparisons against a checked-in snapshot
(`internal/providersync/testdata/oracle_frozen/`, captured before deletion) instead — see that
directory's README.md. `resolve_team_attribution` itself (the precedence-ladder function §1 below
describes) is UNCHANGED and still Python — only the two wrapper functions that packaged its output
into `work_item_metrics_daily`/`work_item_team_attributions`/`work_item_state_durations_daily`
records are gone.

### 0.8 Readers fail closed on an identity they cannot resolve

Two readers outside this repository pick a team from rows that can disagree. Both fail closed:
when the rows name different answers, the reader gives none, and never picks a winner.

- **A work item id under two repositories (the team vote).** `work_item_team_attributions` is
  keyed by (`repo_id`, `work_item_id`), but an evidence ref in
  `work_unit_investments.structural_evidence_json` carries the id only, and a jira or linear id
  has no repository part. When the latest primary rows of one id sit under more than one
  repository AND name more than one team, the id gives no vote. The same team under two
  repositories still votes once. Several primary teams on one repository's item keep the vote's
  tie-break (larger team id). Readers: dev-health-go `readers.ReadTeamThemeMix`, and acr's
  owning-team evidence vote (`devhealthfacts`, the project roll-up's work units without a repo
  link).
- **An ownership row whose two columns name two projects.** `team_project_ownership` names a
  project by `project_id` and by `project_key`. When the two resolve to different projects,
  the row gives the team neither project. A clean row for the same team and project still
  counts. Readers: dev-health-go `readers.ProjectOwnershipJoinSQL` and
  `ProjectOwnershipCatalogJoinSQL` (from v0.50.0), so the project rollups, the work-item
  authorization relation and acr's team project reach. acr's graph producer applies the same
  rule to its team-project edges.

**The served readers in this repository.** Every reader fences the snapshot to the
newest `computed_at` of each (`repo_id`, `work_item_id`), never of the id alone, so a copy written
earlier under another repository is still read. Then:

- **The other side carries the repository: join on it.** The flow-matrix REPO dimension
  (`internal/queryapi/analytics/flowmatrix.go`, `teamScopedRepoWorkItemTeamAttributionSource`) and
  the Home signal attribution (`internal/queryapi/home/queries_signal_attribution.go`) join each
  `work_items` copy to the rows of its own repository. A team's view reads the copy in the team's
  repositories, never a newer copy elsewhere.
- **The other side has no repository: fail closed, by the rule above.** `work_item_cycle_times`,
  a membership `node_id` and an evidence ref name the item by id only. An id whose primary rows
  span more than one repository and more than one team gives no team; the same team under two
  repositories is one row; a copy with no team gives way to a copy that names one. Readers: the
  flow-matrix TEAM dimension, the issues drilldown (`internal/queryapi/drilldown/issues.go`), a
  person's issues (`internal/queryapi/people/drilldownissues.go`), the team cycle / throughput
  quadrant (`internal/queryapi/quadrant/quadrant.go`), the throughput flames
  (`internal/queryapi/aggflame/clickhouse.go`), the explain page's evidence team
  (`internal/queryapi/investmentexplain/workunitreader.go`) and the work-unit team vote
  (`internal/queryapi/workgraph/teamattribution.go`). The team-scoped sources judge the rule on the
  primary rows and then take the co-owner rows of the ids that pass.
- **Already keyed by repository:** `internal/queryapi/linkeditems`, and the daily readers
  (`work_item_scope_read.go`, `work_item_team_view.go`, `work_item_state_native_clickhouse.go`,
  `ai_impact_incident_team_clickhouse.go` in `internal/jobs/metrics/daily`).

Each reader has a real-ClickHouse cell on one fixture (`crossorg.SeedAmbiguousItemIDs`): an id per
provider with two teams at one `computed_at`, two teams with one copy newer, one team twice, and a
team plus an unassigned copy.

---

## 1. Attribution cascade (decision flow)

> **Implemented model: see §0.** The resolver applies the (now 9-source) staged precedence in §0 (`native_team > issue_project > project_ownership >
> repo_ownership > assignee_membership > linked_issue > author_membership > manual_fallback >
> unassigned`) — `linked_issue` is now a true fallback below ownership/assignee, the issue's own
> project key resolves as `issue_project`, and a PR/MR author resolves as its own `author_membership`
> tier, below `linked_issue` and above `manual_fallback`. The 4-tier cascade below predates that
> change and is kept for historical context; where they differ, **§0 governs**.

`resolve_base_team()` runs tiers 1–3; the linked-issue resolver is tier 4. The
first match wins and nothing ever overrides a real team.

```mermaid
flowchart TD
    A["Work item"] --> B{"Tier 1: ProjectKeyTeamResolver<br/>resolve(work_scope_id)"}
    B -- match --> T["team_id"]
    B -- miss --> C{"Tier 2: retry with project_key<br/>(Linear TEAM key)"}
    C -- match --> T
    C -- miss --> D{"Tier 3: assignee membership<br/>assignee in admin manual_members or provider team_memberships?"}
    D -- match --> T
    D -- miss --> E{"Tier 4: LinkedIssueTeamResolver<br/>linked donor issue has a team?"}
    E -- match --> T
    E -- miss --> U["normalize to 'unassigned'"]

    T --> N["normalize_team_id / normalize_team_name"]
    U --> N
    N --> R[("stamp team_id on the row")]
```

### 1.1 Ownership derivation (current, §0)

The 4-tier cascade above predates ownership derivation entirely. `team_project_ownership` and
`team_repo_ownership` are not admin-authored — they are written by the sync, and the admin
override layer (`identities`/`teams.manual_members`) sits **on top of**, not inside,
that derivation:

```mermaid
flowchart TD
    SYNC["Sync: Go post-sync River job<br/>internal/syncdispatchruntime/worker.go:93 (RegisterTeamAutoimportWorker)<br/>-- bridge.go:113 --&gt; POST /api/internal/worker-sync/team-autoimport<br/>-- api/internal/worker_sync.py:269-278 --&gt; run_post_sync_team_autoimport<br/>-- workers/team_autoimport.py:228 --&gt; team_autoimport_&lt;provider&gt;.populate()<br/>(per-config teams/projects/members selections)"]
    SYNC -->|"GitHub only -- team_autoimport_github.py:139 (_repo_ownership_rows), source=provider_access"| TRO_direct["team_repo_ownership (direct)"]
    SYNC -->|"GitLab -- team_autoimport_gitlab.py:137 (_project_ownership_rows), source=provider_access"| TPO["team_project_ownership"]
    SYNC -->|"Jira / Linear -- team_autoimport_{jira,linear}.py, source=native"| TPO
    LGN["Linear Go-native route (ACTIVE since 2026-08-29 --<br/>bypasses the Python populate() path)<br/>internal/providersync/linear_reference_catalog_route.go:386-390 (per-Project<br/>rows, ProjectID=raw Linear Project UUID) + :410-414 (per-team synthetic<br/>org_id:linear:team_key row, kept for backward compat) -&gt; team_project_ownership,<br/>source=native -- WIRED to production"] --> TPO

    TPO -->|"match: work_items.project_id (item's OWN project;<br/>every provider today, and Linear items assigned to a<br/>real Linear Project too) -- resolution arm 'project_id'"| WI["work_items<br/>(a team-owned tracker item; a pull / merge request item carries its own repo_id)<br/>Linear only: native_team_key column IS the resolved<br/>team_id, once validated against a CURRENT teams-table catalog<br/>-- self-resolving, tried ONLY when the project_id<br/>arm above does not resolve, no team_project_ownership lookup at all<br/>-- resolution arm 'linear_team_key'"]
    TPO -->|"OR match: a DONOR's own project_id (same arm above),<br/>OR the donor's own native_team_key column directly,<br/>reached by walking work_item_dependencies (§2, tracker-to-tracker,<br/>provider-agnostic) from an item with no ownership of its own<br/>-- gated (see 'Inheritance is gated' below)"| WI

    WI -->|"derive: resolve the team (own or donor, project_id arm tried first,<br/>Linear's native_team_key arm as fallback);<br/>stamp it onto a PULL/MERGE REQUEST item's own repo_id (work_items.type pr|merge_request;<br/>an issue's own repo_id is never read -- issues reach repos via work_graph_issue_pr)<br/>provider column iterated, no provider branches<br/>source=inferred (implemented -- deriveTeamRepoOwnership)<br/>lower specificity than a direct producer row (native or provider_access)<br/>resolution arm recorded in telemetry (dev_health_team_repo_ownership_derivation_resolution_arm_total)"| TRO_derived["team_repo_ownership (source=inferred)"]

    WGIP["work_graph_issue_pr<br/>(cross-provider issue&lt;-&gt;PR link, §2 --<br/>THIS table's own repo_id, not the linked work item's:<br/>a genuine cross-repo link is possible)"] -->|"the linked work_item_id's resolved team<br/>(own or donor project_id, same resolver as above)<br/>stamped on work_graph_issue_pr's OWN repo_id --<br/>PR inheritance, design check (b)"| TRO_derived
    WI -. "work_item_id lookup" .-> WGIP

    ADMIN["Admin override layer: identities.team_ids ∪ teams.manual_members<br/> -- a distinct, later precedence step: layered ON TOP,<br/>never itself a sync-derived ownership source"]
    ADMIN -. overrides .-> TPO
    ADMIN -. overrides .-> TRO_direct
    ADMIN -. overrides .-> TRO_derived
```

**Reading the derivation job's outcome.** The `team_repo_ownership` derivation job records one outcome per run
(`dev_health_team_repo_ownership_derivation_total{outcome=...}` and the `team_repo_ownership_derivation` log line, which also
carries `facts_derived`, `facts_unchanged`, `rows_written`, `rows_retracted`): `rows_written` (at least one fact was new or
changed), `unchanged` (the run derived facts and an open row already carries every one of them, so nothing was written: the
steady state, and the reason `team_repo_ownership.updated_at` stays put while the inputs keep syncing; rows it retracted are
counted in `rows_retracted`), `no_signal` (the run wrote nothing and is not `unchanged`: it derived nothing at all, the
designed-empty case, which is not a failure by itself, or it derived facts it could not write or that were not all already
carried, so read `facts_derived` and `facts_unchanged` to tell them apart), `inputs_not_ready`, `error`. A quiet table with
`unchanged` runs is healthy; a quiet table with `no_signal` runs needs the two counts: `facts_derived=0` is the designed-empty
case, `facts_derived>0` with `facts_unchanged<facts_derived` is a derivation that did not write what it derived.
A full tie (next paragraph) is no unresolved state: the run's `team_repo_ownership_derivation` Info line carries its
count as `owner_ties`, for provenance only; there is no tie outcome and no WARN line.

**Retraction is guarded per provider and per fact kind.** A run retracts an open inferred row it no longer
derives only when it read the input that could derive that row. Each kind of input has its own proof
(`team_repo_ownership_retraction_guard.go`, a `SnapshotProof` of one named term): `project_links:<provider>` holds when the
run has at least one open `team_project_ownership` link of that provider (reason `no_open_project_link_of_the_provider`);
`linear_team_key` holds when a Linear work item's `native_team_key` names a current Linear team (reason
`no_linear_work_item_with_a_known_team_key`). The kinds of an open row are read from its team: `project_links:<P>` for every
provider `P` whose links (open or closed) ever named the team, and `linear_team_key` when the team is a Linear team (a
`linear:` id, or a team the Linear catalog lists). The row is retracted only when the proof of every one of its kinds holds;
otherwise it stays open. So in an org with two providers, provider A with no open link and provider B with one, A's
derived rows stay open, the same as in a single-provider org; a single count over the links of all providers would let B's link retract them, which would turn any wrong upstream close of A's links into a loss of derived repository ownership.
A's rows are retracted again once A has an open link and the run does not derive them. A team that no link ever named and
that is no Linear team has no kind: its row is retracted when the run has an open link of any provider (the older guard, kept for this case only). Every kept row is counted: `rows_retraction_held` on the `team_repo_ownership_derivation`
log line, one WARN `team_repo_ownership_derivation.retraction_held` line per kind (`kind`, `provider`, `reasons`,
`open_rows_kept`), and `team_repo_ownership_retraction_held_total{kind,provider,reason}`. Pinned by
`team_repo_ownership_retraction_guard_test.go` and `team_repo_ownership_retraction_guard_integration_test.go` (real
ClickHouse, every ordered pair of jira, gitlab, github and linear).

**A missing input row holds the close.** The kind guard proves that the run read the inputs of a provider; it cannot
tell a changed row from a missing one, and a missing row (a sync gap, a partial write) derives nothing, as a row that
no longer names the team does. So every run records, for every claim it derives, the keys of the input rows of every
chain that gave the claim a link (`team_repo_ownership_evidence`, `team_repo_ownership_evidence.go`): the work item
(`(repo_id, work_item_id)`), the `work_graph_issue_pr` row (`(repo_id, work_item_id, pr_number)`, no provenance), the
dependency edge (`(source, target, relationship_type)`, the stored target, an `extkey:` text included) and the donor
row of the CHOSEN donor only, and the project link (`(provider, project_id, team_id)`) or the Linear team (`id`) that
names the team. A refused donor (not an issue) is never chosen, so it gives no evidence. An open row the run does not
derive, a role close, and a floor void (open and earlier closed rows of a co-owner below the share floor) go through
only when the kind guard holds AND every recorded key of the claim is in the run, with any value
(`AbsenceByInputEvidence`). A missing key keeps the claim's rows (WARN `team_repo_ownership_derivation.retraction_held`,
`kind` `input_evidence`, reasons `evidence_row_missing_work_item`, `_dependency`, `_issue_pr`, `_project_link`,
`_linear_team`). A changed row is held: a donor whose type became a pull request, a pull request that lost its
project, a closed project link and an inactive Linear team close the claim. A `work_graph_issue_pr` key is also held when
the native-first rule removed it (a native link of its pull request or issue is in the run, or its issue side is a pull
request). A key that the run holds and that no chain of the claim uses any more is retired; a key the run does not hold
stays until the row comes back. Residuals:
- a claim with no recorded key (written before the store) closes on the kind guard alone and is logged with its
  own reason: INFO `team_repo_ownership_derivation.retracted_without_evidence` (`rows`, reason
  `no_recorded_evidence`) and `retracted_without_evidence` in the run's stats. Such a claim that is never derived
  again can still close on a missing input row, as before the store.
- the project link key `(provider, project_id, team_id)` is coarser than the table's sort key (no `source`, no
  `valid_from`): a new generation, a compaction or the Linear stale-row cleanup keeps the key, so it errs toward
  holding the close, never toward a close on a missing row.
- an `extkey:` target that becomes ambiguous (a second item takes the same key) gives no donor, but the recorded
  edge and donor rows are still in the run: the claim closes (not held).
- the team id carry moves a claim's keys to the new id on the worker paths only. The api's ClickHouse login has no
  grant on `team_repo_ownership_evidence` (least privilege), so a claim an admin write carries has no recorded key
  until the next derive records it: until then it closes on the kind guard alone (`no_recorded_evidence`).

**Every owning team of a repo, each with its linked share; one main owner, or every team of a full tie.**
The derivation counts each team's candidates on a repo per link tier. The tier of a `work_graph_issue_pr` candidate is that
row's `provenance`; a pull request's / merge request's own `repo_id` (`work_items.type` `pr` or `merge_request`) and its
`work_item_dependencies` donor edge are provider-recorded facts and count as `native` (the issue<->PR link builder stamps
the same dependency row `native`). **A key parsed from the pull request's text is not (text is a fallback only).** A donor reached only through an `extkey:KEY` target (`external_issue_key` or `relates_to`, from the
pull request body, head branch or a comment) counts as `explicit_text`; a native donor edge of the same pull request is
used first, whatever the order of the targets; and a pull request that has a `native` row in `work_graph_issue_pr`
gets no candidate from its text key at all. The same holds for a `work_graph_issue_pr` row whose work item reaches a
team only through a text key: it counts at `explicit_text` or its own lower tier. The run logs
`team_repo_ownership_derivation.text_key_donors` (`explicit_text_candidates`, `skipped_for_native_link`); tests:
`team_repo_ownership_text_key_tier_test.go` (GitHub pull requests and GitLab merge requests, Jira and Linear keys, an
owner issue of each of jira, linear, github and gitlab). The prod case: deploy pull requests whose text named `WEB-5`
made the Web team a co-owner of the deploy repository at the native tier. An issue's own `repo_id` is never a candidate (entity tree: Repository <> Pull request
<> Issue <> Project): a GitHub or GitLab issue reaches a repo only through its linked pull request rows in
`work_graph_issue_pr`, with that link's tier. A repo whose only evidence is an issue's own `repo_id` gets no inferred
owner. **Every team with a link of any tier owns the repo** (all three tiers are links) and gets its own
`team_repo_ownership` row with its **share** (column `share`, migration 122): the team's links of every tier over all links
of the repo, so the shares of a repo add up to 1; never an equal split. The **main owner** (`is_primary = 1`) is the top
team by the lexicographic rank: the most `native` links first, then the most `explicit_text` links, then the most
`heuristic` links, then links with any other recorded provenance; every other owning team is a **co-owner**
(`is_primary = 2`). The main owner is decided over the whole history of links, and every row
starts at the earliest evidence of its own team's claim. Because one `native` link outranks fifty
`explicit_text` links for the main owner while the share counts every link, the main owner can hold a smaller share than
a co-owner; each row carries both its role and its share. The same rule applies to every provider: the team's provider is
never an input. A **full tie** for the top (equal counts at every tier) makes **every tied team a main owner**
(`is_primary = 1`, each with its share, equal among the tied teams): a tie never means no owner. A team outside the tie is a co-owner. The tie is reported for
provenance only (`stats.Ties`, `owner_ties` above). A team that no longer reaches the repo has its row retracted, as
before; a team whose share changed gets a new version of its row under the same key (same `valid_from`), so each
claim has one open row. A **role change** seen by a later run (the main owner changes from team A to team B) is dated at
that run; only the first rows of a repo are back-dated to the evidence: A's main row and B's co-owner row end at the run
(`valid_to` = run), B's main row starts at the run, and A continues from the run as a co-owner with its share while it
still has links (`team_repo_ownership_derivation.role_changed`, `stats.RoleChanges`). A new main owner of a repo where
another team holds an open main row also starts at the run (an inactive team's open main row too: the new owner
waits until a run closes that row, then the next run moves its start back to its evidence); so does a team that draws level with the main owner (both
are main owners from that run), and a tie that ends closes the main row of every team that is no longer a leader at
that run. So at any instant of its history a repo's main rows are its one leader's, or every tied team's during a full
tie. A role close goes through the retraction guard; a repo whose roles change while the guard holds any close or
retraction of it keeps all its rows that run (no write, retraction or close; `team_repo_ownership_derivation.role_change_held`)
and waits for a run that proves them all, so a held row never leaves a main row that is no longer a leader's, nor a repo without the main row it had. A new main
owner never starts before the end of another active team's main tenure (`after_other_owner`); a main row that was
already open before that end belonged to a main owner beside the other team (a tie) and keeps its start; a co-owner's
start is its own evidence. A claim with no timed evidence keeps the start of its earliest open row. Readers that pick the
owner never take a co-owner row, and **return every main owner**: `teamownership.AuthoritativeOwnersByRepo`
(repo -> owners) and the cognitive-load gate leave out `is_primary = 2` rows and rank `(is_primary = 1) DESC` first; when
the first row is a main owner's, every other main owner at the same specificity is an owner too, in rank order (a repo
whose top row is a `provider_access` grant keeps one owner). The daily families whose table keys a row by team count the
repo whole in each main owner (team cognitive load, team complexity, compounding risk team scope, wellbeing
`team_metrics_daily`, AI impact); a TestOps daily table holds one row per repo, so TestOps takes the first owner by rank.
The cascade's `LoadRepos` carries co-owner rows; a co-owner fact is never the item's primary row, it is a co-owner row of
the item, as every other owner of the repository is (section 0.4d; `RankDerivationCandidates` also ranks
only `is_primary = 1` first). The main
owner keeps outranking a `provider_access` grant by specificity. An ownership fact with `is_primary = 2` carries the
confidence of a fact that is not primary (`medium`). A single `explicit_text` link from a second team does not drop the repo or retract its owner, and the other teams get a row and a stored share. Pinned by
`internal/providersync/team_repo_ownership_ranked_owner_integration_test.go` (real ClickHouse, every provider pair: main
owner, co-owners and shares read back), the `TestRankedOwner*`, `TestOnlyAPullOrMergeRequestsOwnRepoIsACandidate` and
`TestAnIssueReachesARepoOnlyThroughItsLinkedPRTier` tests in `team_repo_ownership_derivation_test.go`,
`team_repo_ownership_shares_test.go` (claim starts; a role change, a tie that
forms and a tie that ends are dated at the run and held
per repo), `TestAWinnerChangeIsDatedAtTheRunWithOneMainOwnerAtEveryInstant` (real ClickHouse, every provider: one main
row at every instant, the one-owner read before and after the change, a rerun writes nothing),
`TestAFullTieThatFormsAndEndsIsDatedAtTheRuns` and `TestRankedOwnerFullTie*` (real ClickHouse, every provider: every tied
team is a main owner, the main rows of every instant are its leaders', reruns write nothing), and the reader rank tests
`TestAuthoritativeOwnersByRepoRanksIsPrimaryThenSpecificityThenUpdatedAt`, `TestACoOwnerFactNeverOutranksTheMainOwner`,
`TestLoadReposCarriesCoOwnerRows`, `TestTheRepoGateNeverTakesACoOwnerAsTheOwner`,
`TestAnInferredOwnerStillOutranksAProviderAccessGrant` (a tie's main owners outrank a grant),
`TestResolveOwnedRepoIDTakesEveryMainOwnerOfATie`, `TestResolveFromOwnershipMapKeepsEveryMainOwner`, and the family
tests `TestARepositoryWithSeveralMainOwnersCountsWholeInEach` (cognitive load, complexity, wellbeing resolver, TestOps
first owner), `TestBuildTeamRowsCountsARepositoryWholeInEachMainOwner`, `TestComputeTeamWellbeingCountsARepositoryWholeInEachMainOwner`
and `TestComputeCountsAPullRequestWholeInEachMainOwner`.

`work_items.repo_id` (and, for the PR-inheritance branch, `work_graph_issue_pr.repo_id`) is the
derivation's output column, not resolved by a join through `repos` — though the WRITE side does
join `repos` once, by `repo_id`, to stamp `repo_full_name`/`provider` onto the row it writes, since
`team_repo_ownership.repo_full_name` is part of that table's `ORDER BY` key
(`team_repo_ownership_derivation_clickhouse.go`). Attribution source 3 (`repo_ownership`,
§0.1/§0.2) reads whichever `team_repo_ownership` row wins the `is_primary`/`specificity` tie-break
for that repo — direct (`native`)/(`provider_access`) or derived (`inferred`) alike.

**Two Linear id spaces, one resolver.** `team_project_ownership`'s Linear rows
and `work_items.project_id` for a Linear item are written by two DIFFERENT normalizers that disagree
on what `project_id` means:
- `team_autoimport_linear.py`'s ownership writer stamps `project_id = "{org_id}:linear:{team_key}"`
  (`_project_id(org_id, "linear", project_key)`, falling back to the team's own key —
  `_team_id(team) = team.provider_team_id` — when the team has no explicit Linear Project
  associations: `team_autoimport_linear.py:454-456,472,487`).
- The Linear work-item normalizer stamps a Linear item's OWN `project_id` with the raw Linear
  Project UUID — the SAME id space `projects.id` carries — which the writer's own docstring calls a
  "SEPARATE id space" from the team-derived rows (`team_autoimport_linear.py:309-314`).

At the time this was diagnosed, these two values never intersected for a Linear-only org: confirmed
locally (org `70d529e0`, real synced data) at 0 of 3168 project-id-bearing Linear work items matching
their org's ownership row, and on prod (org `c6a38355`, 2809 Linear ownership rows) at
`outcome=no_signal`, 0 rows written. The fix (`resolveWorkItemProjectRef` in
`team_repo_ownership_derivation.go`) tries the direct `project_id` match first (unchanged — covers
every other provider today, and a future project-UUID-keyed Linear ownership row following the
dual-arm precedent), and only when that does not resolve, for a Linear item carrying
`work_items.native_team_key` (migration `050`, the raw `issue.team.key`), retries against the
reconstructed team-key-shaped identity `"{org_id}:linear:{native_team_key}"`. Applied identically to
the own-resolution path and the dependency-donor walk (a bare GitHub PR's donor Linear issue resolves
the same way) AND the PR-inheritance branch (`work_graph_issue_pr`-linked items, same resolver, same
priority). Never guesses between the two arms: the moment one resolves, the other is not consulted.
When two teams reach the same repo, the ranked-owner rule above picks the owner, whichever arm
resolved each team. Which arm produced each run's rows is visible in
`dev_health_team_repo_ownership_derivation_resolution_arm_total{arm="project_id"|"linear_team_key"}`.

**The two id spaces co-exist, not just the team-key one.** The
Linear native team-catalog collector (`linear_reference_catalog_route.go`) writes TWO ownership rows
per synced Linear team, not one: a raw-Linear-Project-UUID-keyed row for each of the team's actual
Linear Projects (`:386-390`, `ProjectID: project.ID`) AND the pre-existing synthetic
`"{org_id}:linear:{team_key}"` row for backward compatibility (`:410-414`, unchanged shape/writer
intent). So for any org this route has synced, `team_project_ownership`
holds BOTH shapes simultaneously — the "never intersect" finding above describes an earlier
state, not a permanent invariant. Practical consequence, confirmed live (org

`70d529e0`, 2026-08-29): a Linear work item that IS assigned to a real Linear Project now resolves
via the direct `project_id` arm (first priority, unchanged); the `linear_team_key` arm remains the
correct fallback for a Linear item that was never assigned to any Project (`project_id=""` —
confirmed as the actual live-data shape, not merely an id-space mismatch) and reaches a repo no
`project_id`-arm donor also reaches. On an org where every Linear-donor-reachable repo happens to
ALSO be reachable via a `project_id`-arm donor (true of org `70d529e0` today — every repo the 264
fallback-eligible items' 148 donors can reach is also reached by ≥152 of the 3,733 direct-match
items), `assign()`'s existing `project_id > linear_team_key` priority means the fallback arm is
correctly present and load-bearing for other data, but never the WINNING arm observed on THIS org's
current topology — not a defect, a consequence of the two features interacting as designed.

**The team-key-shaped `projects` row is not written; the matching `team_project_ownership`
row is.** ENG is a Linear TEAM, not a project. `linear_reference_catalog_route.go` writes the
`"{org_id}:linear:{team_key}"` identity to `team_project_ownership` only (this section's `linear_team_key`
fallback arm), never to `projects`. An un-typed, team-shaped catalog row there (`id`/`project_key` = the team's own
key, `name` = the team's display name) would be the ONLY non-empty `project_key` this collector writes for
Linear; because `acr`'s `projectOwnershipJoinSQL` resolves a project's facts only through
`projects.project_key`, every project fact would then resolve to "team ENG" and no real Linear project would be
reachable. So ENG is typed as a team, nowhere in `projects`. The `team_project_ownership` write (the loop right
after the native-projects block) is read by this section's `linear_team_key` arm
(`team_repo_ownership_derivation.go`'s `linearTeamKeyProjectID`), which reads only `team_project_ownership`,
never `projects`. A REAL project's `team_project_ownership` row (the `ProjectID: project.ID`-keyed row from
the paragraph above) never carries the owning team's key as its `project_key` -- that value
would be the TEAM's key, never a genuine per-project key.
Real Linear projects have no genuine per-project key source, so `projects.project_key` and this
ownership row's `project_key` both stay `NULL`/nil for them; making a real project's facts reachable by
key is an acr-side job, not part of this collector.

The collector NEVER writes this identity to `projects`, active or tombstoned: acr's identity resolution does not
filter `projects.is_active` at all, and `is_active=0` already legitimately marks two REAL completed Linear
projects for an unrelated reason, so a tombstone row could never be a reader-recognizable "retired" signal.
Already-synced orgs' stale rows (either shape) are retired
by a separate, one-time operator action -- `dho workers providersync
retire-linear-pseudo-projects` (`internal/providersync/linear_pseudo_project_cleanup.go`), a physical
`ALTER TABLE projects DELETE`, never a per-sync write.

**A sibling one-time verb for the `team_project_ownership`
side (hygiene, not a behavior change).** Older sync cycles also stamped the owning team's key onto a REAL
project's `team_project_ownership.project_key` (not just the `{org_id}:linear:{team_key}` pseudo-identity
row above) -- those stale rows were never reachable by any reader (this section's `project_id`-keyed
`linear_team_key`/`project_id` arms never select `project_key`; the acr project-fact join only ever
matches through `projects.project_key`, which is `NULL` for every real Linear project),
so this is pure hygiene, confirmed empirically on local org `70d529e0` (every stale row's `team_id` agreed
with its NULL-keyed replacement before deletion). `dho workers providersync
retire-stale-linear-project-ownership` (`internal/providersync/linear_stale_project_ownership_cleanup.go`)
deletes them via the same synchronous `ALTER TABLE ... DELETE` pattern, and explicitly excludes any
`project_id` shaped like the `{org_id}:linear:{team_key}` pseudo-identity -- that row is outside this verb's scope.

**The same one-time shape for the Jira key-built `projects` rows.** `dho workers providersync
retire-jira-key-projects` (`internal/providersync/jira_key_project_cleanup.go`) physically deletes the Jira
`projects` rows whose id is `{org_id}:jira:{KEY}` (section 0.4b), for the reason given above for Linear:
a reader of `projects` does not have to filter `is_active`, so the second row of a key must be absent.
A row is deleted only when the same organization has a native-id row with the same `project_key`, so a
project never loses its only row. The verb refuses with `no_native_jira_project_rows` when its scope
holds no native-id Jira row at all: that is the state before the first Jira team-autoimport sync on this
version. It prints counts only. It touches `projects` only; the ownership rows on the key-built id are
closed by the sync itself (the snapshot rule, section 0.4b). Order: deploy, wait for one Jira
team-autoimport sync, run with `--dry-run`, then run.

**The Jira project-as-team rows.** `dho workers providersync retire-jira-project-as-team
--org-stdin [--dry-run]` retires them for one organization now, with the function every Jira team-catalog
run calls (section 0.4c): teams inactive, open ownership, membership and derived repository ownership closed,
nothing deleted. The organization comes from stdin only; the verb prints counts only and no organization
id. It is not required: the next Jira team-catalog run of the organization does the same.

**Bare team ids.** `dho workers providersync carry-team-ids --org-stdin [--dry-run]` moves the
bare team ids of one organization to the provider-prefixed form now, with the function that runs before every
write path of a prefixed team id (section 0.4f, "The carry"). The old team rows go inactive, their open links are
closed, nothing is deleted. The organization comes from stdin only; the verb prints counts only. A second run
reports zero. Computed attribution and metric rows are not rewritten: the full-history recompute
runs after the carry.

**Deployment ordering:** the cleanup verb has no fence against a
still-running writer. The go-workers Helm chart rolls with `start-first`, so an old pod running the
prior (tombstone-writing) collector revision can still be up when the verb runs, and can write a
tombstone row moments after the verb's `DELETE` reports success -- the row would then reappear.
Run the cleanup only once the rollout of the collector fix is 100% complete (no old-revision pods
left), and re-run it if that is in doubt: the verb is idempotent (its `SELECT` and `DELETE` share
the identical predicate), so a clean second pass finds nothing and is a safe way to confirm no
straggler wrote the row back.

**The `linear_team_key` arm does not read `team_project_ownership` at all.**
The team-key-shaped `team_project_ownership` row (the paragraph above) is not read by this arm:
the renamed `resolveWorkItemTeamID`
(`team_repo_ownership_derivation.go`) trusts a Linear work item's own `work_items.native_team_key`
column **as the resolved `team_id` directly, once validated against the org's current team catalog**
(see the validation paragraph below) — no `teamRepoOwnershipProjectRef` construction, no
`team_project_ownership` lookup, for this arm. This is value-preserving: the
ownership writer's team-key-shaped row's `team_id` column was always stamped to the team's own key
(`linear_reference_catalog_route.go`'s "The MATCHING team_project_ownership row below" block,
`teamID := team.ID` where `team.ID` is itself the team key —
`linear_reference_catalog.go`'s `normalizeLinearReferenceTeam`), the exact same string
`work_items.native_team_key` already carries. The `project_id` arm (this section's main narrative,
above) is completely unaffected — still tried first, still the same `team_project_ownership` lookup,
still outranks `linear_team_key` via `teamRepoOwnershipResolutionArmPriority` on a conflict. The mermaid diagram above reflects this: the `linear_team_key` edge does not originate from `TPO`.

No early-return short-circuit assumes that every resolution path requires a `team_project_ownership` row.
`deriveTeamRepoOwnership` does not return early with zero rows when `team_project_ownership`
produced no `project_id`-arm links (`len(projectToTeam) == 0`). One layer up, the
ClickHouse-loading `Derive` has no unconditional early return on `len(projectLinks) == 0` *before
loading `work_items`*, so an org with real, already-synced Linear work items but a
`team_project_ownership` table that has not synced yet does not report `inputsReady=false` and
skip resolution.

`Derive` has a SEPARATE guard — `len(workItems) == 0 && len(dependencyEdges) == 0 && len(issuePRLinks) == 0` —
that protects every provider, not just Linear, from a different failure mode: if none of the linkage
tables have synced yet REGARDLESS of `team_project_ownership`'s state (the opposite ordering — ownership
synced, work-items not yet, a plausible transient partial-sync snapshot), proceeding anyway would read
as a genuine `inputsReady=true`, `derived=[]` evaluation and retract every previously-derived row for
the org. That guard is independent of the `projectLinks` guard described below.

**`native_team_key` is validated against the org's
CURRENT team catalog, never trusted unconditionally.** Trusting
`item.NativeTeamKey` with no check would diverge from the established
"native_team" resolution contract that every OTHER native-team lookup in this codebase follows: this
section's own §0.2 table (rank 0, `native_team`: `WorkItem.native_team_key -> teams`),
`compute_work_items.py`'s `_native_team_candidate`/`build_project_key_resolver`, and this repo's own
Go port for GitHub work items, `github_work_items_derivation_context.go`'s
`nativeTeamCandidate`/`projectKeyTeams` — all validate a native-team-key column against a resolver
built from the org's CURRENT `teams` rows before trusting it, precisely because `work_items` reflects
whatever was true AT SYNC TIME, not necessarily the team catalog's current state (a team can be
renamed or deleted in Linear without every work item that once carried its old key being re-synced).
Without validation, a stale, renamed, or garbage `native_team_key` would mint phantom
`team_repo_ownership` for a team that no longer exists. `deriveTeamRepoOwnership` takes a
`knownTeams []TeamRepoOwnershipKnownTeam` parameter (loaded by
`loadTeamRepoOwnershipKnownTeams`, `GROUP BY provider, id` + `argMax` on `is_active` — `teams`'
`ReplacingMergeTree` `ORDER BY` is `(id)` alone, no `org_id`, so a plain `FINAL` is not itself a safe
per-org collapse; this mirrors `github_work_items_derivation_context.go`'s `loadTeams`, the
established convention for reading this table), and `resolveWorkItemTeamID`'s linear_team_key branch
only trusts `NativeTeamKey` when it is a member of that set. Loading zero known teams is never itself
an unconditional `inputsReady=false` signal on its own (unlike the linkage-empty guard above) — it just
means the arm resolves nothing that cycle, same as an org with no `team_project_ownership` rows leaves
the `project_id` arm resolving nothing. It DOES factor into the combined readiness guard the next
paragraph describes, though — see there for why "zero known teams" alone is not sufficient reasoning.

**The `projectLinks`-empty guard is conditional.**
The `linear_team_key` arm must resolve with zero `team_project_ownership` rows, but dropping the guard
unconditionally would reopen the retraction hazard described above, on the opposite input combination:
`team_project_ownership` transiently empty for a **non-Linear org, or a Linear org with no
`native_team_key` signal at all**. In that case `workItems`/`dependencyEdges`/`issuePRLinks` are
non-empty (the linkage-empty guard does not fire), but with `projectLinks` empty and no Linear-native
signal, NEITHER arm can resolve anything — `derived` comes back empty, and the retraction diff would
wipe every previously-derived row for the org. Fixed with a new pure helper,
`hasResolvableLinearNativeTeamKey(workItems, knownTeams)` (true iff at least one Linear work item
carries a `NativeTeamKey` that is a member of `knownTeams`): `Derive` now skips the `projectLinks`-empty
guard (treats it as ready despite `len(projectLinks) == 0`) ONLY when that helper reports a genuine
Linear-native signal is present — the one case the guard's removal was meant to unblock. This requires
loading `knownTeams` BEFORE this guard runs, not after (its call site moved earlier in `Derive`).

**Linear team ids (section 0.4f):** a Linear team id is `linear:<key>`, so
`resolveWorkItemTeamID` maps `NativeTeamKey` to the known team with that `native_team_key` and returns that
team's id.




**The readiness guard above is also retraction-safe for a MIXED org.** `diffTeamRepoOwnershipRetractions` is a single GLOBAL diff over the whole
org's active rows vs. `derived`, not scoped per resolution arm. The `hasResolvableLinearNativeTeamKey`
guard above correctly lets a cycle proceed (`inputsReady=true`) when `projectLinks` is empty but ONE
Linear item has a validly-known native key — but `derived` can never reproduce a `project_id`-arm pair
in that state (the arm has no `projectToTeam` entries to resolve from at all with `projectLinks` empty).
Diffing anyway would treat "this cycle cannot reconfirm them" as "they're no longer true" and retract
every previously-good `project_id`-arm row for the org, including repos the single Linear item never
touches. The retraction diff is therefore guarded per provider and per fact kind (see "Retraction is guarded per provider and per fact kind"),
not by one org-wide count, while newly-resolvable `linear_team_key` rows are still derived and written.
`TestTeamRepoOwnershipDerivationSkipsRetractionWhenProjectOwnershipIsTransientlyEmptyForAMixedOrg`
pins both halves: the new row is written, and the pre-existing `project_id`-arm row for the other repo
survives untouched.

The team-key-shaped `team_project_ownership` row itself is **still written** today
(`linear_reference_catalog_route.go`) — it is vestigial
from this reader's point of view; no reader depends on it. `linearTeamKeyProjectID` (still present in
`team_repo_ownership_derivation.go`) is kept only so `linear_reference_catalog_test.go`'s
`TestLinearReferenceCatalogTeamKeyOwnershipRowMatchesItsOneReader` can still name that row's shape by
construction — it has no other caller.

**Inheritance is gated**, so it never imports a wrong team. This governs BOTH the work-item-level
`LinkedIssueTeamResolver` (attribution source 5, `linked_issue`) AND item 1b's `team_repo_ownership`
donor walk above — the latter (`internal/providersync/team_repo_ownership_derivation.go`'s
`buildDonorTeamIDResolver`) reuses these
exact rules rather than a looser first-donor walk:
- only **inheritance-safe** relationship types transfer a team
  (`relates_to`, `relates`, `duplicates`, `external_issue_key`); blocking links
  (`blocks` / `blocked_by`) routinely span teams and are ignored;
- a cross-provider `extkey:KEY` that exists in **both** Linear and Jira is
  ambiguous and dropped;
- multiple donors → the lexicographically smallest canonical target wins
  (stable, since ClickHouse rows are unordered);
- per `(source,target)` the **latest** edge by `last_synced` wins, so a flip
  from `relates_to` to `blocked_by` stops inheriting. On an equal `last_synced`
  an inheritance-safe type wins over any other type, then the lower type: a pull
  request with a native `relates_to` to an issue and a text `Blocks` link to it, written by
  one sync, keeps that issue as its donor. The cascade, the donor-change trigger, the
  donor load, the reverse closure and the `team_repo_ownership` donor walk read the same
  rule (`teamattribution.LatestDependencyEdgeWins`). The frozen Python
  kept the lower type alone, so the blocking link won that tie.
- the donor must be an **issue** (`teamattribution.LinkedIssueDonorRefusal`, §0.1): a `pr`,
  `merge_request` or empty-`type` donor, or a target with no `work_items` row, is refused before the
  tie-break, so it never shadows an issue donor.

---

## 2. Cross-provider link capture & inheritance (sequence)

Edges are captured during sync; the resolver is built once per run and applied
to every work-item metric family.

```mermaid
sequenceDiagram
    autonumber
    participant Prov as Provider API (GitHub/GitLab/Jira)
    participant Norm as Normalizer (providers normalize)
    participant Job as job_work_items (sync)
    participant CH as ClickHouse
    participant Build as build_linked_issue_team_resolver
    participant Comp as compute_work_item_metrics_daily

    Prov->>Norm: issues / PRs / MRs
    Norm->>Norm: extract WorkItems + WorkItemDependency edges
    Note over Norm: PR body magic-words + head branch to extkey:KEY;<br/>keyword sets relationship_type (blocking stays non-inheritable)
    Norm-->>Job: work_items, dependencies
    Job->>Job: stamp org_id on items, transitions AND dependencies
    Job->>CH: write_work_items / write_work_item_dependencies
    Job->>CH: load donor items for fresh-edge targets (bounded, FINAL, org-scoped)
    Job->>Build: work_items (synced plus donors), fresh edges
    Build->>Build: resolve_base_team per item to donor_team map + key_index
    Build->>Build: collapse edges by source,target latest; apply relationship allowlist
    Build-->>Job: LinkedIssueTeamResolver
    loop each day in window
        Job->>Comp: work_items, transitions, linked_issue_resolver
        Comp->>CH: write work_item_cycle_times (team_id stamped)
    end
```

`job_daily` (the scheduled recompute) follows the same build → compute path but
**reads** persisted edges instead of extracting them — see §4. `job_daily`'s dispatch is
orchestrated by the Go worker (§0.7); the diagram
above describes the sync-time (`job_work_items`) path, which is unchanged.

### Link capture sources & precedence

A PR/MR only inherits a team if an edge to its issue exists. The link is captured from where it actually lives, in descending order of authority:

| Tier | Source | Trust gate | Edge |
|---|---|---|---|
| Primary | **Linear issue attachment** (the integration's PR/MR link) | integration `sourceType` **AND** allowlisted host (public SaaS + `LINEAR_TRUSTED_SCM_HOSTS`; an entry may be `host/root` for a self-managed instance under a relative URL root, which is stripped before the project path) | `ghpr:…`/`gitlab:… → linear:KEY` (direct id) |
| Secondary | **GitHub PR comment** (the Linear bot's linkback) | exact `linear[bot]` actor (`GITHUB_LINEAR_LINKBACK_BOTS`) + `linear.app` URL | `ghpr:… → extkey:KEY` |
| Tertiary | **PR body / head branch** (the author's own ref) | magic-word / Linear branch convention | `ghpr:… → extkey:KEY` |

The authoritative link runs **Linear → source control** (the issue's attachment
points at the PR/MR), so the edge is emitted with the PR/MR as the *source* and
the team-bearing issue as the *target* — fitting the source-inherits-from-target
resolver unchanged. **Accepted residual:** a trusted org member linking a real
PR to their own issue drives that PR's attribution — the feature working as
intended on collaborative data, not a forgery (same-org analytics, not an authz
boundary).

**This tier table is a per-provider PRIMARY/FALLBACK rule, not a Linear-only rule**: the intended design for *every* PM provider is PRIMARY =
the provider's own attached-PR mapping (Linear's issue-attachment integration, Jira's
dev-status/GitHub-for-Jira panel, GitHub's own linked-PR/closing-reference tracking), preferred at
*resolution* time whenever it is present — FALLBACK = text parsing (magic-word/branch-convention).
This is a design *intent*, not a literal capture-time gate or a tier-ranked resolver: the
Secondary/Tertiary rows above are captured unconditionally alongside Primary (neither is gated on
the other's presence — `providers/github/normalize.py:954,1023` emit `extkey` dependencies
regardless of whether an attachment link already exists for the same PR), and the resolver that
picks a winner among several candidate edges from one PR (`build_linked_issue_team_resolver`,
`metrics/compute_work_items.py:895-952`) does **not** rank by capture tier at all — it collapses to
one edge per `(source, target)` by recency, then tie-breaks multiple *distinct* targets
lexicographically by canonical target id. A conflicting text-parse edge to a different target can
therefore outrank an attachment edge to the intended one. In practice Primary usually wins because
it is the only edge for a well-configured PR, not because the resolver privileges it structurally.

**The table below is about a DIFFERENT, Path-B-specific fallback** — `work_graph/builder.py`'s
`extract_jira_keys`/`extract_github_issue_refs`/`jira_key_lookup`/`gh_issue_lookup` text-parse (used by the investment work-graph consumer
this section covers), not the §2 Secondary/Tertiary mechanism above (which serves Path A, the
cycle-time consumer, and DOES apply to Linear). Today:

| Provider | PRIMARY (provider-attached PR mapping) | Go port (`internal/providersync`) | Path-B fallback (`work_graph/builder.py` text-parse) |
|---|---|---|---|
| Linear | `extract_linear_dependencies` (`providers/linear/normalize.py`) — issue attachments, sourceType + trusted-host gated | `normalizeLinearDependencies`/`linearAttachmentWorkItemID` (`linear_work_items_route.go`) — **ported with equivalent trust-gate semantics (sourceType + host allowlist), no loss.** One minor divergence: Python's PR/MR-number match requires digits (`\d+`, `normalize.py:77`); Go accepts any final path segment (`linear_work_items_route.go:890`) — functionally inert (a non-numeric segment can't match a real `git_pull_requests.number`), not literally byte-for-byte. | Excluded from THIS Path-B fallback by design (`builder.py:1112-1114` — Linear's links arrive as attachments via the dependency pass above, not via text parsing here). §2's Secondary/Tertiary above is Linear's own (Path A) fallback and is very much used. |
| Jira | **Built, Go-only** — `fetchJiraDevStatusPullRequests`/`extractJiraDevStatusDependencies` (`internal/providersync/jira_dev_status.go`) call `GET /rest/dev-status/1.0/issue/detail` once per application type, `GitHub` then `GitLab` (a GitLab merge-request URL becomes a `gitlab:<path>!<n>` source, a GitHub pull URL `ghpr:<owner>/<repo>#<n>`; both share the `dev_status_max_requests` budget; a failing type does not hide the links the other returned; each type's outcome — synced, empty, `dev_status_unavailable`, failed, `cap_skipped` — is logged per issue and counted as `dev_health_jira_dev_status_total{outcome="<type>_<outcome>"}`, so a wrong application-type value reads as a loud zero), gated behind a `fetch_dev_status` claim option (default false — an extra REST call per issue). A 400/404 (no app configured for this issue) is a ruled clean typed no-op (`dev_status_unavailable`, `dev_health_jira_dev_status_total` metric), never an error. An issue whose every application type answered (synced, empty or `dev_status_unavailable`) gets a `work_item_link_reads` row (`link_kind` `jira_dev_status`, `read_at` = the run's `last_synced`); a `cap_skipped` or failed type writes none, so a reader takes an issue with no row as "dev status not read" (unknown), never as "no links". `extract_jira_issue_dependencies` (`providers/jira/normalize.py`) remains issue↔issue `issuelinks` only — no Python dev-status ingestion exists or is planned | **No Python producer** — per the standing sync-ownership rule, this PRIMARY mechanism was implemented directly in Go with no Python side to "port" from. **Fixtures-only proof**: no local org has the GitHub-for-Jira app installed, so this has not been proven against real dev-status data; live proof awaits such an org | A fallback only: the text-parse links a key only when neither the pull request nor the issue has a native link; see the tier rule below the table. Hosts beyond public GitHub/GitLab.com are trusted through `JIRA_TRUSTED_SCM_HOSTS` (`host` or `host/root`; the root is the instance's relative URL root, stripped before the project path, case-sensitive). |
| GitLab | **Built, Go-only** — per issue, `GET /projects/:id/issues/:iid/closed_by` (`collectGitLabClosingMergeRequests`, under the `fetch_links` option) → `normalizeGitLabClosingMergeRequests` (`internal/providersync/gitlab_work_items_rows.go`) emits MR-source / issue-target rows of raw kind `gitlab_closing_reference`; the `issueprlinks` admission for it accepts only a well-formed `gitlab:<path>#<n>` issue target. **State rule (same as GitHub's `closingIssuesReferences`):** every MR `closed_by` returns links, open, merged or closed-unmerged; the MR's state is not a filter. A failing `closed_by` fetch is logged with the issue, counted (`dev_health_gitlab_closing_mr_fetch_total`, `closing_reference_fetch_failed`), listed under `incomplete`; the batch goes on. **Transient** failures (5xx, timeout, 429, network) hold the watermark so the next run asks again; **terminal** ones, which repeat on every run for the same issue, advance it: 404/403 (`terminal_unavailable`), page cap exceeded (`terminal_page_cap`), answer does not decode (`terminal_undecodable`). A cancelled run stops (no test yet) | **No Python producer.** Fixtures-only proof: no live GitLab org read yet | The text-parse fallback stays, gated by the tier rule below the table; an `extkey:` prefix is never a donor row |
| GitHub Issues | **Built, Go-only** — `extractGitHubClosingIssueReferences` (`internal/providersync/github_work_items_rows.go`) parses `closingIssuesReferences` off the existing per-PR GraphQL social fetch (`gitHubWorkItemPRSocialFetcher`, `github_work_items_social_fetch.go`), requested unconditionally on the top-level (non-continuation) page and tolerated as absent rather than erroring — a deliberate leniency for a best-effort supplementary field, unlike the strict Comments/TimelineItems connections | **No Python producer** — per the standing sync-ownership rule (no Python sync changes for anything Go workers run), this PRIMARY mechanism was implemented directly in Go with no Python side to "port" from | A fallback only: the text-parse links an issue only when neither the pull request nor the issue has a native link; see the tier rule below the table. The GitHub `work-items` native route's planner-level veto was lifted, but this org had **zero** `work_items` rows for `provider = 'github'` as of 2026-09-01 — an operator/sync-config fact for THIS org, not a code-level gate; a different org with that dataset enabled would have rows to look up against. |

**Tier rule: text and heuristic links are a fallback only:** *"Text inferred when
there's a PR link should have never happened, that's a been a hardfast rule since the start. Inferred is 100% a
fallback only."* In `work_graph_issue_pr` a pull request (`repo_id`, `pr_number`) that has a `native` link gets no
`explicit_text` or `heuristic` link to any issue, and an issue (`work_item_id`) that has a `native` link gets no
lower-tier link to any pull request. The rule is provider-agnostic: it reads the pull request and the issue by id,
whatever tracker or code host minted them (tests: `TestTextParseGivesNoLinkToAPullRequestWithANativeLink`,
`TestTextParseGivesNoLinkToAnIssueWithANativeLink`, `TestHeuristicGivesNoLinkToAPullRequestWithANativeLink`, each
over Jira, Linear, GitHub and GitLab). Where it is held:

- **Writers.** `issuepredges.DeriveTextParseEdges` and `issuepredges.DeriveHeuristicEdges` read the native links
  org-wide (`Loader.LoadNativeLinks`) and skip a reference whose pull request or issue has one; the text-parse step
  logs the count as `outranked_by_native`.
- **Stored rows.** The work-graph build pre-step `issue_pr_fallback_retraction` (registered right after
  `issue_pr_links`, before every step that reads `work_graph_issue_pr`) removes the lower-tier rows a native link
  outranks from `work_graph_issue_pr` (one `ALTER TABLE ... DELETE` naming exactly those rows; the table has no
  tombstone column) and tombstones their `work_graph_edges` rows. It runs for the whole organization on every build,
  so a row written before the rule, or before its native link arrived, is gone after the next build. The one edge it
  keeps is an `implements` edge between a natively linked pair, which the fast-path step rewrites as native. To clean
  an organization without waiting for its next sync, enqueue one build: `dho workers workgraph trigger --org <org id>
  --review-evidence "<why>"` (no window is needed; the retraction is org-wide). The step's ledger evidence and its log
  line `issue-pr fallback retraction done` report `links_retracted` and `edges_retired`. Ownership rows that a
  retracted link supported are re-derived by the next `sync.team_repo_ownership_derivation` run (§0.4d).
- **A pull request is never the issue side.** A pull or merge request work item (`ghpr:<owner>/<repo>#<n>`,
  `gitlab:<path>!<n>`, `issueprlinks.IsPullRequestWorkItem`) is no issue: the text matcher's issue lookup and the
  heuristic's work items skip it, and `issue_pr_fallback_retraction` retracts a stored lower-tier row and edge whose
  issue side is one (prod had `ghpr:...#120 -> 121` text rows and heuristic self-links). Tests:
  `pr_never_issue_side_test.go`.
- **Invariant check.** The pre-step `issue_pr_fallback_invariant` runs after
  `issue_pr_edges_heuristic`, the last step that writes `work_graph_issue_pr`. It counts the lower-tier rows that
  still break the rule: beside a native link (by pull request side, by issue side) or with a pull request work item as the
  issue side, and the total (each row once; the same rows `issue_pr_fallback_retraction` removes). The count must be 0. The step repairs
  nothing. It adds the rows it finds to the unlabeled counter `workgraph_issue_pr_fallback_beside_native_rows_total` on every build (0
  included), and to one counter per side (`workgraph_issue_pr_fallback_beside_native_pull_request_rows_total`,
  `..._beside_native_issue_rows_total`, `..._pull_request_issue_side_rows_total`; a row can be on several sides, so they do not add up to the total), plus `workgraph_issue_pr_fallback_invariant_checks_total` (one per check that ran). The counters are exported; no alert rule reads them yet. The WARN line names the organization. On a nonzero count it logs a WARN `issue-pr fallback invariant breached` with the organization and the
  counts (never row contents) and reports FAILED: it returns a `workgraph.StepFailure`, so its evidence fragment
  carries `status: failed` with `organization_id` and the counts, the build evidence names it under `failed_steps`, the build logs an ERROR
  naming it, and the later steps still run. The request still completes (`succeeded`): the request ledger has no
  partial state, and a `failed` build would hold the post-sync request that waits on its completion key. A nonzero
  value is a writer regression. Tests: `fallback_invariant_test.go`,
  `invariant_test.go`, `fallback_invariant_integration_test.go`.
- **Readers.** Every reader of the link table, `team_repo_ownership` derivation (§0.4d) included, sees only links the
  rule allows once the build has run; no reader re-applies it.

The prod case that showed the defect: acr pull requests whose bodies quoted test keys (`API-1->BILL-1`) had a native
Linear link, and the text matcher still linked the real Jira issues `API-1`, `BILL-1` and `FC-1`, which made three
Jira teams co-owners of the repository.

A PR whose PM-provider integration was never configured for that issue (if it is not
set up to attach GitHub to project management, that is a configuration matter for the user) legitimately falls
through to fallback or stays unlinked — that is not a defect. A PR whose provider mapping DOES
exist but never reaches evidence IS a defect; see the investment-materializer path below, which is
exactly this failure mode.

### Investment work-graph consumption (structural evidence bridge)

§2 above documents one consumer of `work_item_dependencies`: `job_work_items` →
`build_linked_issue_team_resolver` → `work_item_cycle_times` (rank-5 `linked_issue`, per-metric
attribution). A **second, independent consumer** reads the same captured edges into the
*investment* work-graph — the path that feeds `work_unit_investments.structural_evidence_json`
and, through it, a per-unit team vote across its evidence items' PRIMARY attributions via
`build_unit_team_subquery` (often resolving to `native_team`, rank 0, for a Linear-primary org like
the example here — but not the only reachable outcome; see the diagram). The two paths share only
`work_item_dependencies`; everything downstream of it is separate code, separate tables, and a separate defect the §2 diagram does not cover:

```mermaid
flowchart TD
    WID[("work_item_dependencies<br/>(Go providersync writes; Python producer is the reference impl)")]

    subgraph PathA["Path A — §2 above (cycle-time attribution)"]
        direction TB
        BuildResolver["build_linked_issue_team_resolver<br/>Python · job_work_items"]
        CycleTimes[("work_item_cycle_times<br/>team_id via linked_issue, rank 5")]
        BuildResolver --> CycleTimes
    end

    subgraph PathB["Path B — investment work-unit evidence (this section)"]
        direction TB
        Derive["issue-PR link derivation<br/>Go · internal/jobs/workgraph/issueprlinks<br/>(issueprlinks is the sole producer, wired as a pre-step)"]
        WGIP[("work_graph_issue_pr<br/>(internal staging table)")]
        FastPath["_build_issue_pr_edges_from_fast_path<br/>Python · work_graph/builder.py"]
        WGE[("work_graph_edges<br/>(generic graph, what the materializer reads)")]
        Materialize["investment materializer<br/>Python · work_graph/investment/materialize.py<br/>⚠️ Known limitation — a PR-only work unit's<br/>structural_evidence_json can lose its issue link when<br/>the oversized-component split's hub removal<br/>orphans the PR from its component"]
        SEJ[("work_unit_investments<br/>.structural_evidence_json.issues")]
        UnitTeam["build_unit_team_subquery<br/>Python · api/queries/investment.py<br/>Go · internal/queryapi/analytics/investment.go"]
        Resolved(["team with the most votes across the unit's evidence<br/>items' PRIMARY attributions (work_item_team_attributions,<br/>is_primary = 1), tie-broken by team_id — NOT simply the<br/>single highest-ranked source. native_team (rank 0) is this<br/>section's worked example outcome, not the only reachable one"])
        Derive --> WGIP --> FastPath --> WGE --> Materialize --> SEJ --> UnitTeam --> Resolved
    end

    WID --> BuildResolver
    WID --> Derive
```

**Ownership:** the issue-PR link derivation node (`Derive` above, `work_graph_issue_pr`) is Go-native
(`internal/jobs/workgraph/issueprlinks`) — Python's own producer was deleted, not merely
superseded. Every node from `_build_issue_pr_edges_from_fast_path` through `structural_evidence_json`
remains Python-only — no Go port exists for them. `build_unit_team_subquery`,
the READ side that turns that evidence into a team vote, IS ported to Go
(`internal/queryapi/analytics/investment.go`, serving the GraphQL `analytics` root) — only the
WRITE side (the materializer that produces `structural_evidence_json` in the first place) has no
Go-native COMPUTE — Go does own the execution orchestration (River job registration and the
HTTP compatibility bridge to Python, `internal/workerservice/workgraph.go:23-53`) and the
`work_item_dependencies` write (verified correct for Linear, see the table above); it just doesn't
run the graph/materialization logic itself. The materializer node is marked as a known limitation: Linear `relates`/`blocks` edges captured at confidence 1.0 (`work_graph/builder.py:905`)
fuse issues into an oversized connected component; the size-cap split cannot drop edges to
stay under the cap, so its hub-removal step deletes issue nodes to shrink the component — orphaning
the PRs that reached their issue only through a removed hub. The fix is in progress as a **native-Go job**
(`internal/jobs/workgraph`, a new `Kind`, no LLM required) rather than a Python patch.
The Go unit build reads issue -> issue links (`relates`,
`blocks`, `duplicates`, `parent_of`/`child_of`) as references, not unit membership: they no longer
fuse issues into one component, an issue whose only links are issue links is a one-node unit, and the
links stay in `work_graph_edges` for the graph and blocker readers.

---

## 3. Data flow & relationships (ER)

> **Provider-agnostic:** *"It's not
> just linear to be clear, the graph associated VIA ANY TOOL THAT CAN MAP to github/gitlab objects.
> The SOURCE github/gitlab/bitbucket ARE irrelevant."* Every edge below that crosses from a tracker
> (Linear/Jira/GitLab issues/…) to an SCM object (GitHub/GitLab/Bitbucket repo or PR) is drawn
> generically — no provider-named node or edge — even where today's only *implemented* producer
> happens to be Linear→GitHub. Do not read a generic label as a claim that every provider pair is
> wired; §0.4/§0.4a track what is actually implemented per provider.

```mermaid
erDiagram
    work_items ||--o{ work_item_dependencies : "source of edges"
    work_item_dependencies }o--|| work_items : "target or extkey to donor issue (cross-provider link, §2)"
    work_items ||--o{ work_item_cycle_times : "completed to cycle row"
    work_items ||--o{ work_item_team_attributions : "primary attribution candidates"
    teams ||--o{ work_item_team_attributions : "team_id"
    work_item_team_attributions ||--o{ investment_coverage : "team/repo coverage %"
    work_item_team_attributions ||--o{ team_exchange_chord : "team identity"
    work_item_cycle_times ||--o{ team_exchange_chord : "activity/day/scope bridge"

    teams ||--o{ team_project_ownership : "team_id (attribution source 2: project_ownership)"
    team_project_ownership }o..o{ work_items : "project_id OR project_key, direct value match -- attribution never joins through projects (metrics/compute_work_items.py:559-577)"
    teams ||--o{ work_items : "teams.project_keys array vs work_scope_id/project_key, direct resolver match (attribution source 1: issue_project) -- also never via projects"
    work_items }o..o{ projects : "Ask Dev investigation subsystem only (_project_identity.py), NOT the attribution resolver -- provider-specific: Linear and Jira by id (an older Jira catalog row had a key-built id and met its work items by project_key only); GitLab by project_key (its catalog id is a separate opaque numeric space, incompatible with work_items.project_id)"

    teams ||--o{ team_repo_ownership : "team_id (attribution source 3: repo_ownership)"
    team_repo_ownership }o..o{ repos : "repo_id is Nullable and often NULL (e.g. every GitHub provider_access row, team_autoimport_github.py:308-338); resolved at READ time by a case-insensitive (org_id, provider, repo_full_name) name join, unmatched rows dropped -- providers/teams.py:380-392"
    repos ||--o{ work_items : "repo_id"
    team_project_ownership }o..o{ team_repo_ownership : "sync-derived, provider-agnostic (implemented --  internal/providersync/team_repo_ownership_derivation.go deriveTeamRepoOwnership, internal/providersync/team_repo_ownership_derivation_clickhouse.go TeamRepoOwnershipDerivationService.Derive): work_items' own OR (via work_item_dependencies, §2, gated to inheritance-safe relationship types) a donor's project_id resolves a team; stamps a pull request's / merge request's own repo_id (an issue's own repo_id is never read) -- source=inferred, an already-declared value gaining its first writer. Also reachable via work_graph_issue_pr (design check b): a PR inherits its linked work item's resolved team, stamped on the LINK TABLE's own repo_id (not the work item's), since that link can be genuinely cross-repo."

    repos ||--o{ git_pull_requests : "repo_id (raw git-log-sourced PR facts; tenant-scoped by org_id since migration 027, but NO work_item_id: NOT an attribution input)"
    work_items ||--o{ work_graph_issue_pr : "work_item_id (tracker-issue side of the work-graph's own cross-provider link)"
    git_pull_requests ||--o{ work_graph_issue_pr : "(repo_id, number = pr_number) (SCM-PR side of that same link)"

    teams }o--o{ identities : "team_ids (ADMIN override membership set -- override layer, NOT an attribution source itself)"
    teams ||--o{ team_memberships : "team_id (PROVIDER fallback membership layer -- NOT an attribution source itself; consulted only inside attribution sources 4/6)"

    work_items {
        string work_item_id PK
        string provider
        string project_key
        string project_id
        uuid   repo_id
        string org_id
    }
    work_item_dependencies {
        string source_work_item_id
        string target_work_item_id "id or extkey:KEY"
        string relationship_type
        datetime last_synced
        string org_id
    }
    work_item_cycle_times {
        string work_item_id
        string work_scope_id
        date   day
        string org_id
    }
    work_item_team_attributions {
        string work_item_id
        string team_id "latest primary owner"
        string source
        uint8  is_primary
        datetime computed_at
        string org_id
    }
    teams {
        string id PK
        string org_id
        string project_keys
    }
    projects {
        string id PK
        string org_id
        string provider
        string project_key
        string name
        uint8  is_active
    }
    team_project_ownership {
        string   org_id
        string   provider
        string   team_id
        string   project_id
        string   project_key
        string   source "native|jira_legacy|provider_access|manual|inferred"
        uint8    is_primary
        uint16   specificity
        datetime valid_from
        datetime valid_to
    }
    team_repo_ownership {
        string   org_id
        string   provider
        string   team_id
        uuid     repo_id "Nullable -- often NULL, resolved by name at read time"
        string   repo_full_name
        string   match_type
        string   source "native|jira_legacy|provider_access|manual|inferred (inferred's first writer is implemented -- §0.2)"
        uint8    is_primary
        uint16   specificity
        datetime valid_from
        datetime valid_to
    }
    repos {
        uuid     id PK
        string   repo
        string   provider
        string   org_id
        datetime last_synced
    }
    git_pull_requests {
        uuid     repo_id
        uint32   number
        string   org_id
        string   state
        string   author_email
        datetime created_at
        datetime merged_at
    }
    work_graph_issue_pr {
        uuid     repo_id
        string   work_item_id
        uint32   pr_number
        float    confidence
        string   provenance
        datetime last_synced
        string   org_id
    }
    team_memberships {
        string   org_id
        string   provider
        string   team_id
        string   member_id
        string   source
        uint8    is_primary
        uint16   specificity
        datetime valid_from
        datetime valid_to
        array    identity_facets
    }
    identities {
        string org_id
        string canonical_id PK
        uuid   identity_uuid
        string display_name
        string email
        array  team_ids
        uint8  is_active
    }
```

Coverage and team-identity hydration read latest primary rows from
`work_item_team_attributions`. Cycle-time rows can still provide activity dates,
durations, and co-occurrence bridges, but they are not the owning team source.

**Reading the new edges:**

- **Ownership dimensions are themselves derived, not hand-authored.** `team_project_ownership` /
  `team_repo_ownership` are written by the sync (§0.4a), not by an admin — `teams` ⇄ `identities` /
  `team_memberships` is the separate override/fallback membership layer (below), never an ownership
  source.
- **The attribution resolver never joins `work_items` to `projects` — two of its ranks match
  directly instead.** Rank 1 `issue_project` resolves via `ProjectKeyTeamResolver` against
  `teams.project_keys` (`work_scope_id`/`project_key`, no `projects` row involved at all). Rank 2
  `project_ownership` matches `team_project_ownership.project_id`/`.project_key` directly against
  `work_items`' own columns (`attribution_context.project_by_id`/`project_by_key`,
  `metrics/compute_work_items.py:559-577`) — again never through `projects`. The `projects` table
  is real and sync-written (§0.4a), but its only consumer that actually JOINS `work_items` to it is
  a **different** subsystem: Ask Dev's investigation/evidence queries
  (`api/dev/_project_identity.py`), and even there the join is provider-specific, not a uniform
  `project_id = id` — Linear and Jira match by raw id (section 0.4b; an older Jira catalog row had a key-built id and met its work items by `project_key` only), and GitLab by `project_key`
  only (GitLab's catalog id is a separate, opaque, prefixed numeric space that never equals
  `work_items.project_id`).
- **Two different "cross-provider link" tables exist for two different consumers — do not conflate
  them.** (1) `work_item_dependencies` (already in this diagram) is what the **attribution ladder's**
  `linked_issue` source (rank 5, §0.1/§0.2) reads — a GitHub/GitLab PR is itself normalized as a
  `work_items` row (`provider='github'`, id `ghpr:{owner}/{repo}#{n}`), so that "link" is a
  `work_items`⇄`work_items` self-edge, captured per §2. (2) `work_graph_issue_pr` is a **separate**
  real table the work-graph build writes (`work_graph_edges`' fast-path sibling, migration
  `014_work_graph.sql`) feeding `work_unit_investments.structural_evidence_json`'s `prs` array
  (§0.4); the team-attribution resolver reads it for an issue's `repo_ownership` (§0.1, the issue's best
  tier only), and the ownership derivation reads it (§1.1). Both answer
  "which table carries the cross-provider link," for different readers.
  For the entity tree, `work_graph_issue_pr` is the issue <> pull request link of record; its
  `provenance` tier ranks native > explicit_text > heuristic, and a consumer names the tier. The two
  lower tiers are a fallback only: a pull request or an issue with a native link has no lower-tier
  link (§2, "Tier rule").
- **`git_pull_requests` is not a work item and carries no `work_item_id`.** It is the raw
  git-log-sourced PR fact table (`000_raw_tables.sql`, tenant-scoped by `org_id` since migration
  `027`) used for git-side PR metrics (review load, cycle time from the git side) — with no
  `work_item_id` column it cannot itself be an attribution input; `work_graph_issue_pr.pr_number`
  is the only column that ties a `git_pull_requests` row back to a tracker work item.
- **The `inferred` `team_repo_ownership.source` derivation is NOT a new
  attribution-ladder rank, and NOT a schema change.** `inferred` is already one of the five values
  ClickHouse accepts for this column (migration `051`) — this producer is its first writer, so a
  repo can get a team from ANY tracker's project ownership, reached by walking a work item's own or
  a donor's `project_id` (provider-agnostic, as quoted above), when no
  direct producer row (`native` for Jira/Linear, `provider_access` for GitHub/GitLab team
  auto-import — §0.4a) exists for that repo. The attribution resolver's rank-3 `repo_ownership`
  source (§0.1) reads `team_repo_ownership` uniformly regardless of which sub-source populated the
  winning row. This producer writes the main owner `is_primary = 1` and every
  co-owner `is_primary = 2`, each with its `share` (§1.1, "Every owning team of a repo"); readers
  rank `(is_primary = 1) DESC` first, then `specificity`, so the main inferred owner (specificity
  150) outranks a GitHub `provider_access` grant (`is_primary = 0`, specificity 100), as the
  specificity values already made it do before, and a co-owner ranks with the rows that are not
  primary. **Status: implemented** —
  `internal/providersync/team_repo_ownership_derivation.go`'s `deriveTeamRepoOwnership` (pure
  resolution) and `team_repo_ownership_derivation_clickhouse.go`'s
  `TeamRepoOwnershipDerivationService.Derive` (ClickHouse read/write glue); see the
  ownership-derivation diagram in §1.1.
- **Admin override vs. provider fallback are two different roster layers, neither is an
  `work_item_team_attributions.source` value.** `identities.team_ids` ∪ `teams.manual_members` is the admin (override) layer; `team_memberships` is the provider (fallback)
  layer. Both are consulted only *inside* the `assignee_membership` (rank 4) / `author_membership`
  (rank 6) resolution step (§0 "Why this exists") — they never appear as their own row in
  `work_item_team_attributions.source`.

---

## 4. Component & job map (who reads/writes what)

Two jobs build the resolver. Both are **tenant-scoped** (org-wide reads only
under an explicit `org_id`) and **bounded** (never a full-history scan).

```mermaid
flowchart LR
    subgraph providers ["Providers"]
        GH["github/normalize"]
        GL["gitlab/normalize"]
        JI["jira normalize"]
    end

    subgraph sync ["job_work_items — sync"]
        S1["extract items + extkey edges"]
        S2["stamp org_id + write"]
        S3["load bounded donors<br/>(fresh edges authoritative)"]
        S4["build resolver"]
        S5["compute cycle_times + state_durations<br/>+ issue-type/investment via _get_team"]
    end

    subgraph daily ["job_daily — scheduled recompute"]
        D1["load run-window work items"]
        D2["load_work_item_dependencies(source_ids)<br/>bounded + FINAL"]
        D3["load_work_item_dependencies_donors<br/>by referenced id/key"]
        D4["build resolver"]
        D5["compute cycle_times + state_durations"]
    end

    GH --> S1
    GL --> S1
    JI --> S1
    S1 --> S2 --> S3 --> S4 --> S5

    D1 --> D2 --> D3 --> D4 --> D5

    CH[("ClickHouse:<br/>work_items, work_item_dependencies,<br/>work_item_cycle_times,<br/>teams, identities")]

    S2 -->|write| CH
    S3 -->|read| CH
    S5 -->|write| CH
    D1 -->|read| CH
    D2 -->|read| CH
    D3 -->|read| CH
    D5 -->|write| CH
    CH -. team resolvers .-> S4
    CH -. team resolvers .-> D4
```

> **No Postgres in the team/identity path.** The team resolvers read ClickHouse
> `teams` / `identities` (and the ownership dimensions). The Postgres `team_mappings` /
> `identity_mappings` tables and their models/services were dropped in CS6; the
> Postgres→ClickHouse bridge (`team_bridge.py`), `team_reconcile.py`, the `sync-team-drift` /
> `reconcile-team-members` tasks are all deleted; the four admin drift-review endpoints remain as HTTP
> 501 stubs until CS7. Admin
> team/identity CRUD writes ClickHouse via `ClickHouseTeamAdminService` / `ClickHouseIdentityStore`;
> identity membership is edited surgically (add/remove-by-facet) so Auto Import members are preserved.

**Key boundary differences**

### Manual QA: auto-imported ownership coverage

Use this check when validating auto-imported ownership against a real tenant. It proves
the sync surface fills the ClickHouse ownership dimensions that the attribution
resolver reads, then verifies the user-visible Investment → Allocation coverage
does not collapse to `unassigned`.

1. In Admin → Sync, create or edit a real Linear work-items sync and enable
   **Import teams**, **Import projects**, and **Import members** (`sync_options`
   keys `auto_import_teams`/`auto_import_projects`/`auto_import_members`, each
   independently selectable and off by default; there is no single "Auto-import teams, projects & members" checkbox).
2. Trigger the sync through the sync-config UI or worker-backed trigger endpoint
   so the configured worker credentials are used.
3. After the sync succeeds, dispatch daily metrics for that day (the worker
   computes them into the same analytics database):

   ```bash
   dho workers metrics daily-start --org <org-id> --day <YYYY-MM-DD> --reason <code> --correlation-id <id>
   ```

4. Open `dev-health-web` in a real browser (Playwright is preferred for evidence)
   and navigate to **Investment → Allocation**.
5. Verify team coverage is greater than 0% and the allocation view includes named
   teams from the Linear import, not only `unassigned`.
6. Optional SQL spot-checks against ClickHouse before opening the browser
   (replace `<org_id>` with the tenant being verified):

   ```sql
   SELECT count() FROM projects WHERE org_id = '<org_id>' AND provider = 'linear';
   SELECT count() FROM members WHERE org_id = '<org_id>';
   SELECT count() FROM team_memberships WHERE org_id = '<org_id>' AND provider = 'linear';
   SELECT count() FROM team_project_ownership WHERE org_id = '<org_id>' AND provider = 'linear';
   SELECT team_id, count() FROM work_item_team_attributions FINAL
   WHERE org_id = '<org_id>'
     AND is_primary = 1
     AND (work_item_id, computed_at) IN (
       SELECT work_item_id, max(computed_at)
       FROM work_item_team_attributions
       WHERE org_id = '<org_id>'
       GROUP BY work_item_id
     )
   GROUP BY team_id;
   ```

| Aspect | `job_work_items` (sync) | `job_daily` (recompute) |
|---|---|---|
| Edge source | freshly extracted (authoritative) | persisted, `FINAL`, bounded by run-window source ids |
| Removed link | absent on re-extract → stops inheriting | persists until next sync re-stamps (see limitation) |
| Donor items | bounded to fresh-edge targets | bounded to referenced targets |
| Tenant scope | reads only when `org_id` set | reads only when `org_id` set |

> **Known limitation.** `work_item_dependencies` is an append-only
> `ReplacingMergeTree` with no tombstone, so a *removed* link is not deleted. A
> standalone `job_daily` recompute between syncs can keep honoring it until the
> next sync re-extracts the source. A link-lifecycle/tombstone (which also
> affects the work-graph) is a tracked follow-up.

### CS6 status

- **Drift-review implementation is removed; endpoints kept as 501 stubs.** The Postgres-backed drift
  engine (`TeamDriftSyncService` + the `TeamMapping` flagged-changes substrate) is **deleted** in CS6.
  The four admin drift-review endpoints (`GET /teams/pending-changes`,
  `POST /teams/{id}/approve-changes`, `/dismiss-changes`, `POST /teams/trigger-drift-sync`) **remain as
  HTTP 501 compatibility stubs** so the web admin keeps getting a clean 501; they are removed together
  with the web caller (`PendingChangesPanel`) in CS7. A ClickHouse-backed drift-review rebuild does not exist yet.
- **Postgres mapping deletion is done.** The `TeamMappingService` / `IdentityMappingService` /
  `TeamDriftSyncService` classes, the dead `JiraActivityInferenceService.match_and_confirm` /
  `TeamMembershipService.confirm_links` paths, the `sync-team-drift` / `reconcile-team-members` tasks,
  and the Postgres `TeamMapping` / `IdentityMapping` models + tables are all **deleted in CS6** (Alembic
  `0020` drops the tables).
- **Known limitations.** (1) `ClickHouseTeamAdminService.add_members` has a read-modify-write
  lost-update window under concurrent admin edits (deferred — admin surface is low-concurrency).
  (2) The surgical facet remove can rarely over-remove a **shared facet** when two distinct
  identities share a facet value and one is updated — for a shared **`email`** (the common case,
  e.g. two records carrying the same address) or, for email-less identities, a shared
  **`display_name`**; provider-ids (which are unique per identity, enforced by the confirm-path
  409 check) are unaffected. Deferred — same low-concurrency bucket as the lost-update.
  (3) Confirm-path membership writes are **non-transactional across teams**: ClickHouse has no
  multi-statement transactions, so the two-pass design makes only the **validation** all-or-nothing
  (a 409/404 leaves zero mutations). A ClickHouse error *mid-apply* (PASS 2) returns 500 with a
  possible partial `team.members` / identity-record update; re-running the confirm is idempotent.

---

## 5. Recovery / backfill runbook

After deploying the inheritance + capture changes, existing orgs need a
**recompute** to populate `team_id` on historical rows — there is **no schema
migration**, only a data replay.

### Why a plain backfill is not enough

The investment **allocation** views derive team at *query time*: the coverage %,
team-exchange chord, team Cycle Time × Throughput quadrant, and work-unit
investment evidence read `work_unit_investments` / cycle-time activity and join
latest primary `work_item_team_attributions` rows for team identity. So three
things must be true, and the backfill **runner (`run_backfill_via_planner`, the native provider-sync dispatch path) only dispatches
a provider work-items backfill — it does NOT fan out** to the work-graph or
investment jobs (only the live sync path chains those). They must be
triggered explicitly.

> **Reader contract:** confirmed, with named citation and documented
> exceptions. The reader contract has a name: `PRIMARY_WORK_ITEM_TEAM_ATTRIBUTION_SOURCE`, defined
> once at `api/queries/investment.py:271-285` and `LEFT JOIN`ed at query time by 19 of 24 identified
> read sites (six of them in `api/queries/investment.py` alone, lines 494/560/628/696/768/912; more
> in `api/graphql/sql/compiler.py` and `api/graphql/sql/templates.py`) — team identity is not
> denormalized onto `work_unit_investments` for these paths. It carries `FINAL` **plus** an
> `(work_item_id, computed_at) IN (SELECT ... max(computed_at) ...)` fence, `is_primary = 1`, and
> `org_id` filtered at both the inner and outer level. The fence is load-bearing, not defensive
> boilerplate: §0's `ORDER BY (org_id, repo_id, work_item_id, ifNull(team_id, ''), source)` puts
> `team_id` and `source` **inside** the ReplacingMergeTree key, so a re-attribution event (a scope
> reassigned to a different team) inserts a *new* candidate row rather than replacing the old one —
> `FINAL` alone cannot retire a superseded candidate because its key differs. This is asserted in
> `tests/test_team_attribution_provenance_live.py` (removed with the Python api) and explained in a comment at
> `api/graphql/resolvers/team_attribution.py:99-107`. Any new caller that reads
> `work_item_team_attributions` without both `FINAL` and the fence will silently see stale
> candidates. A code comment at `investment_flow.py:259-267` documents this pattern as the single
> source every Investment Sankey/coverage team join must read from.
>
> **Three documented exceptions where team identity does *not* come from a query-time join to
> `work_item_team_attributions`** — §5's
> claim holds for the read paths above but not universally:
>
> | Path | What it does instead | Where |
> |---|---|---|
> | Cycle Time × Throughput quadrant, non-team-scoped metrics | Only `throughput` and `cycle_time` (2 of 6 `team`-group metrics) route through attribution at all, via `spec.use_primary_team_attribution`; the other four never join it | `api/services/quadrant.py:546-551` (routing check), `:92,104` (the two metrics with the flag set) |
> | Non-investment SQL-compiled queries (`use_investment=False`) | TEAM dimension maps straight to a stored `team_id` column on the source metrics table — no attribution join is added at all | `api/graphql/sql/compiler.py:243-256` (empty `extra_clauses` when `use_investment` is false), `api/graphql/sql/validate.py:61-68` (`TEAM: "team_id"` mapping in the non-investment branch) |
> | REPO×WORK_TYPE flow-matrix CTE specifically (the general REPO flow matrix is not an exception — it still joins) | Selects `wct.team_id` directly off `work_item_cycle_times` (the denormalized cycle-time stamp) with no join to `work_item_team_attributions` and no `FINAL` | `api/graphql/sql/templates.py:296` (`_FLOW_MATRIX_WORK_TYPE_ENRICHED_CTE`); contrast with `_FLOW_MATRIX_REPO_ENRICHED_CTE` at `:276`, which does `INNER JOIN {PRIMARY_WORK_ITEM_TEAM_ATTRIBUTION_SOURCE}` |
>
> None of these are necessarily bugs — they may be deliberate scope decisions — but a reader relying
> on "team is always derived at query time" to reason about a stale-team symptom in the quadrant or a
> non-investment view will be wrong. This table is not exhaustive; it is what was verified, not a completeness claim.

```mermaid
flowchart TD
    DEP["1. Merge + deploy"] --> SYNC
    subgraph SYNC ["2. Work-items sync/backfill — ALL providers"]
        L["Linear (issues + attachment edges)"]
        G["GitHub / GitLab (PRs/MRs + comment/body edges)"]
    end
    SYNC --> CT["work_item_dependencies (extkey/attachment edges)<br/>+ work_item_team_attributions (latest primary owner)<br/>+ work_item_cycle_times (activity bridge)"]
    CT --> WG["3. work-graph build"]
    WG --> IM["4. investment trigger"]
    IM --> Q["5. allocation coverage % + chord<br/>recover via query-time join to primary attribution"]
```

### Ordered steps (per affected org)

> **Snapshot BEFORE you replay, not after.** You cannot verify a
> backfill's effect from the table after the fact. `work_item_team_attributions` is
> `ReplacingMergeTree(computed_at)`; ClickHouse's background merges physically collapse each
> `ORDER BY` key to its newest version over time, so on a table that has had time to merge, a plain
> (non-`FINAL`) row count already equals the `FINAL` count — the pre-replay candidate rows are gone
> from disk, not just hidden. There is no way to reconstruct "what did attribution look like before
> this backfill" from the table alone once merges have run. **Before step 2, snapshot the per-org
> primary-source distribution** (`SELECT source, count() FROM work_item_team_attributions FINAL
> WHERE org_id = {org} AND is_primary = 1 GROUP BY source`) and diff it against the same query after
> step 5. This is a prerequisite, not an optional nicety.

1. **Merge + deploy** the mechanism, the backfill CLI and the capture change.
2. **Backfill all providers** — Linear **and** GitHub/GitLab. Linear-only does
   nothing: the PR/MR rows and their edges come from the git providers, and the
   donor issues come from Linear. A single `--provider all` run (or per-provider
   with Linear synced so its issues are present) writes the edges and recomputes
   `work_item_team_attributions`. The org is derived from the sync config
, so `--org` is optional.
3. **Work-graph build**, then
4. **`dho workers investment trigger`** — these rebuild
   `work_unit_investments` + its `structural_evidence_json` `issues` **and**
   `prs` arrays (the coverage join keys — see §0);
   the backfill does not trigger them.
5. **Verify & recover** — the coverage %, chord, team Cycle Time × Throughput
   quadrant, and work-unit investment evidence recover automatically via the
   query-time join to primary attribution. Confirm the links were captured:

   ```sql
   SELECT relationship_type_raw, count()
   FROM work_item_dependencies FINAL
   WHERE org_id = {org}
     AND relationship_type_raw IN
         ('linear_attachment', 'github_comment_linear_url', 'external_issue_key')
   GROUP BY relationship_type_raw
   ```

   Zero `linear_attachment` rows after a Linear backfill means the org's issues
   carry no integration PR/MR attachments — there is then no link to inherit
   from, and an empty chord is **correct** (data-driven), not a bug.

> Exact CLI flags vary per command — confirm with `<cmd> --help`. The relevant
> entry points: work-items ingestion is automatic (native Go provider-sync
> route + webhooks) -- `sync work-items` is deleted, `backfill
> run` → `run_backfill_via_planner` (dispatches the same native route, does
> not call Python compute); `work-graph build` → `run_work_graph_build`;
> `investment trigger` → the native `investment.materialize` River kind
> (`dev-hops investment materialize` was deleted); `metrics
> daily` → `run_daily_metrics`.

---

## 6. Team complexity rollup

`team_complexity_daily` (ops migration `082_team_complexity_daily.sql`) is a
new, append-only, ownership-scoped table: team-keyed cyclomatic complexity,
rolled up from the repo-level `repo_complexity_daily` (already productionized
— `job_complexity.py`/`job_complexity_db.py`, `metrics complexity` CLI). Only
the team rollup was greenfield; repo-level complexity compute is unchanged.

Same hard rule as items 1-2: team = project/repo **ownership**
only. `repo_complexity_daily` carries no `team_id` column of its own (unlike
`user_metrics_daily`/`team_metrics_daily`), so
there is nothing to route around here — the resolution path
(`team_repo_ownership` only, no `teams.repo_patterns` fallback, D7013b) is
reused purely for consistency with items 1-2, not to avoid a tainted column.

```mermaid
flowchart LR
    RCD["repo_complexity_daily\n(per repo, per day)"] -->|"argMax(*, computed_at)\nreadback, org+day scoped"| FIN
    TRO["team_repo_ownership"] -->|"repo_id → team_id map"| FIN
    FIN["run_daily_metrics_finalize\n(once per org/day)"] -->|"SUM loc/cc/high/very_high;\nrecompute cc_per_kloc from sums"| TCD["team_complexity_daily\n(per team, per day)"]
```

| Column | Type | Notes |
|---|---|---|
| `org_id`, `team_id` | `String` | |
| `day` | `Date` | |
| `loc_total`, `cyclomatic_total`, `high_complexity_functions`, `very_high_complexity_functions` | `UInt64` | Summed across every `repo_complexity_daily` row the team owns this day (absolute counts, additive) |
| `cyclomatic_per_kloc` | `Float64` | Recomputed from the summed totals (`cyclomatic_total / (loc_total / 1000)`, `0.0` when `loc_total` is `0`) — **never** a naive average of each owned repo's own ratio. A ratio is not additive: averaging a 1-repo team's noisy 50.0 cc/kloc with a 9x-larger repo's 10.0 cc/kloc would give 30.0, when the loc-weighted true value is 14.0 |
| `contributing_repo_count` | `UInt32` | Diagnosability: how many distinct owned repos contributed a `repo_complexity_daily` row this day |
| `computed_at` | `DateTime64(6, 'UTC')` | |

`ENGINE = ReplacingMergeTree(computed_at) PARTITION BY toYYYYMM(day) ORDER BY (org_id, team_id, day)`
(migration 087), like every other daily rollup in this schema
(`compounding_risk_daily` and `team_cognitive_load_daily` since migration 096): a
re-computation inserts a new row with a later `computed_at`, a merge later keeps
only the newest row per key, and readers still dedup per `(org_id, team_id, day)`
via `argMax(<col>, computed_at)` because merges are eventual.

**Producer runs in the finalize step, once per org/day** — the native Go
executor (`internal/jobs/metrics/daily/team_complexity_native_executor.go`,
`TeamComplexityExecutor.ComputeFinalizeFamily`, registered via
`FinalizeHandler.SetNativeFinalizeFamilies`), the same once-per-org/day
finalize scope `ic_finalize`/`team_cognitive_load_daily` use. Unlike
`team_cognitive_load_daily` (which aggregates the current run's
already-computed in-memory rows directly), `team_complexity_daily` reads
`repo_complexity_daily` back from ClickHouse via
`argMax(tuple(...), computed_at)` for the org/day
(`loadRepoComplexityInputsForDay`) — `repo_complexity_daily` is written by a
separate job (`metrics complexity`) on its own cadence, not inside the daily
partition loop, so there is no in-memory copy to reuse. A day with no
`repo_complexity_daily` rows yet degrades to zero team rows (`return 0,
nil`), logged and counted (never raised) — same contract every
finalize family follows. There is no Python fallback: `buildDailyWorker` refuses the whole daily worker before any native family
construction is attempted if the ClickHouse connection fails to open.

**Fixtures:** the Python fixtures generator (`fixtures/runner.py`, run with `--with-metrics`) calls
`run_daily_metrics_finalize` once per generated day, mirroring `_cmd_metrics_daily`'s CLI pattern, so a
`--with-metrics` fixtures run produces the finalize-scope rows (`compounding_risk_daily` scope=team,
`team_cognitive_load_daily`, `team_complexity_daily`) and not only the REPO-scope `compounding_risk_daily` rows
of `run_daily_metrics_job`'s own inline finalize block (IC metrics/landscape only).

**Schema pin:** column types and the `ORDER BY`/engine clause are pinned
byte-for-byte in `full-chaos/dev-health-go`'s `schema.go`
(`ProductionColumns["team_complexity_daily"]` / `EngineFull`, tagged
`v0.4.0`) with a test asserting they match an **embedded copy** of this
migration's DDL exactly — same manually-synchronized pin as
`team_cognitive_load_daily` (§0.2), not automatic cross-repo enforcement.

---

## Source map

| Concern | Location |
|---|---|
| Attribution cascade + resolver builder | `metrics/compute_work_items.py` (`resolve_base_team`, `build_linked_issue_team_resolver`) |
| Resolver type | `providers/teams.py` (`LinkedIssueTeamResolver`, `ProjectKeyTeamResolver`, `TeamResolver`) |
| State-duration parity | `metrics/compute_work_item_state_durations.py` |
| Sync wiring | `metrics/job_work_items.py` |
| Scheduled recompute wiring | `metrics/job_daily.py` |
| Bounded donor/edge loads | `metrics/loaders/clickhouse.py` (`load_work_item_dependencies`, `load_work_item_dependencies_donors`) |
| Linear attachment capture (primary) | `providers/linear/normalize.py` (`extract_linear_dependencies`, `_is_scm_attachment`), `providers/linear/client.py` (`get_issue_attachments`) |
| GitHub comment / body capture | `providers/github/normalize.py` (`extract_github_comment_dependencies`, `extract_github_dependencies`) |
| GitLab capture | `providers/gitlab/normalize.py` |
| Recovery runbook | §5 above; backfill `backfill/runner.py`, investment `workers/work_graph_tasks.py` |
| Tests | `tests/test_linked_issue_team_inheritance.py` (removed with the Python api), `tests/test_pr_issue_link_capture.py` (removed with the Python api) |
| Schema (base + widened) | `internal/chmigrate/history/051_team_attribution_dimensions.sql`, `internal/chmigrate/history/053_manual_attribution_fallbacks.sql` |

> All Python paths above are repo-relative to `src/dev_health_ops/` (e.g. `metrics/compute_work_items.py`,
> removed with the Python api; its Go owner is `internal/teamattribution/cascade.go`). All Go paths are repo-relative to `ops/`.

