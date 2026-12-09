# AGENTS — dev-health-ops

Backend: ingest → metrics → API → jobs. The versioned platform contract (Work Graph, Investment taxonomy, sink-only, ClickHouse-only, hard bans, and documentation delivery) lives in [`.github/docs-legacy/contributing/platform-contract.md`](.github/docs-legacy/contributing/platform-contract.md) and is **not repeated here**. Deep dives: MkDocs site under [`docs/`](docs/index.md).

## Read-first

| Need | Source |
| --- | --- |
| Product intent / guardrails | [`.github/docs-legacy/product/prd.md`](.github/docs-legacy/product/prd.md), [`.github/docs-legacy/product/concepts.md`](.github/docs-legacy/product/concepts.md) |
| Repo layout & boundaries | [`docs/contribute/start/repository-map.md`](docs/contribute/start/repository-map.md), [`.github/docs-legacy/architecture/data-pipeline.md`](.github/docs-legacy/architecture/data-pipeline.md) |
| Dual DB (semantic vs analytics) | [`docs/contribute/architecture/data-and-storage.md`](docs/contribute/architecture/data-and-storage.md) |
| Settled attribution / ownership decisions (read BEFORE proposing a change or asking chris) | [`docs/contribute/architecture/team-attribution.md`](docs/contribute/architecture/team-attribution.md) §0.1 precedence, §0.4c-§0.4j (Jira teams, several owning teams, provider-scoped keys, team ids, day of the facts), §1.1 (one inferred owner per repo); [`docs/contribute/architecture/data-and-storage.md`](docs/contribute/architecture/data-and-storage.md) "Entity tree"; [`docs/reference/data-models/investment.md`](docs/reference/data-models/investment.md) "Units without repository evidence". Rulings with their reasons are in the Linear issues named there (CHAOS-2600, 8905, 8924, 8939, 8945, 9088, 9178, 9179) |
| Provider pattern | [`.github/docs-legacy/architecture/adr-001-canonical-provider-pattern.md`](.github/docs-legacy/architecture/adr-001-canonical-provider-pattern.md) |
| LLM categorization contract | [`.github/docs-legacy/llm/categorization-contract.md`](.github/docs-legacy/llm/categorization-contract.md) |
| API surface | [`docs/reference/graphql/index.md`](docs/reference/graphql/index.md), [`.github/docs-legacy/api/view-mapping.md`](.github/docs-legacy/api/view-mapping.md) |
| CLI & workers | [`docs/reference/cli/index.md`](docs/reference/cli/index.md), [`docs/operate/run/workers-and-jobs.md`](docs/operate/run/workers-and-jobs.md) |
| How to run / test tiers | [`README.md`](README.md), [`ci/check_go.sh`](ci/check_go.sh), [`ci/run_tests.sh`](ci/run_tests.sh) (live-e2e) |

## Source layout (`src/dev_health_ops/`)

| Dir | Role |
| --- | --- |
| `providers/<provider>/` | **Canonical** fetch + normalize. New integrations go here. github, gitlab, jira, linear. Contracts in `providers/base.py`; async REST helpers in `providers/_base.py`. |
| `connectors/` | **Legacy & frozen.** No new code — compatibility aliases only. |
| `processors/` | Orchestrate provider calls + persistence. No raw fetch / no provider normalization. |
| `metrics/` + `metrics/sinks/` | Compute rollups; **sinks are the only persistence path** (`sinks/clickhouse/`). |
| `workers/` | Job implementations shared with the Go fleet: sync, metrics, reports, team auto-import. The Celery app that used to consume them is retired. |
| `work_graph/`, `llm/`, `licensing/`, `reports/`, `backfill/`, `sync/` | Investment categorization, LLM calls, billing/licensing, AI reports, backfills, sync orchestration. |

## North Star (read before changing Ask Dev / Context Fabric behavior)

Canonical intent documents (Linear, Dev Health Ops project):
- **Ask Dev / Dev Health Ops North Star Summary**: https://linear.app/fullchaos/document/ask-dev-dev-health-ops-north-star-summary-eb80e9e132a4 — the standard future implementation decisions are measured against.
- **Dev Health Ops Purpose and Contract**: https://linear.app/fullchaos/document/dev-health-ops-purpose-and-contract-2026-08-28-112058-pdt-d6e5c6c391b9 — question contracts, answer schema, boundaries.
- **Review of North Star Summary**: https://linear.app/fullchaos/document/review-of-north-star-summary-2026-08-28-97180bc4b921

One-line definition: *Ask Dev turns a natural engineering question into a bounded investigation across canonical facts, organizational context, graph evidence, and derived findings, then returns the strongest defensible explanation, evidence, uncertainty, and next action in the form best suited to the user's intent.*

Design checks every Ask Dev / acr / ops-metrics change must pass — checks 1–15 are North Star §22 principles; checks 16–18 are repository operating rules from the review doc above:
1. Intent determines evidence — never answer the nearest measurable question.
2. Retrieval is part of reasoning — correct intent with failed retrieval is a failed answer.
3. Preserve semantic distinctions — status ≠ completion ≠ readiness ≠ health ≠ pressure ≠ investment ≠ burden ≠ productivity.
4. Evidence rules constrain claims; they do not refuse the conversation.
5. Make partial truth useful.
6. Memory carries investigation context (subject, cohort, scope, window, comparison basis persist across turns).
7. Graph edges establish relevance, not cause.
8. Scores help prioritize; drivers explain — never a bare score.
9. Investment explains tradeoffs.
10. Rich views (tables, landscapes, treemap/sunburst/sankey, burndown, Monte Carlo) are conditional on intent, never default.
11. The answer contract is richer than the prose (completeness/terminal state/coverage are public contract fields).
12. Missing is not healthy — unknown/stale/sparse/not-applicable/zero are distinct.
13. Small-org reality (3–8 teams, thin history) must work.
14. Prefer investigation over diagnosis-by-metric.
15. Ask Dev is the product surface over Context Fabric; metrics/graph/landscape/investment views are supporting surfaces.
16. Diagnoses need an executed repro; label code-argued findings as such.
17. Daily tables keep the newest `computed_at` per key (ReplacingMergeTree) and readers still dedup with `argMax`/`LIMIT 1 BY`; never zero-fill missing days.
18. Authorization is re-checked live every turn — never carried as conversation memory.

Contract rule: any acr contract widening ⇒ ask-dev pin bump before any live proof. Team authorization is ownership-derived (`team_repo_ownership` rows), so team answers are impossible until ownership is synced.

Data vocabulary: "local" = the admin@test.com org (`70d529e0`, REAL synced data on the compose stack); `dho fixtures generate` (frozen parameter sets only, `--seed` required, analytics rows only) = contrived CI data; "prod" = read-only post-deploy readback. Team = project/repo OWNERSHIP only (never person→membership→team); ownership is sync-derived, provider-agnostic; no manual TEAM mappings (ClickHouse `manual_fallback` records remain valid for work-item/PR attribution — never for team authorization).

Checks that bite hardest here: 3, 9, 12, 13, 17 — plus: team is OWNERSHIP only, never person→membership→team; metrics readers dedup daily tables by `computed_at` (`argMax`/`LIMIT 1 BY`; merges are eventual), never zero-fill missing days.

## Ops-specific rules (beyond root contracts)

- **Comments:** a comment states the rule that holds now and at most one ticket id. Ticket history belongs in the commit message. Apply this to each file you touch; no mass comment rewrites.
- **Provider boundary:** raw fetch/auth/pagination/retry/rate-limit + normalization stay inside the provider; processors only orchestrate. Hard ban: new code under `connectors/`.
- **Backend selection:** semantic DB via `--db`/`POSTGRES_URI` (legacy `DATABASE_URI`); analytics via `--analytics-db`/`CLICKHOUSE_URI`; secondary sink `SECONDARY_DATABASE_URI` for `sink='both'`.
- **aiosqlite** is allowed for test fixtures / local ephemeral dev only — never a production semantic DB, never analytics, never CI long-runs. URL-normalization helpers in `db.py` / `metrics/db_utils.py` are compatibility, not permission.
- **LLM compute-time:** strict JSON per `work_graph/investment/llm_schema.py`, canonical subcategory keys, extractive evidence quotes, one repair attempt then deterministic fallback, audit fields persisted.
- **Grafana queries:** table format + stable ordering; normalize null/empty `team_id`; use `WITH … AS` aliasing (not `WITH name = expr`). Don't replatform dashboards incidentally.
- **Atlassian AGG:** Jira issue listing is REST/JQL; GraphQL is fetch-by-key + worklog/ops-team enrichment. Gate with `ATLASSIAN_GQL_ENABLED`, `JIRA_FETCH_WORKLOGS`, `JIRA_USE_PROVIDER`.
- **Team attribution source of truth (CHAOS-2600 — governing contract, rolling out CS1–CS7):** ClickHouse is the **only** system of record for teams **and** identity→team membership; there is no Postgres `TeamMapping`/`IdentityMapping` — those models, services, and tables were **deleted in CHAOS-2600 CS6 (CHAOS-2607)** (Alembic `0020` drops the tables), along with the bridge `team_bridge.py` + `team_reconcile.py` (removed CS5), the `sync-team-drift`/`reconcile-team-members` tasks, and the Postgres-backed drift engine (the four admin drift-review endpoints currently stand as HTTP 501 stubs and are being **rebuilt natively on ClickHouse — not deleted — under CHAOS-2622**; the earlier "removed in CS7 with the web caller" intent is superseded and must not be executed). Admin team/identity CRUD goes through `ClickHouseTeamAdminService` / `ClickHouseIdentityStore` (CH `teams` + `identities`); identity membership is edited surgically by facet so Auto Import members survive. Manual mappings are ClickHouse fallback records (`source = manual_fallback`) — never overrides, never outranking WTI-native facts. PR/MR attribution comes from an **actual linked issue donor row**, not an issue-key prefix. Staged precedence + decision tree + off-the-rails matrix: [`docs/contribute/architecture/team-attribution.md`](docs/contribute/architecture/team-attribution.md) §0.
- **ClickHouse time bounds:** never compare a DateTime64 column with a strict `<` or `>` against a DateTime bound (a positional `?` time.Time, `{x:DateTime}`, `toDateTime(..)`, `now()`): ClickHouse prunes the boundary second wrongly in a sort key, partition key or skip index. Bind `chtime.Micros(t)` as `fromUnixTimestamp64Micro(?, 'UTC')`, use a `{x:DateTime64(3, 'UTC')}` parameter, or use `<=`/`>=`; `internal/cigates/chdatetime` fails the build on keyed columns. It is a best-effort text scan of literal SQL, NOT a proof: a `WITH`/join alias that reuses a column name and SQL assembled at run time (`fmt.Sprintf` arguments, fragments joined with a variable) pass it.
- **Documentation freshness:** when you change attribution behavior (precedence, WTI normalization, PR/MR issue linking, manual fallback, ClickHouse attribution tables, API provenance), update the matching docs **in the same PR** and make tests assert the documented precedence. The legacy Postgres-path docs (`database-architecture.md`, `cli-reference.md`) are rewritten in the CS that removes that behavior (CS5/CS6). If docs and code disagree, the implementation is incomplete.
- **Entity tree:** Repository <> Pull request <> Issue <> Project, for every provider. The issue <> pull request link of record is the table `work_graph_issue_pr` (provenance tier native > explicit_text > heuristic; name the tier, never present a lower one as native; explicit_text and heuristic are a fallback only: a pull request or an issue with a native link gets no lower-tier link, and the work-graph build retracts any it finds, chris 2026-10-15; a pull request work item is never the issue side), never an issue-key prefix, an issue's own `repo_id` or a team's repositories; a team is reached through ownership only. Read the diagram before designing any walk, membership, link or ownership logic: [`docs/contribute/architecture/data-and-storage.md`](docs/contribute/architecture/data-and-storage.md) "Entity tree: repositories, pull requests, issues, projects".
- **Provider coverage (provider-agnostic contract):** attribution must be tested across the full **provider × entity matrix** — `{jira, gitlab, github, linear} × {teams, projects, members, issues}`. Changes must keep the matrix green; **never add Linear-only coverage** (jira/github/gitlab work items have `native_team_key=None`, so non-Linear attribution rides entirely on the autoimport team/project/member dimension). Live matrix + open gaps: [`docs/contribute/architecture/team-attribution.md`](docs/contribute/architecture/team-attribution.md) §0.4 (gaps tracked in CHAOS-2609).

## CLI quickref (full reference: [`docs/reference/cli/index.md`](docs/reference/cli/index.md))

```bash
dho migrate postgres upgrade && dho migrate clickhouse upgrade     # required on fresh envs (or: dho migrate upgrade)
CLICKHOUSE_URI=… dho sync git --provider local --repo-path PATH
dho backfill run --config-id <uuid> --backfill 30                  # work items sync through the native Go route; no manual per-provider verb
CLICKHOUSE_URI=… dho fixtures generate --sink "$CLICKHOUSE_URI" --seed 20260219 --repo-name acme/live-e2e --days 14 --commits-per-day 6 --pr-count 24 --team-count 10 --with-metrics --with-work-graph   # frozen parameter sets only
dho workers metrics daily-start --org <org-id> --day <YYYY-MM-DD> --reason <code> --correlation-id <id>
```

**Interim (CHAOS-2475):** a bare `dho` verb runs inline in your terminal session. Prefer triggering the equivalent job (sync-config/backfill endpoints, `triggerReport` mutation) so workers supply tokens/LLM/Stripe keys. **Celery is retired (CHAOS-4026, 2026-08-21):** the Go processes are `dho worker` and `dho scheduler`; see [`docs/operate/run/workers-and-jobs.md`](docs/operate/run/workers-and-jobs.md) for running the Go worker/scheduler processes.

## Tests & hooks

- The api is Go (`dho api`, `dho query-api`): its tests are Go tests under `internal/`. There is no Python api test tree.
- The GraphQL schema pin `contracts/graphql/v1/schema.graphql` is consumed by web CI for drift detection.
- **Lefthook** (`make install` once — `core.hooksPath` is shared across worktrees): `commit-msg` strips agent attribution; `pre-push` runs the pinned shellcheck. Fix code, do not add ignores or config exclusions.
- **Mutation testing has no shared harness — do not write one.** `scripts/mutation_harness.py`, its ~8k lines of meta-tests, and its 98 checked-in plan JSONs were removed under CHAOS-3875: no GitHub workflow ever ran them, only `ci/local_validate.sh`'s `verify` stage touched the harness at all, and the plans had to be re-anchored by hand on every refactor of the files they pinned. The durable lesson from the 2026-07-26 incident survives the tool: three ad-hoc per-lane harnesses produced false results, all the same shape — the harness could not detect its own failure. One left `if false && (guard)` on disk while reporting a restore it had "verified" with `go build`; one used `git checkout` to restore and silently reverted unrelated uncommitted edits; one waited on `pgrep -qf "m22.sh"`, matched its own command line, and hung. **Never verify a restore with a build or a git check** (`go build`/`go vet` pass on `if false && …`; `git diff` calls an *untracked* file clean whatever it contains), and **mutate compound predicates clause by clause** — a wholesale mutation reported KILLED on a condition holding a wrong, unasserted clause. If you need a one-off kill proof, run it by hand, restore by content digest, and keep it out of the tree.
- **Posture / migration changes: run `bash ci/posture_integration.sh --run` before the DELTA (CHAOS-11439); on a host with the go-guard shim, run it inside ONE slot: `go-slot.sh -t <sum of the inner caps, seconds> -m 16 -- bash ci/posture_integration.sh --run` (the script refuses an un-capped run when the shim is first on PATH).** The role, grant, posture and migration integration packages run only in the merge queue, so an untested change there fails the queue and every entry stacked behind it. The helper lists the 16 packages when a changed path is a trigger (a new file under `internal/pgmigrate/sql/`, role/grant/posture storage code, `internal/testsupport/domainroledb`, a listed package directory), and `--run` runs them in a fresh worktree of HEAD under `scripts/capped.sh`, with a rebuilt environment, and prints one `RECEIPT` line per package. Put the `RECEIPT-HEAD`, `RECEIPT` and `RECEIPT-SUMMARY` lines in the DELTA. Reviewer checklist: the head sha = the PR head; `packages=16` and `packages_sha256` = `git show <sha>:ci/posture_integration_packages.tsv | grep -v '^#' | grep -v '^$' | sha256sum`; `script_sha256` = `git show <sha>:ci/posture_integration.sh | sha256sum`; the runner sha; `go_version` = go.mod; 16 PASS; `fail=0`. It resists ordinary environment and tree state; deliberate host tampering is out of scope. It is a heuristic, not a gate, and is retired when the posture work settles (review by 2026-12-01).

## Worktrees and branches

Agents keep creating branches that track `origin/main`, then a bare `git push` pushes straight to `main`. The canonical recipe, every time:

```bash
git worktree add --no-track -b <branch> <path> origin/main
cd <path>
# or, without a worktree: git switch -c <branch> --no-track origin/main
git push -u origin HEAD:<branch>
```

- `--no-track` is required. A branch created without it silently tracks `origin/main`, and a bare `git push` from that branch pushes to `main`, not your branch.
- Push with an explicit refspec, `HEAD:<branch>` (or `-u origin HEAD:<branch>` the first time) — never a bare `git push`.
- Verify before the *first* push: `git for-each-ref --format='%(refname:short) -> %(upstream:short)' refs/heads/<branch>` must print nothing after `->`. After `git push -u` sets the upstream, the same command legitimately prints `origin/<branch>` — the check that matters from then on is that it never prints `origin/main`.
- **`dev-health-go` trap:** that repo sets `push.default=upstream`. A tracked branch plus a bare `git push` pushes `main` there even faster than elsewhere — the same `--no-track` + explicit-refspec recipe is mandatory, no exceptions.

### Cluster-isolated lanes (CHAOS-4428)

Several standing rules in this file exist only because every lane shares ONE
Docker Compose stack. If your lane runs in its own namespace on the local kiac
cluster, they do not apply to you:

- **Unmerged-migration downgrade.** You do not have to downgrade an unmerged
  Alembic revision to unblock a sibling lane. `alembic_version` is per database
  and each namespace has its own Postgres — two namespaces have been held at
  0115 and 0109 simultaneously with both stacks healthy.
- **Compose heads-up before a rebuild.** `helm upgrade` touches one namespace,
  so no cross-domain heads-up is needed.
- **The `local_validate` lock — scoped, not host-wide.** `LOCK_DIR` is
  `<root>/dev-health-ops-local-validate.${CH_CONTAINER}.lock` (root: `DEV_HEALTH_LOCK_ROOT`, else
  `/var/lib/oci-cache/lane-scratch/tmp` if it exists, else `/tmp`; never `TMPDIR`; an explicit `LOCK_DIR` wins), so runs targeting
  *different* ClickHouse instances never serialize against each other. A lane
  passes a lane-scoped `CH_CONTAINER` and runs beside a Compose-stack gate by
  construction. (An earlier draft of this section claimed lanes were exempt from
  a host-wide lock, which was wrong; then claimed the mode did not exist, which
  became wrong when it did. Both are corrected here — CHAOS-4457.)
- **Running the gate against a lane's own datastores.** Set
  `CH_TRANSPORT=http` with `CH_HOST`/`CH_HTTP_PORT` pointed at the lane's
  ClickHouse (`CH_HTTP_SCHEME=https` for a TLS endpoint), and a lane-scoped
  `CH_CONTAINER` as the lock key. `CH_HTTP_SCHEME` steers only this script's
  own `curl` legs. The migration stage runs `dho migrate clickhouse` (built on demand into `.build/dho`, or `DHO=<path>`), which speaks the **native** protocol: set `CH_NATIVE_PORT` (default 9000) to the lane's native port; `CH_HTTP_SCHEME=https` is refused by the probe (there is no TLS native leg), so a lane needs a plaintext endpoint. Point `DEV_HEALTH_POSTGRES_TEST_URI` at the
  lane's Postgres using the **asyncpg** dialect (`postgresql+asyncpg://`), and
  at a **scratch** database — several opt-in tests assume an empty
  `worker_job_outbox` and fail against a `backups/`-restored one.
- **"Never write to the shared Postgres/ClickHouse."** Write freely inside your
  namespace; the blast radius stops at its boundary.

Everything above except the lock row has been executed: two namespaces held
Alembic 0115 and 0109 at the same instant on one cluster with both stacks
healthy. The lock row is the one claim this lane could not make good on.

What does NOT change: never touch another lane's namespace, never
`kiac down`/`delete`/prune a cluster you did not create, and never run
host-wide `container system` verbs — they stop every kiac VM on the machine.

Recipe, cost, and the testcontainers-per-suite policy: see the Linear document "Lane isolation on a kiac cluster (internal, moved from public docs)".

## Landing the plane

- **Push early and incrementally.** “Work is not done until `git push` succeeds” is not only end-of-run cleanup. One CHAOS-3033 lane ran 57 minutes, compacted with “commit, push, PR” still in its plan, and delivered code that was never pushed. Push after the first commit; an unpushed worktree is one crash from nothing.
- **Split landing from long autonomous work.** Commit, push, and PR is short, mechanical, and high-certainty. Exploratory porting is long and compaction-prone. Dispatch landing as its own short task.
- **Give long-running lanes a durable brief and a todo pointer.** Write the brief to `<project>/.remember/lanes/<lane-id>/BRIEF.md`. The `dev-health` root is not a git repository, so this does not pollute `git status --porcelain`; unlike `/tmp`, it does not evaporate. Forty review artifacts were lost in `/tmp` (CHAOS-3169). The todo list is load-bearing because the harness re-injects it after compaction: its first item must be “re-read BRIEF.md” and its last must be “land per BRIEF.md”. Require the lane to quote a `MARKER` line from the brief in its final report; otherwise “I re-read it” is unverified. Briefs are operational scaffolding for one run. Decisions and plans still belong in Linear, never only in `.remember/`.
- **Do not let worker lanes delegate to sub-agents.** One port lane blocked on a delegated result and was killed after 30 minutes of inactivity without producing anything. Two sibling lanes completed the same task without delegating. A “30 minutes of inactivity” timeout is itself a fallback masquerade: an outstanding call made the lane look alive until the clock showed it was dead.
- **A cited constructor is not proof of capability.** The constructor must be reachable with only its own switch enabled. A port satisfied the `file:line` acceptance bar while `cmd/dev-health-worker/provider_sync.go` returned an empty worker family because its config switch was missing from the activation condition. Registry ownership did not make the binary construct it. Strengthen the bar: cite the constructor and prove reachability with a table-driven test that enables only each pair's switch.

## Compute-port parity (CUT-20)

There is ONE row-comparison vocabulary in this repo:
[`internal/testsupport/oraclecompare`](internal/testsupport/oraclecompare)
(type-tagged leaves, exhaustive reflection over the concrete row type,
exclusions that need a written reason and must actually match something). Three
boundaries sit on it: row-vs-row oracle pairs in `internal/providersync`,
write-vs-readback in that package's readback pairs, and store-vs-store whole
TABLE parity, which was `internal/testsupport/computeparity` -- retired
(CHAOS-5336) along with dora/capacity, its only two callers; see
`contracts/compute-parity/v1/README.md` §4 for the recipe a future two-sided
family should follow to recreate this boundary.

If you are about to write a comparison rule -- how to encode a value, when two
values are equal, how an exclusion is declared -- it already exists. A second
one is the defect CHAOS-3092 P0 was created to remove.

Field completeness comes from the row TYPE, never a hand-written column list:
the SELECT is derived by reflection, so adding a column to the struct adds it to
the query and the diff in one edit. Fixtures are producer-derived and stores are
built from the real migration chain -- `scripts/worker/compute_parity_fixtures.py`
was the concrete example (RETIRED, CHAOS-5336, with `job_dora.py`/`job_capacity.py`
and its two Go callers; see `contracts/compute-parity/v1/README.md` §4 for the
recipe a future two-sided family should follow with its own producer script).
Operational health is a SEPARATE claim; its Python comparator was retired
(CHAOS-10180, runtime mode was unused by ruling); nothing compares product rows in Python. How-to:
[`contracts/compute-parity/v1/README.md`](contracts/compute-parity/v1/README.md).

## PR and CI conventions

- PR title: `<type>(<area>): CHAOS-<n> <description>`, type in feat|bug|enhancement|chore|fix|docs, exactly one id. The `pr-title` check (`.github/workflows/pr-title.yml`, pattern in `ci/pr_title_check.sh`) enforces it, in the merge queue too (it reads the queued PR by REST); `dependabot[bot]` is exempt by author. A PR body Part-of line names the parent, never the id in the title. The check also refuses a title whose ticket owns a live temporary or decision row of `ci/auth_exception_ledger.tsv`: the merge would close the owner while the row stays, so the PR removes the row or re-homes it first (CHAOS-13180).
- The `governance` check requires `TEST-EVIDENCE` and `RISK-NOTES` markers in the PR body when a change touches `src/dev_health_ops/workers/provider_unit_route.py`. This is a PR-body requirement, not a code requirement. Missing markers cost two lanes a CI round.

## Pre-push validation gate (REQUIRED for every ops change)

Before pushing ANY change to `dev-health-ops`, run the standing local gate from the
worktree root:

```bash
bash ci/local_validate.sh
```

It is a LOCAL gate and runs no Python. It MUST be green before `git push`:

1. A ClickHouse stage that CI's unit tiers never run: it provisions an isolated **scratch db**,
   migrates it with `dho migrate clickhouse` (built on demand from this tree) and proves
   the migration status is current. The Go gates themselves run through `ci/check_go.sh`
   and the dedicated Go CI, not through this script.
2. A **host-wide single-flight lock** (CHAOS-3403): the gate serializes across every
   worktree on the host, since all worktrees share one ClickHouse container and one
   host's CPU/RAM. A run that finds the lock already held blocks, waiting up to
   `LOCK_WAIT_SECS` (default 1800s = 30 minutes), then fails with an actionable
   message naming the holder's PID and cwd. `LOCK_WAIT_SECS=0` fails fast instead
   of waiting.

### Safety rule (NON-NEGOTIABLE)

The local container `dev-health-clickhouse-1` db `default` holds **real dev data**.
The gate **MUST NOT** create/drop/alter tables in `default`. It isolates everything to
a scratch db (default `ci_local_validate`) via `CLICKHOUSE_URI=…/ci_local_validate`,
and **drops that scratch db on exit (trap cleanup)**. `CLICKHOUSE_URI` must never
default to `…/default` for any `-m clickhouse` run, migrate, or `ensure_schema(force=True)`
call. If you must run CH tests by hand, always export the scratch DSN first and unset
it after.

**CHAOS-3571 (stage manifest):** the gate never "cleanly SKIPs" when docker / the CH
container is unavailable — that exact behavior let a FAILED docker probe read as
"container not running" and silently drop stages while still printing `GATE PASSED`.
Every reason the CH stages might not run (docker missing, the probe itself
failing/timing out, the container confirmed absent, a missing `dho` binary) is a
**hard failure** with a message naming the true mechanism. `SKIP_CLICKHOUSE=1` is
refused: the CH stages are the only stages the gate has, so a skip would declare
nothing and still pass. A machine-readable `GATE_STAGE_MANIFEST …` log line carries
the literal `declared=<N> executed=<N>` counts plus the exact stage ids that ran, the
verdict line carries the same information (`GATE PASSED. [3/3:
ch_probe,ch_scratch_create,ch_migrate] safe to push.`), and a self-check fails the gate
on any declared-but-not-executed gap even if every stage that did run passed. See the
"STAGE MANIFEST" header comment in `ci/local_validate.sh`.

Do not push if `ci/local_validate.sh` prints `GATE FAILED`.
