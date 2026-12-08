# `dho` CLI Reference

Complete reference for `dho`, the command-line interface of dev-health-ops.

---

## Overview

`dho` is one Go binary. `dho help` lists the commands, and `dho <command> --help` prints the flags and the environment of one command. Command groups:

- `sync` : ingest provider data (git, prs, blame, cicd, deployments, incidents, security, tests) and sync team catalogs (teams). Work items are synced by the native Go provider-sync route, with no command (see `sync work-items` below)
- `metrics` : `metrics validate-flags` is the read-only diagnostic; metric runs are dispatched with `dho workers metrics ...`
- `fixtures` : frozen synthetic data for CI and local work (generate, product-telemetry, load-synthetic, finalize-synthetic-sync)
- `work-graph` / `investment` / `recommendations` : no `dho` verb of their own: native Go jobs compute them, and `dho workers` enqueues them (see the Work Graph, Investment and Recommendations sections below)
- `admin` : users, orgs, licenses, feature flags, billing plans, feature bundles, LLM settings
- `billing` : Stripe reconciliation
- `ai` : AI governance allowlist
- `migrate` : PostgreSQL and ClickHouse schema migrations
- `api`, `query-api`, `worker`, `scheduler`, `reconciler`, `stream-runner` : the long-running services
- `workers` : the operator CLI for the Go job runtime
- `backfill` : historical backfill
- `maintenance` : operational cleanup
- `mint` : credential minting
- `push` : customer push ingestion client
- `goapi`, `contracts` : Go API rollout and job-contract operator verbs

### Running a verb

`dho` verbs run in your terminal session and exit when they finish. The Go worker fleet runs scheduled work on its own schedules, in an environment where credentials and configuration are validated before a job is admitted. Prefer letting the scheduled run do the work, and treat an inline invocation as a diagnostic you supply every input to yourself. See [Run workers and jobs](../../operate/run/workers-and-jobs.md) for the Go worker, scheduler, reconciler, and stream-runner processes.

---

## Global Arguments

Global flags go **after** the verb (`dho sync git --org <org-id> ...`).

| Argument | Environment Variable | Description |
|----------|---------------------|-------------|
| `--db` | `POSTGRES_URI` | PostgreSQL connection (semantic: users, settings) |
| `--analytics-db` | `CLICKHOUSE_URI` | ClickHouse connection (analytics: metrics, data) |
| `--org` | `ORG_ID` | Organization id. If it is not set, the verb uses the first organization in PostgreSQL |

`--db` and `--analytics-db` are **not** aliases. They point to different databases serving different roles (see Dual-Database Architecture below). If `POSTGRES_URI` is not set, `--db` falls back to `DATABASE_URI`. Each verb's `--help` lists the flags and environment variables it reads.

Verbs that write analytics accept `--sink`; ClickHouse is the only supported analytics backend, and any other value is refused.


### Dual-Database Architecture

Dev Health Ops uses two databases:

| Layer | Database | Env Var | Purpose |
|-------|----------|---------|---------|
| **Semantic** | PostgreSQL | `POSTGRES_URI` | Users, orgs, settings, credentials |
| **Analytics** | ClickHouse | `CLICKHOUSE_URI` | Commits, PRs, work items, metrics |

See [Data and storage boundaries](../../contribute/architecture/data-and-storage.md) for details.

### Database Connection Strings

| Backend | Format | Example |
|---------|--------|---------|
| PostgreSQL | `postgresql://` | `postgresql://postgres:postgres@localhost:5555/postgres` |
| ClickHouse (native protocol) | `clickhouse://` | `clickhouse://ch:ch@localhost:9000/default` |

The `dho` verbs that read ClickHouse speak the native protocol (port 9000 on the local compose stack). `fixtures generate` also accepts a DSN on the HTTP port (8123, or 8443 with TLS) and speaks HTTP to it.

---

## Input Validation (Preflight)

Before a verb runs, `dho` checks that the inputs it needs are present. A missing required input ends the verb with exit code **2** and a message that names what is missing, and nothing runs:

```bash
$ dho sync git --provider github
dho sync git: missing required input(s): ClickHouse analytics database: pass --analytics-db or set CLICKHOUSE_URI
```

When a preflight check says no (for example a refused environment or a refused parameter set), the verb exits with code **3** and writes nothing. See [Exit Codes](#exit-codes).

**Requirement matrix:**

| Requirement | Commands |
|-------------|----------|
| ClickHouse (`--analytics-db` / `CLICKHOUSE_URI`) | `sync git`, `sync prs`, `sync blame`, `sync cicd`, `sync deployments`, `sync incidents`, `sync security`, `sync tests`, `sync teams`; `metrics validate-flags`; `ai allowlist list/set` (+org); `migrate clickhouse upgrade/status/repair`; `fixtures generate` (`--sink`) |
| PostgreSQL (`MIGRATION_DATABASE_URI`, else `POSTGRES_URI`) | `admin ...` (except `admin users/orgs/billing` and `billing reconcile`, which also accept `API_DATABASE_URI`); `maintenance ...`; `migrate postgres ...` |
| Organization (`--org` / `ORG_ID`) | `ai allowlist list/set`, `sync teams` |

> The org id of the `sync <target>` verbs falls back to the first organization in PostgreSQL when `--org` and `ORG_ID` are omitted.

> Read-only commands that do not open a connection (`migrate postgres heads`, `migrate postgres history`) need no environment.

---

## Sync Commands

> **Warning:** `dho sync <target>` runs in your terminal session and needs provider credentials (such as `GITHUB_TOKEN`, `GITLAB_TOKEN`, or the GitHub App flags). Running it without them ends the verb with a message that names the missing credential.
>
> **Scheduled alternative:** trigger the sync via `POST /api/v1/admin/sync-configs/{config_id}/trigger`. The API plans the `SyncRun` and commits a durable reference-discovery wakeup; the reconciler publishes it through the active sync-dispatch route.

`dho sync git|prs|blame|cicd|deployments|incidents|security|tests` run in-process, without a scheduler, through the same provider routes the worker runs. They work on a single GitHub repository (`--owner/--repo`), a single GitLab project (`--project-id`), or every repository or project a `--search PATTERN` batch lists (`--group`, `--max-repos`, `--batch-size`, `--max-concurrent`). Exit codes: 0 ok, 1 refused by the verb or failed, 2 usage error, 3 not available in `dho`.

- **Credentials.** Give a credential with `--auth` (or `GITHUB_TOKEN` / `GITLAB_TOKEN`, or the GitHub App flags) and an organization with `--org` (or `ORG_ID`). With no organization, `dho` uses the oldest organization in PostgreSQL (`--db`, `POSTGRES_URI` or `DATABASE_URI` names the database). For GitHub with no token or App flags, it uses the credential that the organization's one active GitHub integration points at (`credential_id`, decrypted with `SETTINGS_ENCRYPTION_KEY` and `SETTINGS_ENCRYPTION_SALT`). When the organization has more than one active GitHub integration, set `DHO_GITHUB_INTEGRATION_ID` to the UUID of the one to use: the refusal text lists the candidate ids. The variable must be a UUID of an active GitHub integration of the organization (an empty value is refused too). A refusal that has a typed reason is logged at warn level with that reason, and the verb ends with `Missing GitHub credentials`, except for `database_url_refused`. When no organization is given, a failed read of the first organization is logged with `database_url_not_usable`, `database_connect_failed` or `database_query_failed`, and an empty organizations table with `organization_not_found`; each line has an empty `org_id`. The verb then ends with `Missing GitHub credentials`. The reasons are: `github_integration_not_found` (no active GitHub integration), `github_integration_no_credential` (the active integration has no credential), `github_integrations_ambiguous` (more than one active GitHub integration and no `DHO_GITHUB_INTEGRATION_ID`), `github_integration_selector_invalid` (`DHO_GITHUB_INTEGRATION_ID` is not a UUID), `github_integration_selector_not_found` (`DHO_GITHUB_INTEGRATION_ID` is not an active GitHub integration of the organization), `credential_row_not_found` (the credential row is missing or not active), `credential_ciphertext_empty`, `credential_config_invalid`, `encryption_key_not_configured`, `encryption_key_not_resolvable`, `credential_decrypt_failed`, `credential_payload_not_json`, `credential_payload_not_object`, `credential_private_key_path_unreadable`, `credential_shape_invalid`, `database_connect_failed`, `database_query_failed`, `database_url_not_usable`, `database_url_refused`, and `organization_not_found`. A database URL the lookup cannot use logs `database_url_refused` and exits 1 with `<ErrorType>: the database URL cannot be used for the credential lookup (Python's create_async_engine refuses it)`, where `<ErrorType>` is the exception name for the URL. The message does not include the URL.
- **Targets.** `incidents` runs for GitLab only: GitHub has no native incident source, and the verb exits 1 with a message that says so.
- **Local repositories.** `--provider local` runs `git`, `prs` and `blame` on a local repository (`--repo-path`, default `.`) with the `git` binary: the repository row (its id is the digest of the origin remote URL, or of the absolute path; `REPO_UUID` overrides it), the commits, the per-file commit stats, and the merged and open pull requests inferred from merge-commit messages and `refs/pull|merge-requests/<n>/head`. `blame` writes the working tree's files (`git_files`) and the line-by-line `git blame` of every file that is not binary, media, dependency or build output (`git_blame`).
- **Failures.** A failed ClickHouse insert makes the verb exit 1. A commit, pull request or blame line timestamp after the year 2262 (which the ClickHouse client cannot write as a `DateTime64`) also makes it exit 1.
- **Chunked targets.** `cicd` and `tests` run the worker's chunked routes (bounded chunks, each written and read back before the next). The chunk checkpoint is held in memory for the run: nothing is resumable across processes, so an interrupted run starts again from the beginning of its window, and rows written by the earlier run converge to the same logical rows in ClickHouse.
- **Batches.** A failed repository or dataset never stops the batch and is never swallowed: each failure is named on stderr (repository, dataset, cause), and the command exits 1 if any failed. `--max-concurrent` bounds repositories in flight. `--use-async` is accepted and ignored.
- **Refused flags.** `--max-commits-per-repo` on `git` and `blame` (the routes fetch the whole window and stop at their own page caps) and `--rate-limit-delay` on a `prs` batch (the routes back off on the provider's own rate-limit signals) are refused with a usage error (exit 2, nothing listed, opened or written).
- **Repository row.** The routes write the repository row from the provider's repository metadata. The `git` target does not also run blame: blame is the separate `blame` target.
- **Synthetic data.** `--provider synthetic` is not a source of real data. The CI synthetic targets load with `dho fixtures load-synthetic`.

### `sync git`

Sync git repository data. Uses `CLICKHOUSE_URI` (analytics layer).

```bash
# Local repository
dho sync git --provider local \
  --repo-path /path/to/repo

# GitHub
dho sync git --provider github \
  --auth "$GITHUB_TOKEN" \
  --owner torvalds \
  --repo linux

# GitHub App
dho sync git --provider github \
  --github-app-id "$GITHUB_APP_ID" \
  --github-app-key-path "$GITHUB_APP_PRIVATE_KEY_PATH" \
  --github-app-installation-id "$GITHUB_APP_INSTALLATION_ID" \
  --owner my-org \
  --repo my-repo

# GitLab
dho sync git --provider gitlab \
  --auth "$GITLAB_TOKEN" \
  --project-id 278964
```

**Options:**
| Option | Description |
|--------|-------------|
| `--provider` | `local`, `github`, `gitlab` (`synthetic` is not a source of real data) |
| `--auth` | GitHub/GitLab token override (PAT mode for GitHub) |
| `--github-app-id`, `--github-app-key-path`, `--github-app-installation-id` | GitHub App auth flags. Mutually exclusive with PAT auth. |
| `--repo-path` | Path to local repo |
| `--owner`, `--repo` | GitHub owner/repo |
| `--project-id` | GitLab project ID |
| `--gitlab-url` | GitLab instance URL (default `$GITLAB_URL` or `https://gitlab.com`) |
| `--since` | Start date, inclusive (ISO `YYYY-MM-DD`). Mutually exclusive with `--backfill` |
| `--before` | End date (exclusive, ISO `YYYY-MM-DD`, default: tomorrow) |
| `--backfill N` | Backfill N days ending before `--before` (default 1). Mutually exclusive with `--since` |
| `--sink` | Analytics backend (`clickhouse` only; default) |

GitHub authentication precedence is CLI flags > environment variables > stored database credentials. Use either PAT auth (`--auth` or `GITHUB_TOKEN`) or GitHub App auth, not both. See [Connect GitHub](../../admin/data-sources/github.md).

### `sync prs`

Sync pull request data. Uses `CLICKHOUSE_URI`.

```bash
dho sync prs --provider github \
  --auth "$GITHUB_TOKEN" \
  --owner org \
  --repo repo
```

### `sync work-items` (deleted)

This command no longer exists. Work items are synced automatically by the
native Go provider-sync route (`internal/workerservice/provider_sync.go`'s
work-items dataset case, one per provider, dispatched via the river
`sync_provider` queue) and by webhooks — there is no manual per-provider sync
trigger. To force a backfill for a specific sync configuration and window,
use `dho backfill run --config-id <uuid> [--since ...] [--before ...]`,
which dispatches through the same native route. To inspect what the queue is
doing, use `dho workers jobs list --queue sync_provider --kind
<kind>` / `jobs inspect <id>`.

### `sync cicd`

Sync CI/CD pipeline data. Uses `CLICKHOUSE_URI`.

The sync also writes the versioned, provider-neutral CI acceptance projection
used by Ask Dev status checks. GitHub derives required check names only from the
target branch's required-status-check policy; GitLab derives the required
pipeline outcome only from the project's merge policy. A denied, missing, or
unsupported policy is stored as `unknown`, never optional. Required work that
the provider reports as skipped remains skipped even when the enclosing
pipeline is green.

```bash
# GitHub
dho sync cicd --provider github \
  --auth "$GITHUB_TOKEN" \
  --owner org \
  --repo repo

# GitLab
dho sync cicd --provider gitlab \
  --auth "$GITLAB_TOKEN" \
  --gitlab-url "https://gitlab.com" \
  --project-id 123
```

Rows ingested before ClickHouse migration `070_ci_acceptance_checks` remain
explicitly unknown to Ask Dev. Re-run the existing CI sync for only the required
repository and time window to populate them; there is no automatic unbounded
history backfill. Replaying the same range is idempotent. Rolling a producer
back preserves prior projection rows and their freshness timestamps, so stale
rows degrade status instead of silently proving completion.

### `sync deployments`

Sync deployment events. Uses `CLICKHOUSE_URI`.

```bash
dho sync deployments --provider github \
  --auth "$GITHUB_TOKEN" \
  --owner org \
  --repo repo
```

### `sync incidents`

Sync incident data. Uses `CLICKHOUSE_URI`.

```bash
dho sync incidents --provider gitlab \
  --auth "$GITLAB_TOKEN" \
  --gitlab-url "https://gitlab.com" \
  --project-id 123
```

GitLab selects native `issue_type=incident` rows. GitHub is intentionally unsupported:
ordinary GitHub issues, including label-bearing issues, remain work items.

### `sync blame`

Sync git blame data only (line-level authorship). Uses `CLICKHOUSE_URI`.

```bash
dho sync blame --provider local --repo-path /path/to/repo
```

Accepts the same provider, auth, single-repo, batch-mode, and date-range options as [`sync git`](#sync-git). Providers: `local`, `github`, `gitlab`, `synthetic`.

Planner-managed GitHub/GitLab integrations seed the heavy `blame` dataset when
the legacy `git` target is selected. This keeps ownership and bus-factor metrics
reachable from normal code-host onboarding while the per-sync GitHub blame crawl
remains capped (`BLAME_BACKFILL_MAX_FILES=500`) and coverage-aware. Existing dev
or support fixtures created before that seed can enable blame by adding an
`integration_datasets` row for the integration with `dataset_key='blame'`,
`is_enabled=true`, and options mirroring the integration's existing `git` dataset
row (for example `{"legacy_targets":["git"]}`); after the row exists, the admin
dataset endpoint can toggle it like any other dataset.

### `sync security`

Sync security and dependency alerts (Dependabot, code-scanning, advisories, GitLab vulnerability/dependency findings). Uses `CLICKHOUSE_URI`.

```bash
dho sync security --provider github \
  --auth "$GITHUB_TOKEN" --owner org --repo repo
```

Accepts the same provider/auth/batch options as [`sync git`](#sync-git). Providers: `local`, `github`, `gitlab`, `synthetic`.

### `sync tests`

Sync CI test results and coverage (TestOps). Uses `CLICKHOUSE_URI`.

```bash
dho sync tests --provider github \
  --auth "$GITHUB_TOKEN" --owner org --repo repo
```

Accepts the same provider/auth/batch options as [`sync git`](#sync-git). Providers: `local`, `github`, `gitlab`, `synthetic`.

### `sync teams`

Sync team catalogs. ClickHouse is the system of record for teams: `dho sync teams` writes ClickHouse only, tags every team row with `org_id`, and does not write PostgreSQL or call any Postgres-to-ClickHouse bridge. `--provider` is one of `jira`, `github`, `gitlab` or `linear`, and `--org <org-id>` is required. `CLICKHOUSE_URI` (or `--analytics-db`) is required. By default the verb exits 1 when discovery or persistence results in zero teams; use `--allow-empty` only when an empty sync is expected.

```bash
# Atlassian Teams of a Jira organization
dho sync teams --provider jira --org "$ORG_ID"

# From a GitHub org (requires --owner and a token)
dho sync teams --provider github --org "$ORG_ID" \
  --owner my-org \
  --auth "$GITHUB_TOKEN"

# From a GitLab group (fetches group + subgroups)
dho sync teams --provider gitlab --org "$ORG_ID" \
  --owner my-group/path \
  --auth "$GITLAB_TOKEN"

# From a Linear workspace
dho sync teams --provider linear --org "$ORG_ID" \
  --auth "$LINEAR_API_KEY"
```

A Jira **project** is not a team. The automatic team import that runs after a Jira sync (`internal/providersync/jira_team_catalog.go`) writes the Jira `projects` rows and retires the project-as-team rows that earlier versions wrote (see [`providersync retire-jira-project-as-team`](#providersync-retire-jira-project-as-team)). `--provider jira` here syncs the Atlassian Teams: they are the Jira teams.

- **`--provider jira`** syncs the organization's **Atlassian Teams** (structure, members, connected projects; `--structure`, `--members`, `--projects`; with none of the three, all are synced; `--allow-empty`). A team's projects are the Jira projects ("spaces") the team is connected to in Atlassian, one ownership row per link; a team with no member is synced too. A team row has `id` `jira:<team uuid>` and `native_team_key` the team's ARI. This verb writes what it reads and closes nothing: it has no integration census, so it cannot prove that it is the only Jira integration of the organization, and a row it does not hold may be a row of another site (the scope proof, architecture document section 0.4b; the GitHub and GitLab forms of this verb behave the same). Members and project links that a team no longer has are closed by the worker's sync, which has the census. An empty result is refused unless `--allow-empty`. When a team's link read fails, the run still writes the teams, the members and the links it read, and logs a warning (`atlassian team project links incomplete`). A Jira project link that gets no row (no readable project id, or no key) closes no link of its team in that run; the team's other links are written, and the run logs a warning (`atlassian team project links not written`). A gateway answer with a missing list or a missing `pageInfo` is a failed read, not an empty one. Its Atlassian credential (email, api token, tenant URL) is resolved from the org's **stored jira integration** in PostgreSQL (`POSTGRES_URI` or `--db`), the same integration row and credential that work-items sync and the worker's post-sync team auto-import use, decrypted with `SETTINGS_ENCRYPTION_KEY`. The integration's `atlassian_organization_id` config key is an **override only**: when absent, it is derived live from the AGG (Atlassian GraphQL gateway) `tenantContexts(cloudIds: [...])` query using the same stored credential (`internal/atlassianteams.ResolveOrganizationID`). A set value must be UUID- or ARI-shaped (`ari:cloud:platform::org/<uuid>`), validated on save by the admin credentials API (`PATCH /api/v1/admin/credentials/jira/{name}`). `atlassian_cloud_id` is likewise optional and otherwise derived live from the tenant's own site (its `_edge/tenant_info` endpoint). `ATLASSIAN_ORGANIZATION_ID`, `ATLASSIAN_CLOUD_ID`, `ATLASSIAN_EMAIL`, `ATLASSIAN_API_TOKEN` and `ATLASSIAN_JIRA_BASE_URL` (`_FILE` accepted; `JIRA_EMAIL`, `JIRA_API_TOKEN` and `JIRA_BASE_URL` as fallbacks) each override the corresponding stored or resolved value. When `ATLASSIAN_EMAIL`, `ATLASSIAN_API_TOKEN` and `ATLASSIAN_JIRA_BASE_URL` are ALL set, the verb runs fully from the environment with no database at all (an offline or test path only). The same collection also runs automatically as an additional step of the jira team-catalog auto-import, whenever team import is selected (`auto_import_teams`, `auto_import_projects`, `auto_import_members`), so a normal scheduled jira sync produces Atlassian Teams rows on its own. A resolution failure (no organization context, or no permission) degrades non-strict: it logs and keeps the result of the team catalog step (projects and legacy links). See `architecture/team-attribution.md` §0.2a.
- **`--provider github`** `--owner <github-org> [--auth <token>]` (the token else `GITHUB_TOKEN`; a GitHub Enterprise base URL from `GITHUB_URL` or `GITHUB_BASE_URL`) runs the provider's **team catalog**: the producer the worker's post-sync team autoimport runs. It writes the ClickHouse team dimensions the team-attribution contract prescribes (`teams` rows of `provider_access`, `team_memberships`, `team_repo_ownership`; see `architecture/team-attribution.md` §0). A missing owner, a missing token, or an empty result without `--allow-empty` exits 1; a provider or write failure exits 1 with nothing written. A `403` on one team's repositories fails the run with exit 1 and writes nothing. A team with a non-zero `sync_policy` in `team_sync_policies` is left untouched and reported as `teams_skipped_policy`, not as an empty catalog. A team row has `id` `gh:<slug>`, a trimmed `name`, the provider's `description`, `members` as provider-scoped identity facets (`github:<login>` plus the member's public email, lower-cased), a stable `team_uuid` (uuid5 of the team id), `provider` `github`, `native_team_key` (the slug), `repo_patterns` (the team's repositories as `owner/name`), and `manual_members` (an admin override survives). The catalog writes its tables in order and not in one transaction: a write that fails part way leaves the earlier tables written, and the next run finishes them.
- **`--provider gitlab`** `--owner <group-path> [--auth <token>]` (the token else `GITLAB_TOKEN`; the instance URL from `GITLAB_URL`, default `https://gitlab.com`) runs the same team catalog seam for GitLab. The group and its direct subgroups become `teams` rows (`provider_access`, `id` `gl:<full_path>`, `native_team_key` the group's `full_path`, `project_keys` the group's own `path_with_namespace` values). The group's own projects populate `team_project_ownership`, members populate `team_memberships` (identity facets `gitlab:<username>` plus the member's email), and the group's full project tree, including subgroups, populates the native `projects` catalog.
- **`--provider linear`** `[--auth <token>]` (the token else `LINEAR_API_KEY`; `LINEAR_URL` points the verb at a fake API for testing only) needs no `--owner`: an API key scopes the whole Linear workspace, so every team is in scope. Teams become `teams` rows (`provider_access`, `id` `linear:<key>`, `native_team_key` the team's key). Members populate `team_memberships` and the shared `members` dimension (identity facets `linear:<email-or-id>`, lower-cased), and an inactive member is excluded. Linear's own projects populate the native `projects` catalog and `team_project_ownership` when `--projects` is selected. An org-archived Linear team is included, as the workspace returns it. No description is invented when the provider has none.
- **Concurrency (`github`, `gitlab`, `linear`).** The catalog takes the same per-(organization, provider) turn the worker's team catalog takes (a durable lease in PostgreSQL, kind `team_catalog.<provider>`, one holder per organization), so a CLI run and a worker run, or two CLI runs, of one organization and provider take turns instead of stamping the same new membership twice. The turn is taken in the domain database: `--db`, else `POSTGRES_URI`. The run logs `waiting for the team catalog turn` and waits until the holder releases it or the lease expires; `Ctrl-C` ends the wait and nothing is written. A lease the run loses while it lives ends the run before it writes (exit 1). A DSN that cannot be used, or a lease that cannot be taken, exits 1 with `turn_unavailable`; the run never goes on without a turn it was asked to take. With no DSN, or an `--org` that is not a UUID, the run logs `team catalog turn not taken` (reason `no_postgres_dsn` or `org_not_uuid`) and runs without it: a concurrent worker or CLI run of that organization and provider is then not excluded.

---

## Teams Commands

> **Removed:** the `dev-hops teams reconcile` command is **deleted**. It reconciled org-scoped ClickHouse teams back into PostgreSQL `team_mappings` and re-bridged via `bridge_teams_to_clickhouse` — both the Postgres team control plane and the bridge are gone. ClickHouse is now the system of record for teams, written directly by `sync teams` and the admin team surface, so no reconcile step is needed.

---

## Metrics Commands

> ⚠️ **Warning:** Metrics commands run inline and require database connections and configurations that the CLI doesn't enforce at startup. Running them inline can cause silent failures or incomplete computations.
>
> **Interim Workaround:** Prefer the scheduled Go run over an inline invocation; it validates the same inputs before admitting the job. See [Run workers and jobs](../../operate/run/workers-and-jobs.md).

### `metrics daily` / `metrics rebuild` (deleted)

These two `dev-hops` verbs only executed the Go operator verb and were
deleted at spec S2. Run it directly:

```bash
# Single day, every org repository
dho workers metrics daily-start --org <org-uuid> --day 2025-02-01 --reason <code> --correlation-id <id>

# Day range (inclusive)
dho workers metrics daily-start --org <org-uuid> --day 2025-01-26 --to 2025-02-01 --reason <code> --correlation-id <id>

# Scope to specific repositories (repeatable)
dho workers metrics daily-start --org <org-uuid> --day 2025-02-01 --repo-id <uuid> --reason <code> --correlation-id <id>
```

See [`metrics daily-start`](#metrics-daily-start) for the full
contract.

### `metrics dora` / `complexity` / `capacity` / `release-impact` (deleted)

These `dev-hops` verbs only executed the Go operator verb and were deleted at
spec S2. Run it directly, one dispatch per family (and per day for the
day-scoped families):

```bash
dho workers metrics remaining trigger-backstop --family dora --org <org-uuid> \
  --day 2026-08-01 --review-evidence "routine trigger, no automatic run yet today" \
  --reason <code> --correlation-id <id>

dho workers metrics remaining trigger-backstop --family capacity --org <org-uuid> \
  --team <team-uuid> --review-evidence "routine trigger" \
  --reason <code> --correlation-id <id>
```

`--day` defaults to yesterday UTC, targeting today requires `--today`, and
`--review-evidence` is always required. See `metrics remaining
trigger-backstop` below for the full contract.

### `metrics validate-flags`

Run feature-flag pipeline validation checks against recent data. Uses `CLICKHOUSE_URI`.

```bash
dho metrics validate-flags --lookback 30
```

**Options:**
| Option | Description |
|--------|-------------|
| `--lookback N` | Number of days to inspect (default: 30) |
| `--org` | Organization to validate (default: `ORG_ID`, else the empty organization) |

---

## Fixtures Commands

### `fixtures generate`

Load a frozen synthetic world into ClickHouse. Uses `CLICKHOUSE_URI`. `dho fixtures generate` loads a **frozen parameter set**, not a free generator: the worlds were written once into a real ClickHouse at the migration head, dumped table by table, committed (digest-pinned) and embedded in `dho`. The verb loads the one that matches the flags, moved by whole days so that its last generated day is today, and written for the given organization (`--org`, else `ORG_ID`, else the default demo organization; it must be a UUID). `--seed` is required: an unseeded run is not repeatable. A parameter set that was not frozen is refused (exit 3), and the refusal names the ones that were.

```bash
dho fixtures generate \
  --sink "$CLICKHOUSE_URI" \
  --provider synthetic \
  --repo-name acme/live-e2e \
  --repo-count 1 \
  --days 14 \
  --commits-per-day 6 \
  --pr-count 24 \
  --team-count 10 \
  --seed 20260219 \
  --with-metrics \
  --with-work-graph
```

**Options:**
| Option | Default | Description |
|--------|---------|-------------|
| `--sink` | `$CLICKHOUSE_URI` | ClickHouse DSN. A DSN on the HTTP port (8123, or 8443 with TLS) is spoken to over HTTP |
| `--org` | `$ORG_ID`, else the default demo organization | Organization id (a UUID) the rows are written for |
| `--repo-name` | `acme/demo-app` | Base repository name |
| `--repo-count` | `1` | Number of repos |
| `--days` | `30` | Number of days of data |
| `--commits-per-day` | `5` | Average commits per day |
| `--pr-count` | `20` | Total pull requests |
| `--team-count` | `10` | Number of teams |
| `--seed` | required | Seed of the frozen world |
| `--provider` | `synthetic` | Provider label: `synthetic`, `github`, `gitlab`, `jira`, `linear`, `mixed` |
| `--with-metrics` | off | Also the derived metrics |
| `--with-work-graph` | off | Also the work graph |
| `--db-type` | — | Must be `clickhouse` when given |
| `--skip-coherence-validation`, `--allow-mixed-org` | off | Skip the coherence check; allow an organization that holds synced rows |

Frozen parameter sets:

- `--provider synthetic --repo-name acme/live-e2e --repo-count 1 --days 14 --commits-per-day 6 --pr-count 24 --team-count 10 --seed 20260219 --with-metrics --with-work-graph` (the acr end-to-end run).
- `--provider github --repo-name acme/live-e2e --repo-count 1 --days 14 --commits-per-day 6 --pr-count 24 --team-count 10 --seed 20260219` (the live backend end-to-end run).
- `--provider synthetic --repo-name ci-metrics-executed-proof/repo --repo-count 1 --days 7 --commits-per-day 5 --pr-count 20 --team-count 1 --seed 4276` (the metrics executed proof; one team keeps the repository single-owner).
- `--provider mixed --repo-name chaos-fixtures/shared-api --repo-count 18 --days 180 --commits-per-day 0 --pr-count 171 --team-count 8 --seed 9440` (the demo organization: eight teams from GitHub, GitLab, Jira and Linear that own distinct repositories and projects, over the 180 days before the load day, with blocker chains inside teams and between teams, estimates on a share of the items, target dates on the Linear projects, incidents with severities, deployments and CI runs up to the day before the load, reviews, security alerts and issue-to-pull-request links at all three tiers; written by the production sync routes, the work-graph link builders, the repository ownership derivation and the complexity job from made-up provider answers, plus a seeded daily complexity history before the last day, because the world holds one file tree, the last one. The world is frozen relative to an as-of day and the load moves it to the load day, so a load on any day ends on that day. Investment, the daily metrics and the capacity forecast are not in it: run those jobs after the load).

The ClickHouse schema must be at the head first (`dho migrate clickhouse upgrade`). The verb writes **analytics rows only**: it writes no users, organization or license to PostgreSQL, and a `DATABASE_URI`, `POSTGRES_URI` or `DATABASE_URL` in the environment is refused (exit 3) so that a missing account is never silent. Create the first user and organization with the [admin verbs](#admin-commands). `--overwrite-real-users` is not accepted. The mixed-organization guard is kept: an organization that holds synced `github`, `gitlab`, `jira`, `linear` or `bitbucket` rows is refused unless `--allow-mixed-org`. Running the verb twice for the same organization inserts the rows twice, so use a fresh organization or database per run. Before any row is written, the verb checks the embedded world's content digest and the destination server's timezone (it must be UTC, as the world was captured); a table missing partway through the frozen order is also caught before any row is written. A JSON summary (`org_id`, `params`, `rows` per table) goes to stdout.

`--backstop-database <postgres dsn>` (opt-in, never read from the environment) also starts the recommendations backstop for the organization after the load: all teams, window 14, the run the nightly `recommendations_daily_fanout` and `metrics remaining trigger-backstop --family recommendations --all-teams --window 14` start. A worker computes it, so the organization has `recommendations_daily` rows once the worker has run. A repeat load the same day starts no second run. The summary gains `recommendations_backstop` (`day`, `run_id`, `status`).

Every fixture run also seeds synthetic security alert rows into
`security_alerts` for each generated repo. These rows include Dependabot,
code-scanning, advisory, GitLab vulnerability, and GitLab dependency-style
sources so the security GraphQL resolvers and UI have demo data without a
separate flag. Verify them with:

```sql
SELECT count(), countDistinct(severity) FROM security_alerts;
```

When `--with-metrics` is enabled against ClickHouse, AI workflow intelligence
tables are also seeded: `ai_attribution`, `ai_workflow_runs`,
`ai_workflow_artifact_edges`, and `ai_workflow_issue_edges`. The daily metrics
job then computes `ai_impact_metrics_daily`, `ai_governance_coverage_daily`,
and `ai_policy_events` from those source rows.

`--with-metrics` also writes the Cockpit/Govern risk inputs used by Compounding
Risk and TestOps Delivery Risk: `repo_complexity_daily`, `repo_metrics_daily`,
`compounding_risk_daily`, `testops_pipeline_metrics_daily`,
`testops_test_metrics_daily`, and `testops_coverage_metrics_daily`. A base
fixture run without this flag is suitable for raw-ingest checks, but those risk
surfaces should be expected to report missing inputs until metrics are computed.

### `fixtures product-telemetry`

Seed `product_telemetry_events` across one or more orgs so the platform-admin dashboard and per-org product views have data locally. Uses `CLICKHOUSE_URI`, and reads org IDs from PostgreSQL when `--org` is not supplied.

```bash
# Seed the first 3 orgs from Postgres, 30 days each
dho fixtures product-telemetry --orgs 3 --days 30

# Seed explicit orgs (repeatable --org)
dho fixtures product-telemetry \
  --org 550e8400-e29b-41d4-a716-446655440000 \
  --days 60 --sessions-per-day 50 --seed 42
```

**Options:**
| Option | Default | Description |
|--------|---------|-------------|
| `--orgs` | `5` | Number of orgs to seed when `--org` is not provided (first N from Postgres `organizations`; falls back to synthetic UUIDs) |
| `--org` | — | Explicit org id to seed (repeatable; overrides `--orgs`) |
| `--days` | `30` | Days of data per org (capped at the table's TTL horizon minus its safety margin: values above 149 seed 149) |
| `--sessions-per-day` | `50` | Average synthetic sessions per day per org |
| `--seed` | none | Deterministic seed (mixed with org_id) for repeatable runs; it must be an integer that fits 64 bits |

It reads `CLICKHOUSE_URI` and, without `--org`, the first `--orgs` rows of `organizations` through `POSTGRES_URI` (or the `DEV_HEALTH_PG_DOMAIN_*` component form). When PostgreSQL cannot be read, it falls back to the synthetic ids `uuid5(NAMESPACE_URL, "seed-org-<i>")` with a warning. A JSON summary (`orgs`, `rows` per org, `total`) goes to stdout, and the log lines are JSON on stderr. A positional argument is a usage error (exit 2).

---

## Admin Commands

User and organization management commands. The `admin users`, `admin orgs` and `admin billing` verbs (and `billing reconcile`) use the first PostgreSQL database that is set: `MIGRATION_DATABASE_URI`, then `API_DATABASE_URI`, then `POSTGRES_URI`. Where `API_DATABASE_URI` is configured, a `MIGRATION_*` setting beside it is refused by name and no database is dialed. On Kubernetes, run them in the go-api pod (`kubectl exec -i deploy/<release>-go-api -- dho admin users create ...`): it has `API_DATABASE_URI`, the role the admin API writes users and organizations with. A worker pod has only `POSTGRES_URI`, the domain role, which cannot write users. The other `admin` verbs use `MIGRATION_DATABASE_URI`, else `POSTGRES_URI`. While auth-service owns users (`AUTH_USERS_OWNED=true`), `admin users create` refuses: use `dho auth users-create`.

> **Important:** Users must belong to an organization to log in. Always create an organization after creating a user.

### Create the first admin

A stack on empty volumes has no user. auth-service owns users, so create the first user with `dho auth users-create`, then its organization with `dho admin orgs create`. On the Compose stack, run them in the `migrate` service: its image is `dho`, so the arguments after the service name are the `dho` arguments, and it has the logins these verbs use. Read the password from standard input (the first line of a file here), never from an argument:

```bash
docker compose run --rm --no-deps -T migrate auth users-create \
  --email admin@example.com --full-name "Admin User" --password-stdin < password.txt
docker compose run --rm --no-deps -T migrate admin orgs create \
  --name "My Organization" --owner-email admin@example.com
```

`dho auth users-create` writes the principal, the verified local login and the `public.users` row in one commit, and prints `user_created principal=<id>`. It gives no organization, no membership and no platform role. Users are always owned: an `AUTH_USERS_OWNED` value other than `true` (unset and empty too) is ignored with one WARN line that names the switch, its `value_class` and the value length (never the value) (WARN only: the verb has no metrics provider, so no counter ticks); the verb never stops on it, a value that is not a bool included. It refuses `--superuser` before it writes anything, and names the next step: with no active platform administrator, `auth-migrate platform-role-bootstrap -principal <id> -confirm` after a plain create; with one, `dho auth platform-role-grant`. While `AUTH_PLATFORM_ROLES_OWNED` is off (unset, empty or `false`; any other value reads as on, with one WARN line), `public.users.is_superuser` is the authority and the auth runtime role cannot write it, so the refusal names the owner (migration) login step of the [platform roles runbook](../../operate/runbooks/auth-platform-roles-flip-and-rollback.md).

auth-service always owns users, whatever `AUTH_USERS_OWNED` holds (the `dho admin` verbs do not read it): `dho admin users create` and `dho admin users delete` always refuse, and `create` names `dho auth users-create`; `dho admin users update` refuses a change to a user column (profile, password, active, verified, superuser) and runs only a membership change. On Kubernetes, `dho auth users-create` needs the auth runtime login (`AUTH_DATABASE_URI`), which the go-api pod does not have. Running it there is a later step (pm), not a recipe here. Remove the password file afterwards.

### `auth users-create`

Create a verified local user in the auth schema, which owns users. It connects with the auth runtime login (`AUTH_DATABASE_URI` or `AUTH_DATABASE_URI_FILE`, and `AUTH_DATABASE_SCHEMA`).

```bash
dho auth users-create --email admin@example.com --full-name "Admin User" --password-stdin < password.txt
```

| Option | Description |
|--------|-------------|
| `--email` | Login email (required) |
| `--full-name` | Display name |
| `--password-stdin` | Read the password from the first line of standard input (required; there is no password argument and no password variable) |
| `--superuser` | Always refused, before any write, with the next step named (see above) |

Exit 3 (refused) with nothing written: the password fails the shared policy, the email exists, or `--superuser` was given.

### `auth users-backfill` (the seed tool)

Create the auth users that `public.users` holds and the auth schema does not. It never changes an existing auth user, so it is safe to run while auth-service owns users; then it carries the OAuth-SSO row keys of those users. It is idempotent and prints counts only. It connects with the auth runtime login (`AUTH_DATABASE_URI` or `AUTH_DATABASE_URI_FILE`, and `AUTH_DATABASE_SCHEMA`). Compose's `auth-users-backfill` one-shot and the CI venues run it.

```bash
dho auth users-backfill -insert-only
```

| Option | Description |
|--------|-------------|
| `-dry-run` | Read and report; write nothing |
| `-batch` | Users read per page, 1 to 10000 (default 500) |
| `-insert-only` | Accepted. The seed tool is always insert-only: the full copy from `public.users` is removed |

`AUTH_USERS_OWNED` is read as for `auth users-create`: a value other than `true` is one WARN line (any value, a value that is not a bool included) and the verb goes on. Exit 1 only when a user is skipped or a page fails.

### `auth orgs-backfill` (removed)

The copy of `public.organizations` and `public.memberships` into the auth schema is removed. Users are owned, and auth-service writes organizations and memberships to both schemas. The verb stays only because the chart's `authService.backfill.verb` list still names it: it connects to nothing and exits 3 with one line that names the way, `dho auth orgs-reconcile`, which compares the two copies.

### `admin users create`

Create a new user. auth-service owns users, so this verb always refuses after its flags are read (exit 3). The refusal names the way to create the user: `dho auth users-create --email <email> --password-stdin`, or `POST /api/v1/admin/users` on go-api.

```bash
dho admin users create \
  --email admin@example.com \
  --password-stdin \
  --full-name "Admin User" \
  --superuser < password.txt
```

**Options:**
| Option | Description |
|--------|-------------|
| `--email` | User email (required) |
| `--password` | Password, at least 12 chars with a letter and a digit, not a common password, at most 72 bytes. It shows in the process list: prefer `--password-stdin` |
| `--password-stdin` | Read the password from the first line of standard input. One of `--password` and `--password-stdin` is required |
| `--username` | Optional username |
| `--full-name` | User's full name |
| `--superuser` | Grant superuser privileges |

### `admin orgs create`

Create a new organization.

```bash
dho admin orgs create \
  --name "My Organization" \
  --owner-email admin@example.com \
  --tier community
```

**Options:**
| Option | Description |
|--------|-------------|
| `--name` | Organization name (required) |
| `--slug` | URL-safe slug (auto-generated if omitted) |
| `--description` | Organization description |
| `--tier` | Subscription tier (default: `community`) |
| `--owner-email` | Email of initial owner |
| `--id` | Organization id (a uuid; generated when omitted) |

With `--id` the verb refuses, before it writes anything and with exit 1: a malformed id (`Invalid organization id`), an id that already has an organization (`Organization id already exists`), an id that has a row in `org_deletion_records` (`Organization id was deleted before and cannot be reused`: a deleted organization can still hold analytics rows), and an explicit `--slug` that is taken (`Organization slug already exists`; without `--id` a taken slug gets a random suffix). It still refuses while `AUTH_PROXY_ORG_PROVISIONING` is on.

### `admin users list`

List users (`--limit`, default 100; `--include-inactive`).

```bash
dho admin users list --limit 50
```

### `admin orgs list`

List organizations (`--limit`, default 100; `--include-inactive`).

```bash
dho admin orgs list --include-inactive
```

### `admin users update`

Update an existing user (identified by `--id`, `--email`, or `--username`) and optionally manage org memberships. auth-service owns users, so a change to a user column (profile, password, active, verified, superuser) refuses with exit 3 before any database work and names `PATCH /api/v1/admin/users/{user_id}` and `POST /api/v1/admin/users/{user_id}/password` on go-api; only the membership flags (`--org`, `--role`, `--remove-from-org`, `--actor`) run.

```bash
dho admin users update \
  --email user@example.com \
  --full-name "New Name" \
  --no-active

# Add to an org with a role
dho admin users update \
  --email user@example.com --org my-org --role admin
```

**Options:**
| Option | Description |
|--------|-------------|
| `--id` / `--email` / `--username` | Identify the user to update |
| `--new-email` / `--new-username` | Change email/username (empty string clears username) |
| `--full-name` | Set the user's full name |
| `--password` / `--password-stdin` | Set a new password (at least 12 chars with a letter and a digit, not a common password, at most 72 bytes; revokes existing sessions) |
| `--verified` / `--no-verified` | Set verified status |
| `--superuser` / `--no-superuser` | Set superuser status |
| `--active` / `--no-active` | Set active status |
| `--org` | Org slug or ID: add the user or update their role |
| `--role` | Membership role with `--org`: `owner`, `admin`, `member`, `viewer` |
| `--remove-from-org` | Org slug or ID: remove the user's membership |
| `--actor` | Id or email of the user that acts for `--org` or `--remove-from-org` (required with them): an active owner or admin of the org, or a superuser |

A membership change (`--org`, `--role`, `--remove-from-org`) is sent to the authentication service's membership routes, which write `public.memberships` and the auth copy and record the audit event in one commit. It needs `AUTH_PROXY_URL` and the admin API's own workload token inputs (`AUTH_WORKLOAD_SUBJECT_FILE` or `AUTH_WORKLOAD_BOOTSTRAP_FILE`, and `AUTH_WORKLOAD_ISSUER`; run the verb in a workload that holds them, such as the go-api pod). The `svc_authsess_` credential is retired on these routes. It does this whether or not `AUTH_PROXY_ORG_PROVISIONING` is on; the CLI writes no membership row itself. Without those variables or without `--actor` it refuses and writes nothing. One call makes one membership change (`--org` with `--remove-from-org` is a usage error, exit 2). The membership change is sent first; a refusal leaves the profile and password changes of the call unrun. If one of those then fails, the membership change stays.

### `admin users delete`

auth-service owns users, so this verb always refuses after its flags are read (exit 3) and names the admin API route: `DELETE /api/v1/admin/users/{user_id}` on go-api (`?force=true` for a permanent delete), which forwards the delete to auth-service. The rest of this section describes the delete the API forwards.

Delete a user (identified by `--id`, `--email`, or `--username`). The default is a **soft delete**: the user row and its profile stay, `is_active` becomes false (no login), access tokens stop working (`token_version` goes up), refresh tokens are revoked and password-reset and email-verification tokens are removed. `--force` is a **permanent delete**: the user row and every personal field are removed, together with the rows that belong to the user (memberships, tokens, Ask Dev conversations). The billing-audit log, the refund history, the impersonation sessions and the audit log are **kept**, with the user reference set to null (financial and security records that a legal or accounting duty keeps; GDPR Art. 17(3)(b), CCPA). The audit, impersonation, billing-audit and refund records keep their stored text verbatim after a delete (an enterprise audit feature); only the user reference is nulled, and rows that merely describe the deleted user (an admin's audit entry about them) are left as they are.

If a row that references the user cannot be kept with a null reference (its column is NOT NULL), `--force` fails with an error that names the table and column, nothing is changed, and the user stays. The API's `DELETE /api/v1/admin/users/{user_id}` does the same: soft by default, `?force=true` for the permanent delete (`{"deleted": true}` in both cases). go-api's answer carries no row count: the authentication service's force answer (`nulled_by_erase`) and its log line (`rows_nulled_by_erase`) count the rows the erase set to NULL, see [the auth configuration reference](../auth/configuration.md#user-admin-routes).

```bash
# Report what would happen (exit 1, nothing changed)
dho admin users delete --email user@example.com

# Soft delete
dho admin users delete --email user@example.com --yes

# Permanent delete
dho admin users delete --email user@example.com --force --yes
```

**Options:**
| Option | Description |
|--------|-------------|
| `--id` / `--email` / `--username` | Identify the user to delete |
| `--force` | Delete the user permanently instead of the default soft delete |
| `--yes` | Confirm. Without it the user and the memberships are printed with what would happen, and nothing is changed (exit 1) |

A soft delete ends every credential (access tokens through `token_version`, refresh tokens, password-reset and email-verification tokens) on every call, so it can be repeated; for a user that is already inactive with no token left it prints `User already inactive: ...` and the API answers 404. On success the verb prints `Soft-deleted user: <email> (id: <id>)...` or `Permanently deleted user: <email> (id: <id>)` (followed by one line per table whose rows were kept with a null user). It logs on stderr: `admin: user soft-deleted` or `admin: user permanently deleted` (user id, mode, rows kept) and `admin: user delete by the operator CLI`. An unknown user, a missing identifier and a malformed id print `Error: ...` and exit 1.

### `admin orgs delete`

Delete an organization and all of its scoped data.

```bash
# Preview the deletion plan
dho admin orgs delete --org-id <uuid> --dry-run

# Delete
dho admin orgs delete --org-id <uuid>
```

**Options:**
| Option | Description |
|--------|-------------|
| `--org-id` | Organization ID (required) |
| `--dry-run` | Return the deletion plan without deleting data |
| `--analytics-db` | ClickHouse URI (default: `CLICKHOUSE_URI`) |
| `--actor` | Id or email of an active superuser that acts for the delete (required without `--dry-run`) |

A real delete first denies the organization in the authentication service (the deprovision route, as the API route does), so it needs `AUTH_PROXY_URL` and the workload token inputs (`AUTH_WORKLOAD_SUBJECT_FILE` or `AUTH_WORKLOAD_BOOTSTRAP_FILE`, and `AUTH_WORKLOAD_ISSUER`), and refuses without them or without `--actor`; `--dry-run` needs neither.

A real delete then sets the organization inactive and revokes every acr credential of the organization, before anything is counted or purged, when the acr revoke client is configured (`ACR_REVOKE_URL`, `ACR_REVOKE_TOKEN_URL`, `ACR_REVOKE_SUBJECT_FILE`, read as go-api reads them: run the verb in the go-api pod); the acr actor is `operator`. If acr does not revoke them, the verb prints `Error: The acr credentials of this organization were not revoked; the organization is now disabled; run the delete again. Nothing was deleted.` and exits 1 (with `were not all revoked: more remains;` when more than 32 000 credentials are left; when the disable itself fails: `Error: The organization could not be disabled; it is unchanged and its acr credentials were not revoked; run the delete again. Nothing was deleted.`). Without the client the delete goes on and logs `admin: org acr credential revoke not configured; acr refuses the credentials at use`; a partial set, or any of them present but blank, is a configuration error. The API route answers the same text with 503.

The deletion needs ClickHouse, also for `--dry-run`. Before anything is counted, revoked or deleted, the ClickHouse login must connect and hold `SELECT` and `ALTER DELETE` on its whole database (its own grants or its roles'), and the database must have tables with an `org_id` column. If not, the verb prints `Error: ClickHouse is not configured, not reachable or not permitted to purge; organization deletion refused. Nothing was deleted.` and exits 1. If the ClickHouse purge fails after the PostgreSQL rows are deleted, it prints `Error: Organization Postgres data was deleted, but the ClickHouse purge did not complete. Run the delete again.` and exits 1; running it again purges the organization's ClickHouse rows by id. If a pending PagerDuty revocation of the organization is being sent by the revocation worker at that moment, nothing is purged: the verb prints `Error: A PagerDuty revocation of this organization is being sent; run the delete again. Nothing was deleted.` and exits 1, and running it again completes the delete (the revocation is sent once). The API route `DELETE /api/v1/admin/orgs/{org_id}` answers 503 and 500 for the first two cases and 503 for the third. The verb logs `admin: org deletion refused` (with a `reason`), `admin: org deletion clickhouse purge incomplete` or `admin: org deletion done` on stderr. At start, go-api runs the same ClickHouse check once without failing its start and logs one line: `orgdelete_clickhouse_preflight=ok`, or `orgdelete_clickhouse_preflight=refused` with the `reason`.

A real delete that removes the organization row leaves a durable record in the PostgreSQL table `org_deletion_records`, which the purge does not touch: one `postgres_purged` row written in the purge's own transaction (if it cannot be written, nothing is deleted), then one `clickhouse_purged` or `clickhouse_incomplete` row after the ClickHouse purge. A repeat after an incomplete ClickHouse purge adds only the ClickHouse row, under the run id of that earlier delete; a repeat of a complete delete, or a delete of an id with no organization row, writes none. A row holds the organization id, the time, the source (`route` or `cli`), the acting user id (the `--actor` for the verb) and the deleted row counts, and no name, slug or e-mail. A dry run or a refused delete writes none. If the ClickHouse row cannot be written, the delete answers as before and logs `admin: org deletion record of the clickhouse purge not written`. No route or verb reads the table.

### `admin licenses`

Offline license key management (Ed25519-signed). `create` uses PostgreSQL.

```bash
# Generate a signing key pair
dho admin licenses keygen

# Create a signed license key
dho admin licenses create \
  --org-id <uuid> --tier enterprise --duration-days 365 \
  --org-name "Acme" --contact-email billing@acme.com
```

| Subcommand | Description |
|------------|-------------|
| `keygen` | Generate an Ed25519 key pair for license signing |
| `create` | Create a signed license key (`--org-id`, `--tier {community,team,enterprise}`, `--duration-days` (default 365), `--org-name`, `--contact-email`) |

### `admin features`

Feature flag management.

```bash
dho admin features seed
```

| Subcommand | Description |
|------------|-------------|
| `seed` | Seed standard feature flags into the database |

### `admin billing`

Billing plan management and Stripe synchronization.

```bash
dho admin billing seed
dho admin billing list
dho admin billing pull-stripe --dry-run
dho admin billing sync-stripe
```

| Subcommand | Description |
|------------|-------------|
| `seed` | Seed standard billing plans (Community, Team, Enterprise) with prices |
| `list` | List all billing plans with prices and Stripe sync status |
| `pull-stripe` | Pull billing plans from Stripe into the database (`--dry-run` to preview) |
| `sync-stripe` | Push unsynced billing plans to Stripe |

### `admin bundles`

Feature bundle management (groups of feature keys mapped to plans/orgs).

```bash
dho admin bundles create \
  --key pro --name "Pro" --features "metrics,investment,reports"
dho admin bundles list
dho admin bundles assign-plan --bundle-key pro --plan-key team
dho admin bundles assign-org --org-id <uuid> --feature-key reports
```

| Subcommand | Description |
|------------|-------------|
| `create` | Create a bundle (`--key`, `--name`, `--features` comma-separated, `--description`) |
| `list` | List all bundles with features and plan assignments |
| `assign-plan` | Assign a bundle to a billing plan (`--bundle-key`, `--plan-key`) |
| `assign-org` | Grant an org a feature override (`--org-id`, `--feature-key`, `--reason`, `--expires-days`); same grant as `org entitlements grant` |

### `admin org entitlements`

List, grant and revoke the feature overrides (entitlements) of one organization. The verbs and the superuser admin API call the same code (`internal/entitlements`). They read the database from `MIGRATION_DATABASE_URI`, else `POSTGRES_URI`.

```bash
dho admin org entitlements list --org-id <uuid>
dho admin org entitlements grant --org-id <uuid> --feature-key reports --reason "support ticket" --expires-at 2026-12-31T00:00:00Z
dho admin org entitlements revoke --org-id <uuid> --feature-key reports
```

| Subcommand | Description |
|------------|-------------|
| `list` | One JSON line per override: `action`, `org_id`, `feature_key`, `is_enabled`, `expires_at`, `reason` |
| `grant` | Grant a feature (`--org-id`, `--feature-key`, `--reason`, `--expires-at` RFC 3339). One JSON line with `action` `grant`. A second grant of the same feature fails (`Error:` line, exit 1) |
| `revoke` | Delete the org's override of a feature (`--org-id`, `--feature-key`). One JSON line with `result` `removed` or `not_present`; both exit 0, so a repeat is safe. Only the named org is touched |

### `admin llm-settings`

Read and change the LLM settings of an organization (`get`, `set`, `delete`). Run `dho admin llm-settings <verb> --help` for the flags.

### `admin sync-configs artifact-excludes`

Set, clear and show the CI artifact name prefixes that the GitHub tests sync skips (`ci_artifact_exclude_prefixes`). The list applies to every sync config of this integration: it is stored once, in the integration's config, which every sync unit of the integration reads, and every sync configuration of the integration shows it in `sync_options` (GET, list and the PATCH answer). A write replaces the whole list (the last writer wins); `--clear` or an empty list removes it for every sync config of the integration. The verbs and `PATCH /api/v1/admin/sync-configs/{config_id}` validate and write with the same code (`internal/artifactexclude`); `PATCH /api/v1/admin/integrations/{integration_id}` keeps the list when its new config does not carry the key. A skipped artifact is never downloaded and takes no per-run artifact slot. The verbs read the database from `MIGRATION_DATABASE_URI`, else `POSTGRES_URI`.

```bash
dho admin sync-configs artifact-excludes set --config-id <uuid> --prefix ci-images- --prefix ci-timings- --reason "ci artifacts that hold no report"
dho admin sync-configs artifact-excludes set --config-id <uuid> --prefix ci-images- --reason "check first" --dry-run
dho admin sync-configs artifact-excludes set --config-id <uuid> --clear --reason "the CI no longer uploads them"
dho admin sync-configs artifact-excludes show --config-id <uuid>
```

| Subcommand | Description |
|------------|-------------|
| `set` | Replace the integration's list with the `--prefix` list (repeat the flag) or remove it (`--clear`); `--reason` is required and printed with the result. One JSON line: `action`, `config_id_prefix`, `org_id_prefix`, `integration_id_prefix` (8 characters each), `prefix_count`, `sync_options_changed`, `integration_config_changed`, `dry_run`, `reason`. `--dry-run` validates and reports, then rolls back |
| `show` | One JSON line: the id prefixes, `integration_config_prefixes` (the list, or null) and `sync_options_prefixes` (a copy left in the configuration's own options by an earlier write, normally null) |

Rules for the list (the API answers 422 with the field and the entry index; the verb prints `invalid_value`): a GitHub configuration only, 1 to 16 entries, each 1 to 100 characters from `A-Z a-z 0-9 . _ -`, no entry repeated (case-insensitive). A name matches an entry when it starts with it, case-insensitively. Unlike the PATCH, the verb does not refresh the GitHub work-item options from its environment: it changes only the list.

---

## Backfill Commands

### `backfill run`

> **Warning:** the `backfill run` verb starts a run through the scheduler. Only a planner-managed configuration, or one pinned to a single source, can be started this way.
>
> **API alternative:** trigger the backfill via `POST /api/v1/admin/sync-configs/{config_id}/backfill`. The API plans a backfill-mode `SyncRun` and commits the same durable reference-discovery wakeup used by full and continuation syncs.

Start a historical data backfill for a sync configuration over a window of whole days. Data is synced in chunked 7-day windows. The verb validates the configuration, writes one scheduled occurrence and its backfill trigger, and the scheduler plans and dispatches the run. It waits for the plan (30 seconds by default), or prints the occurrence id at once with `--no-wait`. Connects with `COORDINATOR_DATABASE_URI` (or the `DEV_HEALTH_PG_COORDINATOR_*` component form) when set, because `scheduled_sync_occurrences` is written only by the coordinator role; otherwise `MIGRATION_DATABASE_URI` (or the `DEV_HEALTH_PG_*` component form), then `POSTGRES_URI`. The domain role that `POSTGRES_URI` usually names has no grant on that table.

```bash
dho backfill run \
  --config-id "550e8400-e29b-41d4-a716-446655440000" \
  --since 2024-01-01 \
  --before 2024-03-01
```

**Which datasets run.** For a configuration that covers a whole integration, the backfill names the datasets that are enabled for that integration (its dataset rows), not the configuration's `sync_targets` list. A dataset that is off, or that has no row, is not backfilled and is not switched on, unless `--dataset-keys` names a key with no row (see below). When the integration has no enabled dataset and no `--dataset-keys` is given, the verb refuses the run (exit code 3) and writes nothing; enable a dataset in the connection's synchronization settings first. A configuration pinned to a single source still names the datasets its own `sync_targets` select, and so does a PagerDuty configuration (the platform manages the PagerDuty datasets as one set, so its list must be exactly `operational`).

**Scoping a run.** A run plans units = selected sources x planned datasets x 7-day chunks of the window; a GitHub source plans about ten units per chunk with every dataset on, because the pull-request, test and work-item families fold into one unit each. For example, 33 sources over thirty days (five chunks) plan about 1650 units, while the same sources limited to `--dataset-keys prs,commits` plan about 2 units per source per chunk, and a three-month window (thirteen chunks) fits. A plan has no unit cap by default; an operator can opt in with `SYNC_RUN_MAX_UNITS` (a positive number), and a plan over that value is quarantined with `invalid_plan`. The org's `max_sync_units` tier limit is not read. `--source-ids` and `--dataset-keys` limit the run to part of the configuration. Each takes a comma list and may be repeated; an empty item is an argument error. Every source id must be an enabled source of the configuration's integration that the configuration selects (an enabled source the configuration does not select is refused: its scheduled runs never plan it). Every dataset key must be one the run could already name (see above): a key the provider does not have is unknown, a key the integration has no row for runs once and writes no row (the schedule does not change), and a key whose row is off is refused, because a backfill never switches a dataset on (PagerDuty is the exception: its plan re-enables the operational rows first, so an off operational row still runs). A refused value is named in the error, the verb exits with code 3 and nothing is written. The values are written to the same `source_ids` and `dataset_keys` columns of the trigger that the admin Backfill wizard writes, in the enabled-source order and the provider's dataset order. Without the flags the run covers the sources a scheduled run of the configuration plans, the ones selected for it in Sync admin (for one window a backfill covers the hourly run's scope; before, it covered every enabled source of the integration, selected or not), and every enabled dataset. A configuration pinned to a single source accepts only that source, and only while the source is enabled; its dataset keys must be keys its own `sync_targets` select, and a key whose row is off is refused (a key outside its `sync_targets` is refused even when it has no row; a pinned configuration with no `sync_targets` follows the integration's rows, as above).

```bash
dho backfill run \
  --config-id "550e8400-e29b-41d4-a716-446655440000" \
  --since 2024-01-01 --before 2024-03-01 \
  --source-ids "0d5c0d1e-2f1b-4f55-9d0e-6a3f2c1b7a10,5b6a43a4-86a0-4a2e-8f3f-9c7e1d2b3c41" \
  --dataset-keys commits,files
```

**Options:**

| Option | Description |
|--------|-------------|
| `--config-id` | Sync configuration UUID (required) |
| `--source-ids` | Limit the run to these enabled sources (comma list; repeatable) |
| `--dataset-keys` | Limit the run to these datasets (comma list; repeatable) |
| `--since` | Start date (ISO `YYYY-MM-DD`). Mutually exclusive with `--backfill` |
| `--before` | End date (exclusive, default: today). The window ends the day before |
| `--backfill N` | Backfill N days ending before `--before` (default 1). Mutually exclusive with `--since` |
| `--org` | Organization UUID |
| `--no-wait` | Print the occurrence id at once instead of waiting for the plan |
| `--wait-seconds N` | Seconds to wait for the plan |

Backfill depth is limited by organization tier:

| Tier | Max Backfill Depth |
|------|-------------------|
| Community | 30 days |
| Team | 90 days |
| Enterprise | Unlimited |

> **Important:** Backfill never updates SyncWatermarks. Incremental sync state is preserved.

## API Server

### `api`

Run the Dev Health Ops API server (Go), which serves REST for `dev-health-web`. GraphQL is served by the read-only query plane (`dho query-api`); on the local Compose stack a router on port 8000 sends each request to the right one. The verb is a long-running service: it is configured flag-first, every flag also has an environment variable, and a flag wins over the environment. An unknown flag is rejected at startup.

```bash
dho api --api-addr :8000
dho api --help
```

**Options (the main ones; `dho api --help` lists all):**
| Option | Environment | Description |
|--------|-------------|-------------|
| `--api-addr` | `DEV_HEALTH_API_ADDR` | `host:port` of the api HTTP server (default `:8000`) |
| `--http-addr` | `DEV_HEALTH_HTTP_ADDR` | `host:port` of the operator HTTP server: `/healthz`, `/readyz`, `/metrics` (default `:8080`); it must differ from `--api-addr` |
| `--log-level` | `DEV_HEALTH_LOG_LEVEL` | `debug`, `info`, `warn`, `error` or `critical` (default `info`) |
| `--cors-allowed-origins` | `CORS_ALLOWED_ORIGINS` | Comma-separated CORS allow-list (default `http://localhost:3000`) |

The api has no auto-reload, and it does not serve an OpenAPI or `/docs` page.

---

## Workers

**Celery is retired: zero Python celery services run
in prod since the 2026-08-19 stop.** `workers start-worker`/`workers
start-scheduler` (which booted a real `celery worker`/`celery beat` process)
were deleted along with it, and `workers inspect` (a Celery control-plane
reader) went with the Celery app. Go owns every periodic
maintenance cadence; see [Run workers and jobs](../../operate/run/workers-and-jobs.md)
for the Go worker/scheduler/reconciler/stream-runner processes.

### Worker operator CLI

`dho workers` is the Go operator CLI. Read this before the verb reference
below — its requirements are not discoverable from the verbs themselves.

**No token.** `dho workers` takes no operator token. Whoever can run it in a
worker pod with that pod's database DSNs is the operator. Every mutation
still requires `--reason` and `--correlation-id`, and it writes an audit
row (principal `operator/dho-workers`). Name yourself in those two flags:
they and the cluster's exec audit log are the record of who acted.

**Every write verb is audited first.** That covers the job, queue and route
verbs, and also the verbs that write outside the operator service:
`metrics daily-start`, `daily-redrive`, `daily-finalize`, `finalize-redrive`,
`partition-recompute`, `execution-repair`, `metrics remaining start`,
`trigger-backstop` and `redrive`, `workgraph trigger` and `repair`,
`investment trigger`, `external-recompute replay`, every `providersync retire-*`
verb, `sync-dispatch-outbox close-backlog` and `sync-runs cancel`. Each one writes its
`worker_operator_audits` row before it writes anything else, and completes it
`succeeded` or `failed`. If the row cannot be written, the command stops with
`audit_unavailable` and changes nothing. `--dry-run` writes nothing, so it
needs neither flag and writes no row. `--review-evidence` keeps its own
meaning; it is not the reason code.

**Flags must precede the positional argument.** Go's `flag` package stops
parsing at the first positional, so an id-first invocation fails with a generic
`invalid_request` that names neither the cause nor the fix:

```bash
dho workers jobs retry 9457 --reason r --correlation-id c   # invalid_request
dho workers jobs retry --reason r --correlation-id c 9457   # parses
```

**`COORDINATOR_DATABASE_URI` is required, and not every image carries it.**
The route controllers and the audit table run on the coordinator pool, so
without that DSN the CLI is entirely non-functional and returns
`configuration_error`. A `dho workers` invocation needs
all three database URIs — `POSTGRES_URI`, `WORKER_DATABASE_URI`, and
`COORDINATOR_DATABASE_URI` — plus the session-safe mode settings. The
`go-reconciler` and `go-scheduler` containers carry the coordinator DSN. In the
Helm chart only the `reconciler` and `scheduler` worker groups get it
(`go-workers.yaml`), so there `go-worker-heavy` does not, and reaching for the
nearest worker container returns `configuration_error` with no hint that a
different container would work. The local Compose stack differs: it gives the
worker services the four `DEV_HEALTH_PG_COORDINATOR_*` settings in the shared
base (`compose.yml`), and the three stream services take them back to empty.

!!! warning "`jobs retry` and `jobs cancel` cannot succeed in Phase 1"
    Both verbs are advertised and both are refused unconditionally. The Phase-1
    domain guard returns an unsupported-precondition error from every branch,
    ignores the requested action, and inspects no domain state, so no amount of
    configuration makes either verb work. The refusal is deliberate: the frozen
    contracts name domain links that have no authoritative semantic table yet.
    Treat them as unavailable. There is currently no
    generic supported path to re-drive a stranded job by hand — `metrics
    daily-redrive` below is a narrow, daily-metrics-specific exception, not a
    counterexample to this warning.

### `dho workers metrics`

#### `metrics daily-start`

Dispatch a daily-metrics run for one (organization, day-range[, repository
set]) through the same `StartRunTx` coordinator transaction the post-sync
and fixed-schedule fanout paths use. It replaced the deleted
`dev-hops metrics daily`/`rebuild` verbs: the worker
decides the native/bridge split per family exactly as it does for any other
trigger source, so there is no separate, unguarded Python write path. Not
restricted to historical days (unlike `metrics remaining start` below) --
`--to` may be today.

**Coverage check (codex adversarial review round 2, P1):** a deferred-discovery
request (no `--repo-id`) is refused with `already_covered` if the same
(org, day) already has a succeeded run from the nightly fixed schedule or a
post-sync re-drive (a manual run never counts as covering). This prevents duplicate-writing every native daily
family (`file_hotspots` included) for a day that already computed. A retried
CLI invocation for the identical logical request is unaffected (it reuses the
same deterministic generation and lands on the ordinary idempotency path, not
the coverage refusal). A `--repo-id`-scoped request skips this check --
narrower, deliberately-scoped repository recomputes are not what this guards
against. This does NOT protect the reverse direction (a manual trigger fired
BEFORE that day's fixed-schedule occurrence) -- closing that would mean
changing the nightly schedule's own behavior, deliberately out of scope here.

**Run a day again (`--rerun-tag <tag>`):** the generation of a manual run is a hash
of the organization, the day and the repository set, and a run is stored once per
generation. A repository-scoped call (`--repo-id`) skips the coverage check above, so
what stops it for a day that already has this run is the generation: the same call
again is the idempotent replay of the first, and it starts nothing. `--rerun-tag`
puts a caller-chosen tag into the hash. The same tag for the same organization, day
and repository set starts nothing a second time; a new tag starts a new run for a day
that already has one. A day is computed again after a data repair by giving the repair
its own tag. Without the option the generation, the command and its output are
unchanged.

- The tag is 1 to 32 characters of `A-Z a-z 0-9 . _ -`. Anything else, and an empty
  `--rerun-tag ""`, is `invalid_request` (exit 2). The check runs before the audited write
  starts, so no audit row is written and no run is stored.
- Every other guard stays: the 31-day window, `--org-stdin` and the audited write. The
  coverage check of a call without `--repo-id`: a call WITHOUT `--rerun-tag` on a day that
  the nightly schedule or a post-sync run covered still answers `already_covered`; a call
  WITH `--rerun-tag` is admitted on such a day (the tag is the operator's statement
  "compute this day again"). The admission writes one Warn line ("rerun admitted on a
  covered day": tag, day, run id, id of the newest covering run it overrides) and puts
  `covered_day_overridden_by` on that day of the result; a replay of the same tag starts
  nothing and says neither. Two different tags on one day are two runs: run one call at a
  time, because the plain MergeTree tables named below count every run of a day.
- A rerun writes the same keys as the first run, and a later `computed_at` replaces an
  earlier one in the ReplacingMergeTree daily tables, so readers that take the newest row
  count the day once. Raw reads of the plain MergeTree tables (`work_item_completion_daily`,
  `issue_type_metrics_daily`; the daily job no longer writes `investment_metrics_daily` or
  `investment_classifications_daily`; both tables and the view
  `v_investment_flow_edges` were dropped by migration 120) count every
  generation of a day; any second run of a day does that, with or without a tag. A rerun deletes no row: a row stored under a key
  that the new run no longer produces stays, and only the writer of that table can zero it.
- Output: a call with a tag prints `rerun_tag` and, per day, `started` (`false` when the
  run of that tag and day was already there). The CLI is a one-shot process with no metrics
  endpoint, so the signal is a log line per day (`rerun started`, `rerun already started,
  nothing new`, `rerun refused` with a `reason`), the stored run (its generation is
  derived from the tag).
- A daily run whose dispatch could not materialize it (repository discovery failed on
  every attempt, or the materialize refused) ends `failed`, and no command moves a
  `failed` run back. Compute that day again with a rerun tag: it starts a new run, the
  failed run stays `failed`, and the day marker certifies the new run when it succeeds.
- A daily run whose finalize failed on its last attempt (every partition succeeded) also
  ends `failed`, with the blocked reason `finalize_failed` (`metrics daily-blocked`), and
  no command moves it back. Compute that day again with a rerun tag. The failed run stays
  `failed`; its blocked marker clears at the next nightly reconcile once a later run of
  the same day covers it: the later run succeeded and computes the whole organization, or
  its succeeded partitions hold every repository of the failed run. Recompute window: a
  later run that an operator reopened (a `finalize-redrive` or `partition-recompute` of a
  succeeded run) still covers while it recomputes. Its `pending` and `running` partitions
  count, a `failed_permanent` one does not, and if the reopened run ends `finalize_failed`
  the next reconcile marks both runs again. An older success, a narrower `--repo-id` run, a
  run that never succeeded and a `no_repositories` run do not cover.
- The audit row holds the principal, the action, the organization, `--reason` and
  `--correlation-id`, and no tag. Pass the tag in `--correlation-id` as well
  (for example `--correlation-id chaos-NNNN-fix-1`), so the audit row names the rerun.

**Leave testops_test out (`--exclude-family testops_test`):** the run computes every
family but `testops_test` and leaves the stored rows of `testops_test_metrics_daily` as
they are: its partitions do not compute the family (so they write no row and retire no
stored repository-day of it), its zero-row check does not judge it, and its finalize and
a `finalize-redrive` of the run do not supersede the keys of that table. `testops_risk`
still runs and reads its own record. The exclusion is part of the generation
(`manual-daily:xt-<16 hex>`), so the scope is stored with the run: the finalize and a
later `finalize-redrive` read it from there, and a call with the flag is another run than
the same call without it. `testops_test` is the only value; any other value, an empty
value or the flag twice is `invalid_request` (exit 2), before the audited write. The
result carries `exclude_family`. It combines with `--rerun-tag` and `--repo-id`.

```bash
kubectl exec -i <worker-pod> -- dho workers metrics daily-start \
  --org-stdin --day 2026-08-01 --to 2026-08-31 --repo-id <uuid> [--repo-id <uuid> ...] \
  --rerun-tag chaos-NNNN-1 --reason <code> --correlation-id <id> < org-id-source
```

**Organization from stdin:** `--org-stdin` replaces `--org`. The
verb reads ONE line from stdin, drops one trailing newline, and uses it as the
organization id, so the id is on no command line. This is the route on a
distroless worker pod, where the only way to hand over a value is the stdin of
`kubectl exec -i`. `--org` and `--org-stdin` together, empty stdin, more than
one line, a line over 128 bytes, no end of input within 10 seconds, or a malformed id is a usage error (exit 2) raised before any database is opened
whose text gives a fixed reason and a byte length, never the value. With
`--org-stdin` the verb prints no organization id on stdout, stderr or in its own
log lines (the audit row still holds it). Without the flag nothing changes.

```bash
kubectl exec -i <worker-pod> -- dho workers metrics daily-start \
  --org-stdin --day 2026-09-01 --reason <code> --correlation-id <id> < org-id-source
```

`already_covered` is a normal answer, not a fault: the day already has a succeeded
run from another trigger, and nothing was started for it. It keeps its exit
code.

```bash
dho workers metrics daily-start \
  --org 70d529e0-3c06-4597-8480-794fd02328b6 \
  --day 2026-09-01 \
  --to 2026-09-04 \
  --reason <code> --correlation-id <id>

# Scope to specific repositories (repeatable --repo-id); omit for every
# org repository (deferred discovery, resolved by the worker)
dho workers metrics daily-start \
  --org 70d529e0-3c06-4597-8480-794fd02328b6 \
  --day 2026-09-04 \
  --repo-id 550e8400-e29b-41d4-a716-446655440000 \
  --reason <code> --correlation-id <id>
```

Repair a daily-metrics run stranded by a failed partition dispatch: every `daily_partition`
River job for it already failed and was discarded, and nothing else ever
re-enqueues work for that run on its own (a fresh `metrics.daily_dispatch`
run still hits the SAME permanent per-partition outbox dedupe key its
original dispatch used, so a bare re-dispatch alone is not enough — see
[job-recovery-lifecycle.md](../../operate/run/job-recovery-lifecycle.md)).

```bash
dho workers metrics daily-redrive \
  --org 70d529e0-3c06-4597-8480-794fd02328b6 \
  --from 2026-08-08 \
  --to 2026-08-27 \
  --review-evidence "confirmed via ClickHouse readback that testops_test/dora/cicd have zero rows for these repo+day scopes; safe to re-run" \
  --reason <code> --correlation-id <id>
```

`--review-evidence` is **required**, with no default (codex review round 3):
"ambiguous" means a progress-having failure MAY have already written real
output, and claim expiration alone is not evidence retry is safe —
`metrics execution-repair` already requires a human to pick `retry_safe` vs
`confirm_succeeded` per execution based on
actual review, and this bulk path must not quietly bypass that by
auto-authorizing every ambiguous row with a generic hardcoded string. State
what you actually checked — e.g. the redriven families' zero-row counters,
or a fresh ClickHouse readback confirming no output landed yet. A redrive or
retry of a family such as `file_hotspots` (tables `file_metrics_daily` and
`file_hotspot_daily`, ReplacingMergeTree on the row key) stores new values that
replace the earlier ones for that key: the newest row (by `computed_at`) wins and
nothing is added to the old values. Readers dedup before they sum.

Scoped to one organization and an inclusive UTC calendar-day range, in two
steps that MUST run in this order (codex review, round 1: publishing a
partition job before the ledger repair only reproduces `ambiguous_refused`
and re-terminalizes the partition `failed_permanent`, undoing the reset):

1. **Ledger repair first.** Repairs the ledger through the coordinator
   database role (the operator CLI carries no bearer token: pod exec plus the
   database DSNs are the boundary; no API base URL and no separate repair token) for every `running` run in
   scope, applying the SAME `retry_safe` CAS `metrics execution-repair`
   uses to every `ambiguous`/stuck-`executing` ledger row
   underneath them, carrying your `--review-evidence` text. This path only ever authorizes `retry_safe` —
   never `confirm_succeeded`, which needs per-row `output_evidence` a bulk
   call cannot supply; an operator who has confirmed a SPECIFIC execution's
   output already landed correctly should use `metrics execution-repair`
   with `--resolution confirm_succeeded` instead.
2. **Partition redrive second.** Resets any `failed_permanent` partition
   back to `failed` (clearing `failure_reason`), then publishes a fresh
   `metrics.daily_partition` job for every `pending`/`failed` partition in
   scope — plus any `running` partition whose lease has already expired
   (the final River attempt died after claiming it but before releasing
   it; `ClaimPartition` already treats this as reclaimable) — under a
   redrive-scoped dedupe key distinct from the partition's original
   dispatch. A live (unexpired) lease is never touched.

If step 1 reports `skipped_claim_active > 0` (an execution's original claim
still read as active at repair time), step 2 does **not** run at all: the
command returns `{"status":
"ledger_repair_incomplete_retry_after_claims_settle", "partitions": null}`
instead (codex review round 2: publishing a partition job for a run with an
unrepaired ambiguous row is a race — that ledger row can 409
`ambiguous_refused` the instant the job reaches it, re-terminalizing the
partition `failed_permanent`). Re-run the same command once those claims
have settled (their owning job finishes or its lease expires).

Otherwise, returns `{"ledger_repair": {"repaired", "skipped_claim_active"},
"partitions": {"PermanentReset", "RedispatchedRunIDs",
"RedrivenPartitions"}}`. A window spanning many post_sync fanouts is handled
automatically.

**Observability**: `dev_health_daily_metrics_redrive_partitions_total{reason}`
is wired but not live for THIS caller — `workerctl` is a one-shot CLI with no
Prometheus scrape endpoint, so the counter only becomes real if a future
long-lived caller (e.g. an automatic strand-repair reconciler) invokes the
same Go function. The durable, queryable record of a manual redrive today is
the `worker_job_outbox` rows this command commits, under the
`metrics.daily_partition:redrive:<nonce>` dedupe-key prefix:

```sql
SELECT dedupe_key, status, created_at FROM worker_job_outbox
WHERE dedupe_key LIKE 'metrics.daily_partition:redrive:%'
ORDER BY created_at DESC;
```

#### `metrics testops-slot-recompute`

The daily recurrence of a day X reads the 29 days before it. A later sync that retires
a test report slot of a run on day D writes retraction rows, and the post-sync run
computes only D. The days D+1 .. D+29 that were computed before keep the recurrence
that counted the retired slot. This verb computes those days again.

```bash
kubectl exec -i <worker-pod> -- dho workers metrics testops-slot-recompute \
  --org-stdin --from 2026-08-01 --to 2026-08-07 [--repo-id <uuid> ...] [--through 2026-09-05] \
  --rerun-tag <tag> [--max-repo-days 200] [--apply --reason <code> --correlation-id <id>] < org-id-source
```

- The verb selects every repository-day of a run whose test suite key has a retraction
  row as its newest version, with the retraction's day in `--from` .. `--to` (at most
  31 days), and every day of such a run up to `--through`. No provider is named: every
  provider that writes retraction rows is selected. It expands each day D to D .. D+29,
  up to `--through`. D is in the set, so a lost post-sync run of D is repaired too. A
  preview defaults `--through` to today (UTC); `--apply` needs it given, so a repeated
  apply plans the same days.
- Without `--apply` it only previews: it prints the days, the repository count of each
  day and the first 8 characters of each repository id, and writes nothing.
- `--apply` starts one tagged daily run per day for its repositories, through the
  `metrics daily-start --rerun-tag` path, so a second call with the same plan and tag
  starts nothing. It needs `--reason` and `--correlation-id`.
- The plan is read and checked before the audited write: more repository-days than
  `--max-repo-days` (default 200, at most 10,000) stops with `repo_day_cap`, and a day
  of more repositories than one daily run admits (1,000) stops with `day_repo_cap`.
  A stop prints its counts and writes nothing, not even an audit row.
- Run it from a `go-scheduler` or `go-reconciler` pod: like every `dho workers` verb it
  needs the coordinator DSN, and it reads ClickHouse through `CLICKHOUSE_URI`.

#### `metrics daily-finalize`

Repair a daily-metrics run stranded one step LATER than `daily-redrive`
above: every partition has already succeeded, but the single
`metrics.daily_finalize` job `CompletePartition` ever enqueues for the run
(fixed idempotency key `metrics.daily_finalize:<run id>`, permanently
deduped by the outbox) was discarded by River before `CompleteFinalize` ever
ran — so the run sits `status='running'` forever despite 100% partition
success. This is the finalize-side counterpart of the partition-dispatch gap
`daily-redrive` closes for partitions/dispatch.

```bash
dho workers metrics daily-finalize \
  --run 6f2caa3e-2a8b-4e46-9c47-6a5a0a5b9a12 \
  --review-evidence "confirmed all partitions succeeded and no user_metrics_daily/ic_landscape_rolling_30d rows exist yet for this run's target_day -- the prior metrics.daily_finalize job never reached CompleteFinalize" \
  --reason <code> --correlation-id <id>
```

`--run` additionally repairs the named run's finalize ledger
row through the coordinator database role before publishing (see
"Finalize-ledger repair" below); the operator CLI is authorized as its fixed operator principal, and a failed ledger repair fails closed with
`{"error": {"code": "ledger_repair_unavailable"}}` before any write.
`--all-complete` does NOT repair ledger rows: it never touches a run whose finalize
ledger row could be stuck (see that flag's own note below for why).

`--review-evidence` is **required**, with no default, mirroring
`daily-redrive`'s bar: finalize writes `user_metrics_daily`/
`ic_landscape_rolling_30d` directly, so state what you verified before
authorizing a repeat run — e.g. confirmed no rows exist yet for this run's
`target_day`, or that the prior job's `finalization_status` never reached
`succeeded`.

Exactly one of two scopes is required:

- `--run <id>` repairs one named `daily_metrics_runs` row. May redrive a run
  whose finalize was already claimed at least once (`finalization_status`
  `failed`, or `running` with an expired lease) — appropriate ONLY once you
  have personally checked whether that prior attempt already wrote real
  output (see `--review-evidence` above): `finalization_status='failed'`
  does not mean finalize never ran — it is set both when the compatibility
  call failed AND when it succeeded (writing real
  `user_metrics_daily`/`compounding_risk_daily`/`team_cognitive_load_daily`
  rows) but the bookkeeping write afterward failed.
- `--all-complete` sweeps every organization for runs `status='running'`
  with every partition `succeeded` whose finalize was **never attempted at
  all** (`finalization_status='pending'` only — `--limit` bounds one pass,
  default 500) and redrives each one found. Deliberately narrower than
  `--run`: a bulk, unattended sweep must never risk writing a second full
  set of rows on top of a prior attempt's possibly-already-durable output,
  so it only ever touches the provably-safe "genuinely never ran" subset —
  mirrors `daily-redrive`'s own split between its bulk `retry_safe` path and
  `confirm_succeeded`'s single-execution-only endpoint. A run stuck in the
  riskier `failed`/expired-lease shape still shows up in
  `--all-complete`'s own detection pass (and the `_detected_total` counter
  below) for visibility, but needs `--run` to actually redrive it.
  Before the detection pass itself, `--all-complete` also runs
  `ReconcileOrphanedFinalizeRedriveRuns` (see `metrics
  finalize-redrive` below) to close out any `finalize-redrive`-published job
  that never reached a claim at all — otherwise that run's `'open'`
  provenance row would silently exclude it from this very detection pass
  forever.

Both re-verify eligibility (run still `running`, at least one partition
exists, every partition `succeeded`) under a row lock immediately before
publishing, so a run that settled between being named and this call running
is silently skipped rather than double-published — safe to run repeatedly,
including against a run that already finalized (a no-op) or one still
between dispatch and repository discovery (zero partitions is never treated
as "100% succeeded"). Publishes under a fresh, nonce-scoped dedupe key
(`metrics.daily_finalize:redrive:<run id>:<nonce>`), never the original
permanently-deduped one:

```sql
SELECT dedupe_key, status, created_at FROM worker_job_outbox
WHERE dedupe_key LIKE 'metrics.daily_finalize:redrive:%'
ORDER BY created_at DESC;
```

Each invocation mints its own nonce, so re-running this command against the
same run before its prior redrive has been processed publishes a second,
independently-keyed job rather than recognizing one is already in flight
(codex review, round 2). `ClaimFinalize`'s own fencing still prevents two
finalize attempts from ever *executing* concurrently for the same run (a
live lease reports `LeaseActiveError`, a settled run reports nothing to
claim) — the extra row costs River queue capacity, not correctness. Avoid
re-running `--all-complete` in a tight loop; check the query above for
still-`pending`/`delivered` redrive rows first if in doubt.

**Finalize-ledger repair, `--run` only.** Before publishing,
`--run` repairs the compatibility bridge's own finalize ledger row
for the named run (`metric_compatibility_executions`, `worker_kind='daily'
operation='finalize'`) — the same bulk ledger repair `daily-redrive` above
already runs for partition rows, now scoped to the `finalize` operation (the
repair's operations default to `partition`, so `daily-redrive`'s own repair is
unchanged and never touches a finalize row under its partition-scoped review
evidence). Without this, a run whose finalize ledger row was stuck
`ambiguous`/stuck-`executing` from the original stranding answers
`JobCancelError ambiguous_refused` on every redrive attempt, forever: the
ledger's own `_reserve_execution` check refuses the identical execution
identity regardless of how many times `ClaimFinalize`/`Finalize` retries at
the Go layer — republishing alone can never fix it. Mirrors `daily-redrive`'s
ordering requirement exactly: the repair MUST land before any
finalize job publishes (a stuck row answers `ambiguous_refused` the instant
a redriven job reaches it, undoing this same pass), and a nonzero
`skipped_claim_active` (a row whose original claim still reads as live)
aborts the whole invocation with
`{"status": "ledger_repair_incomplete_retry_after_claims_settle"}` rather
than publishing into a race — re-run once that claim has settled (its owning
job finishes or its lease expires).

**`--all-complete` never runs the ledger repair** (codex review, round 1,
P1): its own candidates come from `FindStrandedFinalizeRuns`, which reports
`'failed'`/expired-lease runs alongside genuinely never-attempted `'pending'`
ones for VISIBILITY — `RedriveStrandedFinalize` already refuses to publish
for anything but `'pending'` here. Running the ledger repair over the FULL
candidate list would silently move an unreviewed `'failed'` run's finalize
ledger row to `retry_authorized` even though this sweep will never redrive
it — authorizing a later, unrelated call to do so without any operator
having reviewed that specific run. A genuinely never-attempted `'pending'`
run cannot have a stuck ledger row in the first place (`ClaimFinalize` never
claimed this generation to attempt `Finalize()` at all), so nothing is lost
by skipping the repair step entirely for this flag.

Returns `{"candidates": [...run ids considered...], "ledger_repair":
{"repaired": N, "skipped_claim_active": N}, "finalize":
{"FinalizedRunIDs": [...run ids a fresh job was actually enqueued for...]}}`.
A `--run` id that turns out ineligible (already finalized, not all
partitions succeeded, a live finalize lease still in flight) appears in
`candidates` but not in `finalize.FinalizedRunIDs` — not an error.

**Observability**: `dev_health_daily_metrics_stranded_finalize_runs_detected_total`
(runs an `--all-complete` sweep found in this stranded shape),
`dev_health_daily_metrics_runs_finalized_by_sweep_total` (runs a fresh job
was actually enqueued for), and
`dev_health_daily_metrics_finalize_ledger_repair_rows_total{outcome}`
(finalize-ledger rows the finalize-ledger repair above moved to
`retry_authorized` vs. left alone for a still-live claim) are wired but not
live for THIS caller, for the same reason `daily-redrive`'s own counter
above is not: `workerctl` is a one-shot CLI with no Prometheus scrape
endpoint. All three become real the moment a future long-lived caller (e.g.
an automatic reconciler sweep) invokes the same Go functions. The
`ledger_repair` field in this command's own JSON result (above) is the
actual audit trail for a manual invocation today.

#### `metrics finalize-redrive`

Historical backfill: re-run `metrics.daily_finalize` for one organization
across `[--from, --to]`, one calendar day at a time — **even for a day whose
run already reached `status='succeeded'`**. Distinct from `daily-finalize`
above, which only ever repairs a run still stuck non-terminal: this
command's whole point is re-executing a day's finalize AFTER it already
completed, because `run_daily_metrics_finalize` now also writes
`compounding_risk_daily`(scope='team') and `team_cognitive_load_daily`
 — a day finalized before that landed has zero rows in
either table and needs finalize re-run purely to backfill them.

First preview with `--dry-run` — lists the days and current run state with
**zero writes** (no reset, no provenance row, no publish; every transaction
it opens is rolled back, never committed), and does not require
`--review-evidence` since nothing yet needs justifying:

```bash
dho workers metrics finalize-redrive \
  --org c6a38355-dad6-42e4-8cc9-4c712450827d \
  --from 2026-05-01 --to 2026-05-31 \
  --dry-run
```

Then run for real:

```bash
dho workers metrics finalize-redrive \
  --org c6a38355-dad6-42e4-8cc9-4c712450827d \
  --from 2026-05-01 --to 2026-05-31 \
  --review-evidence "backfilling compounding_risk_daily(team)/team_cognitive_load_daily for days finalized before the team-aggregation write existed" \
  --reason <code> --correlation-id <id>
```

`--review-evidence` is **required** for a real invocation, with no default —
the same bar every operator-authorized repeat execution in this CLI
mirrors, and if anything more consequential here: this verb deliberately
re-executes days that already completed, across a potentially wide date
range.

Both Go's `ClaimFinalize` and the Python compat bridge's own claim-row query
(`worker_metrics.py`'s `_load_daily_execution`) hard-require
`status='running'` before `Finalize()` can run at all — publishing a fresh
`metrics.daily_finalize` job for an already-`'succeeded'` row through the
ordinary pipeline is a guaranteed silent no-op. `--include-succeeded`
(defaults `true`, since touching already-succeeded days is this verb's whole
purpose) makes this work by transactionally resetting an eligible
`'succeeded'` run back to `status='running'`,
`finalization_status='pending'`, **and a fresh `generation`**, in the SAME
transaction as the publish — it either fully lands (reset + fresh outbox
row) or fully rolls back, never a reset with no way to reach
`FinalizeHandler.Work` again. Pass `--include-succeeded=false` to restrict to
the safe never-attempted/failed/expired-lease subset (`daily-finalize
--all-complete`'s own eligibility, scoped to this org+day-range) instead of
authorizing the state-mutating case.

The `generation` reset is load-bearing, not cosmetic (a finding from this
verb's own design review): the Python compatibility
bridge's execution-ledger identity is `uuid5(run_id, family, generation,
scope_digest)`. A bare `status`/`finalization_status` reset alone would
leave the SAME identity that already reached `'succeeded'` the first time
this run finalized — `_reserve_execution` would find it, return
`{"status": "skipped"}`, and never call `run_daily_metrics_finalize` again
at all, even though Go reports a clean success. The fresh `generation` (a
short `redrive:<nonce>` value, always well inside the column's 64-byte
bound) gives the redriven attempt a genuinely new identity, so the write
this whole command exists for actually happens.

One run per calendar day is targeted (whichever run for that day has every
partition succeeded, preferring the most recently updated when more than
one generation qualifies) — the team-aggregation block re-reads ClickHouse
for the whole org/day, not a specific run's own partition rows, so any one
qualifying run is equally valid to redrive through. Safe to re-run for the
same day: `run_daily_metrics_finalize`'s outputs are read back via
`argMax(computed_at)` dedup, the same convention every other daily-metrics
reader in this schema already uses, so a second full write changes nothing
a correctly-written reader observes (confirmed live: two runs for the same
org/day left 2 raw rows in `team_cognitive_load_daily` but an identical
argMax-deduped read both times; the table is `ReplacingMergeTree(computed_at)`
since migration 096, so a later merge removes the older row and the read stays
the same).

**Provenance.** Every terminal-state reset writes one row to
`daily_metrics_finalize_redrive_events` — `run_id`, `org_id`, `target_day`,
the run's exact prior `status`/`finalization_status`, `actor` (always
`'finalize-redrive'`), the operator's `reason` (their `--review-evidence`
text, verbatim), and the redrive `nonce` — in the SAME transaction as the
reset and the publish. Either all three (provenance + reset + fresh outbox
row) land, or none do; a `--dry-run` pass writes none of them. This is the
durable, queryable record of WHY and BY WHOM a `'succeeded'` row was ever
touched, independent of River/outbox history (which only shows a fresh
dedupe key).

**While this command's own redriven finalize is plausibly still in flight,
`daily-finalize --all-complete`'s sweep steps back from it** —
`FindStrandedFinalizeRuns` excludes a run with an `'open'` row in
`daily_metrics_finalize_redrive_events`, so an unattended sweep running
concurrently cannot double-dispatch it. This is deliberately NOT permanent
(a design correction from this verb's initial review):
`CompleteFinalize`/`ReleaseFinalize` close this run's own
open row — to `'closed_succeeded'` or `'closed_failed'` — the instant that
SPECIFIC claim resolves, same transaction as the run's own completion. A
**failed** redriven finalize therefore reappears in `FindStrandedFinalizeRuns`
immediately, exactly like any other ordinary discard — an
unattended sweep (or `daily-finalize --run <id>`) can recover it without an
operator needing to remember which runs this verb specifically touched.

**A redriven job that never reaches a claim at all is also recovered
automatically.** A job discarded/cancelled by River, or never delivered
into River at all (a relay-level `'dead'` outbox row), before `ClaimFinalize`
is ever called for it has no completion path to fire
`CompleteFinalize`/`ReleaseFinalize` — nothing would otherwise ever close its
`'open'` row. `daily-finalize --all-complete` now runs
`ReconcileOrphanedFinalizeRedriveRuns` right before its own
`FindStrandedFinalizeRuns` scan: it checks each `'open'` row's outbox
delivery state (and, when delivered, the actual River job state via the
queue-control pool) and closes it `'closed_orphaned'` the moment either
orphan shape is detected, observed as the `"redriven_orphaned"` telemetry
outcome. The run then reappears in `FindStrandedFinalizeRuns` exactly like
any other recovered stranded run — an unattended sweep no longer needs an
operator to notice and fall back to `--run <id>` by hand.
`daily-redrive`'s own partition-level query is unaffected by construction
regardless: the reset never touches `daily_metrics_partitions`, so a
redriven run's partitions stay 100% `'succeeded'` throughout.

Returns `{"finalize_redrive": {"Days": [{"Day": "...", "RunID": "...",
"Outcome": "...", "ResetFromSucceeded": true|false}, ...]}, "dry_run":
true|false}`, one entry per calendar day in the requested range. `Outcome`
is `"redriven"` or `"redriven_reset_from_succeeded"` for a real pass that
touched a day (the latter whenever `ResetFromSucceeded` is true),
`"skipped_ineligible"` for a day with no eligible run, or the `"would_"`-
prefixed equivalents (`"would_redrive"`, `"would_redrive_reset_from_succeeded"`,
`"would_skip_ineligible"`) under `--dry-run` — the prefix makes a preview
result impossible to mistake for a completed write. `RunID` is empty when no
eligible run exists at all for that day (never dispatched, or aged out),
distinguishing "nothing to redrive here" from "found something, chose not
to touch it".

**Observability**: `dev_health_daily_metrics_finalize_redrive_days_total{outcome}`
(`redriven`/`redriven_reset_from_succeeded`/`skipped_ineligible`, one sample
per calendar day considered — `--dry-run` never observes, since it makes no
real work to count) is wired but not live for THIS caller, for the same
reason every other `workerctl` counter above is not: a one-shot CLI with no
Prometheus scrape endpoint. `redriven_orphaned` is observed the identical
way: by `PostgresStore.ReconcileOrphanedFinalizeRedriveRuns`, called from
`daily-finalize --all-complete` right before its own `FindStrandedFinalizeRuns`
scan, whenever it closes an event `'closed_orphaned'` — counted in runs, not
calendar days, and not live for the same reason (this CLI, not a scraped
process). `redriven_failed` is different: it is observed by
`PostgresStore.transitionFinalize`, called from the long-running worker's
`ReleaseFinalize` path whenever it closes a run's finalize-redrive event as
`'closed_failed'` — this one IS live, scraped from the worker process that
actually processes the redriven job, not from this CLI.

#### `metrics generation-repair`

Earlier, the range finalize redrive replaced a run's whole generation
with `redrive:<nonce>`, which dropped the producer prefix
(`fixed-schedule:daily_metrics_fanout:`) that partition recompute, manual
`daily-start` coverage and the recommendations readiness gate match. The
original value was stored nowhere, but a run id is
`uuid5(org|target_day|generation)`, so a candidate generation is proven by
hashing to the run's own id. Every family the runner mints is tried:
`fixed-schedule:` (occurrence second near `created_at`), `post-sync:<sync run
id>` (the organization's `sync_runs` created before the run),
`touched-drain:<n|e>:<daily run id>` and `manual-daily:` (without a repository
list or rerun tag).

```bash
dho workers metrics generation-repair --org <uuid> --from 2025-05-01 --to 2026-10-31 --dry-run
dho workers metrics generation-repair --org <uuid> --from 2025-05-01 --to 2026-10-31 \
  --reason generation_repair --correlation-id <id>
```

Output: `examined`, `repaired`, `would_repair`, `not_provable` (created under
another generation, for example `post-sync:`), `not_settled` (still
redriving: not `succeeded`/`succeeded`, or an open redrive event), `raced`,
`full_org_flipped` (fan-out rows only), `by_family` (proven rows per family), and one entry per row. Every row is logged at Warn with the
old and new generation. The write is a compare-and-set on the old generation,
so a second pass repairs nothing. Audited under the `metrics.finalize_redrive`
action.

A pass has its own time budget, `--timeout` (default `10m`, at most `1h`),
not the 30 s deadline of other verbs. When the budget ends
before the range is done the command exits 0 and prints
`generation_repair.partial=true`, `resume_from` (the target day of the first
row not handled) and `remaining`. Rows commit one by one, so rerun the same
command with `--from <resume_from>`; repeat until `partial` is false. A store
failure still exits 1. `dho` is a one-shot CLI with no metrics exporter, so its
telemetry is the log lines: a Warn line (`metric`
`dev_health_generation_repair_failures_total`, `step`) on a failure and an Info
line (`metric` `dev_health_generation_repair_partial_total`) on a partial. The
counters themselves are recorded for a process that has a MeterProvider.

#### `metrics partition-recompute`

Historical recompute: reset an already-`'succeeded'` daily-metrics run's
**partitions** (not its finalize step — see `finalize-redrive` above for
that) back to a claimable state for one organization across `[--from, --to]`,
one calendar day at a time. This is the partition-level gap
`finalize-redrive` does not close and `daily-redrive` cannot reach:
`daily-redrive`'s own eligibility scan only ever targets stranded/failed
partitions on a run still `status='running'` — a run whose partitions are
ALL `'succeeded'` is invisible to it by construction, even when the family
output those partitions wrote is now known to be wrong. Prod-observed
motivating case: the native `repo_user_commit` executor wrote
`org_id=""` on `repo_metrics_daily`/`user_metrics_daily`/`commit_metrics`
before a fix — every org-scoped read of those tables for a
day computed before the fix sees zero rows, and no operator path could ever
recompute that day once its partition read `'succeeded'`.

`--org-stdin` replaces `--org` here too, with the same rules as for
[`metrics daily-start`](#metrics-daily-start).

```bash
dho workers metrics partition-recompute \
  --org c6a38355-dad6-42e4-8cc9-4c712450827d \
  --from 2026-08-20 --to 2026-08-27 \
  --family repo_user_commit \
  --dry-run
```

Then run for real:

```bash
dho workers metrics partition-recompute \
  --org c6a38355-dad6-42e4-8cc9-4c712450827d \
  --from 2026-08-20 --to 2026-08-27 \
  --family repo_user_commit \
  --review-evidence "org-scoped commit_metrics/repo_metrics_daily/user_metrics_daily rows are 0 for this range because the partition succeeded under the earlier writer that stamped org_id=''" \
  --reason <code> --correlation-id <id>
```

`--family` is restricted to a closed list (`daily.SupportedPartitionRecomputeFamilies`
— today just `repo_user_commit`) and is recorded on the provenance row for
audit/intent, but does **not** narrow the actual recompute: one
`metrics.daily` partition always computes every family in ONE HTTP
compatibility-bridge call plus whichever native executors have cut over
(`job_daily.py`'s `run_daily_metrics_job`), so resetting a partition
recomputes ALL of its families, not just the named one. This is safe —
every family writer stamps a newer `computed_at`, its output table keeps the
newest row per reader key (`ReplacingMergeTree(computed_at)`, migration 096), and
readers dedup by `computed_at` — but it is not free, which is exactly why `--family` stays a
required, closed-vocabulary flag rather than an implied default: it forces
an operator to name which specific gap they are repairing, even though the
mechanism underneath is the same for all of them today.

Same `generation`-reset mechanism as `finalize-redrive`, applied one layer
earlier: `ClaimPartition` hard-requires `run.status='running'` (exactly like
`ClaimFinalize`'s `status='running'` requirement), so a bare partition
status reset alone would never make the run reachable again. This command
transactionally resets the run to `status='running'`,
`finalization_status='pending'`, **and a fresh `generation`** (a short
`recompute:<nonce>` value), and every one of its partitions back to
`status='pending'` with claim/lease/attempt state cleared — all in the SAME
transaction as the provenance row and the fresh per-partition publish. The
fresh `generation` is load-bearing for the same reason `finalize-redrive`'s
is: the compatibility bridge's execution-ledger identity is
`uuid5(run_id, family, generation, scope_digest)`, and the ORIGINAL identity
already reached `'succeeded'` — an unchanged generation would make
`_reserve_execution` find it and skip re-executing.

One run per calendar day is targeted (whichever run for that day has every
partition `'succeeded'`, preferring the most recently updated). A run still
genuinely `status='running'` (mid-dispatch, not yet fully succeeded) is
`skipped_ineligible` — that shape belongs to `daily-redrive`/the automatic
path, not this command, since resetting it here would race whatever is
currently executing it.

**Provenance.** Every reset writes one row to
`daily_metrics_partition_recompute_events` — `run_id`, `org_id`,
`target_day`, `family`, the run's exact prior `status`/`generation`, `actor`
(always `'partition-recompute'`), the operator's `reason` (their
`--review-evidence` text, verbatim), and the redrive `nonce` — in the SAME
transaction as the reset and the publish. Either all three (provenance +
reset + fresh outbox rows) land, or none do; a `--dry-run` pass writes none
of them. Deliberately append-only, unlike `finalize-redrive`'s
`daily_metrics_finalize_redrive_events`: there is no unattended sweep for
this class today that needs an open/closed lifecycle to avoid
double-dispatching an in-flight redrive (see the migration's own doc
comment, `0117_add_daily_metrics_partition_recompute_events.py`) — tracked
as follow-up scope if/when one is added.

Returns `{"partition_recompute": {"Days": [{"Day": "...", "RunID": "...",
"Outcome": "..."}, ...]}, "dry_run": true|false}`, one entry per calendar
day in the requested range. `Outcome` is `"redriven"` for a real pass that
reset and republished a day, `"skipped_ineligible"` for a day with no
eligible run (none exists, partitions not 100% succeeded, or a concurrent
caller already reset it), or the `"would_"`-prefixed equivalents under
`--dry-run`. `RunID` is empty when no run exists at all for that day.

**Observability**: `dev_health_daily_metrics_partition_recompute_days_total{family,outcome}`
is wired but not live for THIS caller, for the same reason every other
`workerctl` counter above is not: a one-shot CLI with no Prometheus scrape
endpoint.

#### `metrics remaining start`

Dispatch a **new** remaining-metrics run for a historical `(organization,
family, day)` that no automatic trigger ever dispatched at all —
sync never ran that day, or the row aged out of River's retention. This is
narrower than it sounds: `jobs retry` recovers a `remaining_metric_runs` row
that was dispatched and then discarded, and `metrics daily-redrive` above is
DAILY-family-only (`daily_metrics_runs`/`daily_metrics_partitions`) and never
touches the remaining family's native Go executors (dora, capacity, …) at
all. Neither helps when the day was never computed in the first place — this
command is also the prod recovery path for dora frozen at 0
rows, since a day the pre-fix same-day coverage bug froze at 0 rows
already has a "succeeded" partition and needs exactly this bypass.

```bash
dho workers metrics remaining start \
  --family dora \
  --day 2026-08-25 --to 2026-08-27 \
  --org c6a38355-dad6-42e4-8cc9-4c712450827d \
  --review-evidence "dora frozen at 0 rows for 08-25..08-27 by the pre-fix same-day coverage bug (5ddab4c65); deployments/incidents have since landed for these closed days" \
  --reason <code> --correlation-id <id>
```

Supported `--family` values are the day-scoped remaining-metrics families
only: `complexity`, `dora`, `release_impact`. `capacity`, `recommendations`,
and `membership_backfill` are real families (`families.json`) but do not
scope by calendar day — `capacity` needs a `GenerationSeed` the CLI has no
flag for, and the other two scope by window/repo set — so `--family capacity`
etc. is `invalid_request`. `--to` defaults to `--day` (a single day); the
`[--day, --to]` span is capped at 31 days — this is a manual, human-invoked
recovery tool for a handful of days, not a bulk backfill mechanism. Both
`--day` and `--to` must be **strictly before today (UTC)** — this is a
historical recovery tool, and dora's automatic triggers (post-sync's first-
sync-of-day, the fixed-schedule `dora_daily_fanout` occurrence) only ever
target the CURRENT day, so allowing "today" would open a race between a
manual and an automatic dispatch for the same day (see the coverage rule
below).

**Coverage rule — deliberately not the same one the automatic dora trigger
applies.** `StartRunTx`'s own `family=="dora"` cross-trigger dedup
 treats ANY succeeded partition for a day that has already
CLOSED as terminal coverage, 0 rows or not, because for the automatic
triggers a genuinely quiet closed day and a day nobody ever computed are
indistinguishable. This command is more precise, because a human is
authorizing each recompute individually, and checks every succeeded
partition whose scope window `[anchor - backfill_days + 1, anchor]`
contains the requested day (`generation` is not part of the check — a
prior run under ANY generation counts):

- An **exact single-day partition** (`backfill_days == 1`, the shape every
  automatic post-sync/fixed-schedule dispatch normally uses) is
  unambiguous: its `rows_written` evidence IS that day's own total. A
  **0-row** exact match is exactly the shape this command
  exists to recompute and is NOT refused; a **non-zero-row** exact match
  is refused (`"already_covered"`).
- A **wide multi-day partition** (`backfill_days > 1`, e.g. a post-sync
  catch-up run) is ambiguous for any day inside its window that is not
  provably isolated: `DORAExecutor.ComputePartition` accumulates ONE
  `rows_written` total across the WHOLE window, so neither a zero nor a
  non-zero aggregate proves what any single interior day got. This command
  refuses (`"already_covered"`) rather than guess in either direction —
  verify via the `readback_hint` query and, if the day is genuinely
  uncovered, request it with a narrower `--day`/`--to` that does not land
  inside the ambiguous run's window.
- A run for the same day still **`pending`/`running`** under a different
  generation (an automatic trigger currently executing) is refused as
  `"in_progress"` — its eventual completion is invisible to the checks
  above, so inserting a manual run alongside it risks a genuine duplicate
  once both finish. Re-run once it settles.

Retrying the **identical** command (same `--family`/`--org`/`--day`/`--to`,
which derives the same base `generation` — see below) is always safe: it
reuses the same run rather than inserting a duplicate, even across an
in-flight retry (`"already_ran"`) or after the run itself legitimately
completed with 0 rows. In the 0-row case, the store mints a numbered
`:retry-N` generation (bounded to 5 bumps) so the identical retry actually
recomputes instead of reloading the exhausted run forever; a later call
while that bumped generation is itself still pending correctly recognizes it
as the same in-flight request (`"already_ran"`), not a foreign collision. If
every generation up to the bound is exhausted (all terminal, none usefully
covering), the day fails as `"exhausted"` rather than silently reporting
success with nothing dispatched.

Returns, per day in the requested span:

```json
{
  "family": "dora", "org": "c6a3...", "generation": "manual-backfill:dora:c6a3...:2026-08-25..2026-08-27",
  "days": [
    {"day": "2026-08-25", "status": "started", "run_id": "...", "partition_id": "...", "generation": "manual-backfill:dora:c6a3...:2026-08-25..2026-08-27"},
    {"day": "2026-08-26", "status": "already_ran", "run_id": "...", "partition_id": "...", "generation": "manual-backfill:dora:c6a3...:2026-08-25..2026-08-27:retry-1"},
    {"day": "2026-08-27", "status": "already_covered", "run_id": "..."}
  ],
  "readback_hint": "ClickHouse: SELECT day, count() FROM dora_metrics_daily WHERE org_id = '...' AND day BETWEEN '2026-08-25' AND '2026-08-27' GROUP BY day ORDER BY day"
}
```

`status` is one of `started` (a new run/partition was inserted), `already_ran`
(idempotent retry, not an error), `already_covered` or `in_progress` (refused,
see above), `exhausted` (the retry-generation budget ran out with nothing
dispatched), or `error` (an unexpected store/publisher failure for that one
day). The command's own exit code is nonzero if ANY day is `error` or
`exhausted`, even though the full per-day JSON is still printed to stdout for
diagnosis. The top-level `generation` is derived deterministically from the
request's own flags (family/org/day-range), never wall-clock time, so a
retried invocation is recognizable as the same logical request -- but each
day's OWN `generation` field is the one that actually matters for a durable
lookup, since a bumped `:retry-N` run's generation differs from the
top-level one. Run the `readback_hint` query (or the daily-redrive query
below, substituted with the printed `run_id`s) to confirm rows actually
landed once the dispatched partition jobs execute — a `"started"` status is
dispatch confirmation, not completion.

**Observability**: `dev_health_remaining_metrics_manual_backfill_total{family,outcome}`
is wired but not live for THIS caller, for the identical reason
`dev_health_daily_metrics_redrive_partitions_total` above is not: `workerctl`
is a one-shot CLI with no Prometheus scrape endpoint. The durable record of a
manual backfill is the `remaining_metric_runs`/`remaining_metric_partitions`
rows themselves, findable by each day's OWN printed `generation` (not the
top-level one — see above):

```sql
SELECT run.id, run.generation, run.status, partition.id, partition.status, partition.output_evidence
FROM remaining_metric_runs run
JOIN remaining_metric_partitions partition ON partition.run_id = run.id
WHERE run.org_id = '<org>' AND run.family = '<family>' AND run.generation = '<that day's printed generation>';
```

##### `metrics remaining start --recompute`

`start` refuses a day that a succeeded partition already covers
(`"already_covered"`). After a **basis change** (a metric rule changed, for
example the change failure basis) the covered days hold the old
basis and must be rewritten. `--recompute` is the explicit, operator-only path
for that. Preview first, then write:

```bash
dho workers metrics remaining start --recompute --dry-run --basis cfr-125 \
  --family dora --org <org-uuid> --day 2026-09-01 --to 2026-09-30

dho workers metrics remaining start --recompute --basis cfr-125 \
  --family dora --org <org-uuid> --day 2026-09-01 --to 2026-09-30 \
  --review-evidence "canceled leaves deployment frequency, lead time and deployment failure rate" \
  --reason <code> --correlation-id <id>
```

- `--basis` (required) names the basis change: 1 to 40 of `a-z 0-9 . _ -`. The
  run generation is `manual-recompute:<basis>:<family>:<org>` and the day is the
  run's scope key, so **one basis recomputes a day once**, whatever window each
  call names. A second run is a no-op (`"already_recomputed"`). A new basis
  change takes a new label.
- `--day` and `--to` are both required (no open-ended window). Same limits as
  `start`: at most 31 days, and every day strictly before today (UTC).
- `--dry-run` writes nothing (no run, no audit row; `--reason`,
  `--correlation-id` and `--review-evidence` are not required) and prints the
  outcome each day would reach (`"would_start"` in place of `"started"`).
- Audited as the `start` action (the audit action set is a database
  constraint): tell a recompute from a start by its `--reason` code, its
  correlation id and the `"recompute": true` field of the printed result.
- Family `dora` only. Its automatic triggers (post-sync, fixed schedule) take
  the same `(org, day)` advisory lock and see a covered closed day as covered,
  so a recompute cannot race them into a second run. `complexity` and
  `release_impact` have no such cross-trigger lock and dedup on a post-sync
  run, so `--recompute` refuses them (`invalid_request`).

Per-day `status`:

| status | meaning | what to do |
| --- | --- | --- |
| `started` | A run for the day was inserted and published. | Wait for the worker, then run the `readback_hint`. |
| `already_ran` | This basis already started the day; the run is pending or running. | Wait. |
| `already_recomputed` | This basis already recomputed the day. Nothing written. | None. |
| `not_covered` | **Not eligible.** No succeeded run with output covers the day, so there is nothing to replace. | Run `start` without `--recompute` for the day. `metrics partition-recompute` also only redrives days that have a succeeded scheduled fan-out run. |
| `in_progress` | An automatic run whose window holds the day is pending or running. Nothing written. | Run again after it finishes (or `metrics remaining redrive`). |
| `exhausted` | Every generation of this basis for the day failed or was canceled. Exit code is nonzero. | Read the runs, fix the cause. |
| `error` | Store or publisher failure for the day. Exit code is nonzero. | Read the error. |

Concurrency with automatic runs: it takes the same `(org, day)` advisory lock
as `start` and the dora automatic path, refuses a day that a pending or running
automatic run's window already holds (`in_progress`), and the partition itself
runs through the usual claim and lease of the remaining worker. **Named limit:**
an automatic post-sync run that is *anchored on a later day* with
`backfill_days > 1` and starts after the recompute run was inserted locks its
own anchor day and does not see the pending recompute, so both runs compute the
overlapping day. Both append the same values with their own `computed_at` and
readers take the newest, so the served number is the same; it is a duplicate
computation, not a wrong value. The automatic start is not changed (it does not
wait for the manual run and does not skip a day), but it is now visible: it logs
`remaining metrics automatic start overlaps a manual run` at Info (family,
organization_id, run_id, manual_run_id, manual_kind, overlap_from, overlap_to,
overlap_days) and counts `dev_health_remaining_metrics_manual_overlap_total{family}`
once per overlapped manual backfill or recompute run that is pending or running.
Do not run it while a wide post-sync catch-up of the window is expected.

**Where to run it:** from a worker pod that holds the coordinator DSN
(`go-scheduler` or `go-reconciler` on prod), **not** `go-heavy`. Like every
`dho workers` verb it needs `POSTGRES_URI`, `WORKER_DATABASE_URI` and
`COORDINATOR_DATABASE_URI` in the process environment (`configuration_error`
otherwise); `go-heavy` does not carry the coordinator DSN. It also needs the
domain pool and the River registry (`operator_backend_unavailable` otherwise;
`--dry-run` needs the domain pool only). The `worker-operator` operator CLI of
`deploy/go-workers/deployment.json` declares all three DSNs too.

The rewrite appends: `dora_metrics_daily` keeps every
generation and readers take the newest `computed_at` per key, so the old rows
stay in the table and stop being read. The readback hint prints
`count()` and `max(computed_at)` per day: after the worker finished,
`max(computed_at)` is newer than before.

### `dho workers routes`

Inspect or control one fixed sync-dispatch transport route through the
authenticated, payload-redacted Go operator binary:

```bash
dho workers routes status dispatch_sync_run

dho workers routes apply \
  --reason deployment \
  --correlation-id change-123 \
  dispatch_sync_run

dho workers routes pause \
  --reason maintenance \
  --correlation-id change-123 \
  dispatch_sync_run

dho workers routes drain \
  --reason maintenance \
  --correlation-id change-123 \
  dispatch_sync_run

dho workers routes resume \
  --reason maintenance \
  --correlation-id change-123 \
  dispatch_sync_run
```

The fixed kinds are `dispatch_sync_run`, `finalize_sync_run`, `post_sync`, and
`reference_discovery`. No operator token is needed (see "No token" above). Mutations
are serialized per semantic database, persist audit intent before changing
state, and may return `outcome_unknown`; inspect the route before retrying.

**A route command leaves no delivery behind.** Every `routes apply|pause|drain|resume` call, an `apply` that changed
nothing included, reconciles the deliveries of its kind that sit at a route generation other than the route's, after the
route change (if any) is committed. For `finalize_sync_run` it re-arms every such delivery whose River job is missing, completed,
discarded or cancelled and whose run is ready to finalize (so the real Finalize runs at the current generation), walking all of
them in (dispatched_at, id) order; a delivery with a live job (available, pending, retryable, running, scheduled), a run that is
already terminal and a run with an open unit are left as they are. For the other kinds the command only counts such
deliveries and warns, it does not re-arm them. The output adds `generation_reconcile` (`rearmed`, `skipped_live_job`,
`skipped_not_ready`, `skipped_locked_job`, `other_kinds`; the skip counts cover every delivery seen) beside the route state; a
failed reconcile prints `generation_reconcile_error` and exits 1 (the route change stays). Each re-armed row logs the Warn
`syncreconciler.finalize_delivery_other_generation_rearmed`; the counter is `sync_route_generation_stranded_total{kind,action}`.
A paused route re-arms nothing. The scheduled repair keeps its generation fence.

The checked-in transport for all four sync-dispatch kinds is River, and no
rollback transport is recorded against them (`rollback_route: none`). `routes apply`
converges one unpaused legacy-transport route to its checked-in River transport after proving the
matching capability exists and no live outbox claim remains. It is idempotent
when the route is already active.

A fresh database seeds these four route rows on `celery`. With the rollback
transport retired, `routes apply` reads such a row as drift and does not move
it. `dho migrate river` moves it: a row that is on `celery` with no rollback
transport, not paused and with no live outbox claim goes to River at
`generation + 1`, in the same transaction as the runtime grants. A row in any
other state (already on River, paused, still naming a rollback transport, or
with a live claim) is not changed. The run logs one line for each kind:
`sync dispatch route moved`, `sync dispatch route present`, or the warning
`sync dispatch route left as found` with the row's state. After
`dho migrate river`, `routes apply` on a fresh database finds the route active
and changes nothing.

**`routes resume` no longer takes a `--transport` flag.** The
celery transport is retired: no Celery consumer runs anywhere, and it is not a
supported rollback target. `resume` now always resumes onto
River, the only remaining transport. To roll back, redeploy a previously
deployed Go revision from the rollback tag set.

---

### `dho workers providersync`

#### `providersync carry-team-ids`

A provider team id carries its provider's prefix (`linear:<key>`,
`jira:<uuid>`, `<system>:<id>` for a pushed team; see the team attribution
architecture, section 0.4f). Rows written before that rule hold the bare id.
Every write path of a prefixed team id moves its organization's bare ids
before it reads or writes one: a team catalog sync before its collector
starts (every provider, worker and `dho sync teams`), and the external
ingest `team.v1`/`identity.v1` sink, the admin team import and the Atlassian
Teams verb at their entry. This verb does the same now, for one
organization, with the same function (`providersync.CarryTeamIDs`).

Nothing is deleted:

- each active bare-id team row is written again under the new id, and the old
  row is written again with `is_active = 0`;
- each open membership, project ownership and repository ownership row of the
  old id is written again under the new id with the first `valid_from` the old
  id had for that link, and the old row is closed;
- observations, sync policies, team drift changes (with their status),
  `identities.team_ids` and manual attribution fallbacks follow the new id.

An admin team that one provider's observation names moves to that provider's
id; any other admin team (and an admin edit of an id two providers' teams
hold) moves to `custom:<id>` (`admin_teams_to_custom`): an admin team and a
pushed `custom` team are one kind of team, in one namespace; when a pushed
team already holds `custom:<id>`, that row stays, takes the admin row's
manual members (`manual_members_folded`), and the admin row goes inactive.
A custom team carries as the active team: an inactive kept row is written
again active (`keyed_teams_activated`), and over a row an admin deleted the
custom team is written as a new team (`deleted_keyed_teams`).
A custom team is written with provider `""`.

Not moved: ids that already hold a provider key, an
admin edit of a Jira project-as-team row and that row (see
`retire-jira-project-as-team`), inactive teams, other organizations.
Computed attribution and metric rows keep the old id until the full-history
recompute that follows the carry.

The organization comes from stdin only: `--org-stdin` is required and there
is no `--org`, with the stdin rules of
[`metrics daily-start`](#metrics-daily-start). The verb prints no
organization id. It prints counts only, under `carry_team_ids`: `teams`,
`admin_teams`, `admin_teams_to_custom`, `admin_teams_not_carried`, `ambiguous_teams`,
`teams_already_keyed`, `manual_members_folded`, `keyed_teams_activated`, `deleted_keyed_teams`, `memberships`, `project_ownership`, `repo_ownership`,
`link_rows_already_keyed`, `observations`, `sync_policies`, `drift_changes`, `identity_drift_changes`,
`identities`, `fallbacks`, `malformed_team_ids`, `rows_written` (0 with `--dry-run`), and
`kept_teams_not_restated` (a kept row the run planned to write again that was deleted after the run read it). A second
run reports zero.

```bash
kubectl exec -i <worker-pod> -- dho workers providersync carry-team-ids \
  --org-stdin --dry-run < org-id-source
kubectl exec -i <worker-pod> -- dho workers providersync carry-team-ids \
  --org-stdin --reason <code> --correlation-id <id> < org-id-source
```

#### `providersync compact-ownership-intervals`

A one-time data step. The old per-sync writer closed the open ownership row of
an unchanged fact at every sync and opened a new one, so a key holds runs of
adjacent closed intervals of one shape. This verb merges each such run into one
interval (the first `valid_from`, the last `valid_to`) in `team_project_ownership`
(source `native`) and `team_repo_ownership` (source `inferred`), and drops the
supersede tombstones (`valid_to` = `valid_from`) that cover no instant. The
ownership timeline stays exact: for every key and every instant T, the rows
valid at T have the same shape before and after.

**It deletes rows, so it writes nothing unless `--apply` is given. This is an
exception to the house pattern of the sibling verbs above, which write unless
`--dry-run` is given.** Without
`--apply` (a dry run, the default) it reads, plans, proves the owner-at-T
differential and reports. `--dry-run` is accepted and does the same; it is
refused together with `--apply`. `--apply` needs `--reason` and
`--correlation-id` and runs under one audit row.

Two runs merge when they are adjacent (`valid_to` of one is `valid_from` of
the next) and every column but the version is equal: `project_key` (project
table), `repo_id`, `match_type`, `share` (repository table; share drift is a
real change), `is_primary`, `specificity`, `priority`. `updated_at` and
`last_synced` are ignored. Open rows, gaps, close-before-open rows
and rows of any other source are never touched. An overlap on a key is counted
(`overlaps`); an adjacent equal-shape pair next to an overlap is still merged
(the timeline stays exact). A run is also kept when a row of
another source of the same (provider, repository or project, team) would
change which row wins the "newest version" choice of the cascade readers
(`runs_kept_multi_source`). A tombstone is dropped unless it is the earliest row
of its key (`tombstones_kept_anchor`: the team-id carry and the context-fabric
edge read `min(valid_from)` of a key as its "since when") or the latest row of
its key by the context-fabric `ownershipFactOrder`, that is, the key has no open
row and no row that ends after it (`tombstones_kept_latest`: the edge reads
`latest_valid_to` and the latest row's columns from it) or the holder of the
key's newest `updated_at` (`tombstones_kept_stamp`: the edge and the work-item
scope check page on that maximum, which merging never lowers).

Method, per batch of runs: (A) one insert of the merged first row and, for the
other rows of the run, the same rows again as tombstones, so a reader sees the
merged row and no inner row in one step; the rows are read back and the
differential is asked again; (B) only then an `ALTER TABLE ... DELETE` of the
tombstones (`mutations_sync=2`; the delete names the key AND the `updated_at` of every physical version it read, so a version a sync writes after that read survives and is counted in `rows_newer_than_the_delete`). Rewritten
rows take an `updated_at` from the run's own history, never `now()`, so the
work-item attribution scope check queues no recompute. The workers need not be
stopped. Before the first insert of an organization the tool copies every row
it will rewrite or drop into `<table>_compaction_bak` (created if missing) and
checks the copy is not empty and has the expected row count. A key that a sync
wrote between the plan and the insert is skipped and counted
(`runs_changed_during_run`). `--restore-run <run_id> --apply` puts the rows of a
run back from the backup table: the FINAL rows are restored with an `updated_at` above the current version, a logical key (provider, repository or project, team, source) that a sync wrote since the run started, that is, any current row of it stamped after the run's start, is left whole as the sync made it (`rows_changed_since_the_run`; the tool's own rows carry near-history stamps), an unknown run id is refused,
the superseded stale physical versions (which no FINAL reader sees) are not restored, and the backup of a project row keeps the original `last_synced` (a restored or merged row gets a fresh server stamp). The tool never drops the backup table: it stays
until the next pin readback after the step and is dropped on the word of the GWC
lead. In production the step runs inside a roll window (minutes :10-:33 or
:46-:55 of the hour, between the hourly syncs), with the workers running.

**Supported procedure and its limit.** Pause the providersync writers
for the whole window (the scheduler, then the `sync` and `sync-provider`
ScaledObjects at 0, wait for the running jobs of queues `sync` and
`sync_provider` to drain), run the dry run, run `--apply --workers-paused`, read
the owner-answer differential back (counts only: `differential.mismatches` 0, a
second `--apply` reports `runs_merged` 0) in the same paused window, and if
anything is wrong run `--restore-run <run_id> --apply --workers-paused`
IMMEDIATELY, in that window; then resume the writers in the reverse order. A
restore after the writers have resumed is NOT supported: a sync write that
reached a key during or after the run, with a provider timestamp older than the
run, is not seen as a later write. The backup tables are dropped only after the
next pin readback after the step, on the GWC lead's word.

**Pause the workers first.** No per-organization lease exists that the tool could take (the sync leases are per sync unit), so a write, `--apply` or `--restore-run ... --apply`, is refused unless `--workers-paused` is given: the operator's statement that the sync workers that write ownership rows are paused for the organization. As the data side of that pause, the write is also refused (`ownership_compaction_writes_active`) while a part of either ownership table was modified within `--quiet-seconds` (default 60; 0 turns the check off) by the server clock (provider timestamps are not monotonic, so the check reads the server's part times, of any organization, and the `updated_at` and `last_synced` of the organization's rows); a run with nothing to do is not stopped by it. A dry run needs neither.

`--org-stdin` (one organization on stdin, rules of
[`metrics daily-start`](#metrics-daily-start)) or `--all-orgs`
(every organization that holds a row of the source). A run always covers both
ownership tables (there is no table option); `--batch-size` is the number of
runs per insert (default 2000).

**Time bound and progress.** A compaction run first reads and
plans every table and organization (rows, runs, owner-answer differential) and
writes only after every plan finished. `--timeout` (default `10m`) bounds that
plan phase: on the deadline the verb exits non-zero with
`ownership_compaction_timeout` and has written nothing; a hang never needs a
kill. `--restore-run` does not use it. `--progress-every` (default 5000; 0 turns
it off) prints a counts-only line on stderr every that many rows of each plan
phase and at its end: `{"progress":{"table":"team_repo_ownership","org_ordinal":2,"phase":"runs","done":20000,"total":44369}}`,
phases `read`, `plan` (rows of the compacted source), `runs` (rows of the team
groups whose runs are checked) and `differential`. The log line
`ownership_interval_compaction.team_group_checked` (rows, runs, elapsed_ms;
Debug, Info from 1 s) times each team group. The plan is near n log n in the
rows of a repository or project group, also when many rows of the group are
valid at the same instant: each row enters and leaves the sweep once, and the
owner answers are compared from what changed, not rebuilt per instant.
Output: counts only, under `compact_ownership_intervals`, per table and per
organization (numbered, never named) and in total: `rows_before`/`rows_after`,
`open_*`, `closed_*`, `tombstones_*`, `close_before_open_*`, `runs_found`,
`runs_merged`, `rows_merged`, `rows_kept`, `runs_kept_multi_source`,
`runs_changed_during_run`, `gaps`, `overlaps`, `tombstones_found`,
`tombstones_dropped`, `tombstones_kept_anchor`, `tombstones_kept_latest`, `tombstones_kept_stamp`, `backup_rows`, `rows_newer_than_the_delete`, `rows_changed_since_the_run`, `differential`
(`groups_total`, `groups_checked`, `instants_checked`, `mismatches`) and
`elapsed_ms`. A second `--apply` reports zero runs merged and writes nothing.

```bash
kubectl exec -i <worker-pod> -- dho workers providersync compact-ownership-intervals \
  --org-stdin < org-id-source
kubectl exec -i <worker-pod> -- dho workers providersync compact-ownership-intervals \
  --all-orgs
kubectl exec -i <worker-pod> -- dho workers providersync compact-ownership-intervals \
  --all-orgs --apply --workers-paused --reason <code> --correlation-id <id>
```

#### `providersync drain-removed-dependencies`

A data step. A link removed at the provider leaves its `work_item_dependencies`
row behind (the table is insert-only), and nothing removed it. This verb deletes
the blocking rows (`blocks`, `blocked_by`, canonical semantics) that the end
rule of the blocked intervals calls gone (an item that writes the relation has a
later read that did not write it) and whose `last_synced` is older than
`--retain-days` (default 90, floor 30). It keeps:

- every current relation, and every relation the rule cannot decide (an end that
  is no stored item, another semantics version);
- every removed row inside the retention: it is the only record that the graph
  projector can still retract the edge from, and the blocked-hours recompute
  still reads it;
- every row of another relationship type (blocking never drives team
  attribution);
- `work_item_dependency_first_seen` and `work_item_relations_read`.

**It deletes rows, so it writes nothing unless `--apply` is given.** A dry run
(the default) reads, plans, proves that the blocked intervals of every item,
clipped to the retention window, are the same without the rows to delete, and
reports. `--apply` needs `--workers-paused` (the statement that the sync workers
that write `work_item_dependencies` are paused), `--reason` and
`--correlation-id`, and is refused (`work_item_dependency_drain_writes_active`)
while a part of `work_item_dependencies` or `work_items` was modified within
`--quiet-seconds` (default 60). It copies the rows to
`work_item_dependencies_drain_bak` under a run id, deletes exactly the versions
it read (a row a sync wrote after the read has a newer `last_synced` and
survives), and reads the relations back. `--restore-run <run_id>` puts the saved
rows back, except a key a sync has written since with a newer `last_synced`
(also dry by default). Output: counts only, under `drain_removed_dependencies`,
per organization (numbered) and in total: `relations`, `current`, `undecided`,
`removed`, `drainable`, `kept_in_retention`, `oldest_drainable_days`,
`newest_drainable_days`, `differential_items`, `differential_mismatches`,
`backup_rows`, `deleted`, `survived_the_delete`, `restored`, `elapsed_ms`.

```bash
kubectl exec -i <worker-pod> -- dho workers providersync drain-removed-dependencies \
  --all-orgs
kubectl exec -i <worker-pod> -- dho workers providersync drain-removed-dependencies \
  --all-orgs --apply --workers-paused --reason <code> --correlation-id <id>
```

#### `providersync retire-jira-project-as-team`

Earlier versions of the Jira team catalog made a team of every Jira project
(`teams.id` = the project key, `native_team_key` = the same key), with an
ownership row from that team to the project and a membership row for the
project lead. A Jira project is not a team: the Atlassian Teams are the Jira
teams. Every Jira team-catalog run now retires these rows of its organization,
before its walk and whatever the walk returns. This verb does the same retire
now, for one organization, with the same function
(`providersync.RetireJiraProjectAsTeamRows`).

Nothing is deleted:

- each active project-as-team `teams` row (`provider = 'jira'`, a
  `native_team_key` equal to the `id`, never a team ARI) is written again with
  `is_active = 0`;
- its open `team_project_ownership` rows (`source = 'native'`,
  `team_id = project_key`) and `team_memberships` rows (`source = 'native'`)
  are written again with `valid_to` set; `valid_from` stays the first-seen
  value;
- the open `team_repo_ownership` rows derived from that ownership
  (`source = 'inferred'`) are closed the same way: the retired team owns no
  repository any more, so team authorization through it ends;
- the same rows are closed for a team whose row was written again after the
  catalog wrote it (an admin edit, or a team of another provider with the same
  key): the Jira project link of that id (`source = 'native'`,
  `team_id = project_key`) decides, and the team row itself stays;
- derived repository rows are closed only when the team keeps no other open
  project link. A team that keeps one (for example a `jira_legacy` link) keeps
  its derived rows: the repository ownership derivation reads every link and
  retracts the rows that only the retired link supported;
- a row with admin members (`manual_members`) or a sync policy is retired too,
  and counted.

Not touched: Atlassian team rows (their `native_team_key` is the team ARI),
`jira_legacy` links, admin teams (an admin import writes `provider = ''` and
no native key, so an admin team whose id is a project key is not made
inactive; only its Jira lead, Jira project link and derived repository rows
are closed when it has a Jira project link of that shape), the teams of the other providers, other organizations, and the
`projects` rows.

The organization comes from stdin only: `--org-stdin` is required and there
is no `--org`. The stdin rules are those of
[`metrics daily-start`](#metrics-daily-start); empty stdin is a
usage error (exit 2). The verb prints no organization id on stdout, stderr or
in its own log lines; the audit row holds it. It prints counts only, under
`retire_jira_project_as_team`: found (`teams`, `teams_with_manual_members`,
`teams_with_sync_policy`, `ownership_rows`, `membership_rows`,
`repo_ownership_rows`, `teams_without_provider_identity`) and written (`teams_retired`, `ownership_closed`,
`memberships_closed`, `repo_ownership_closed`; 0 with `--dry-run`). A second
run reports zero.

```bash
kubectl exec -i <worker-pod> -- dho workers providersync retire-jira-project-as-team \
  --org-stdin --dry-run < org-id-source
kubectl exec -i <worker-pod> -- dho workers providersync retire-jira-project-as-team \
  --org-stdin --reason <code> --correlation-id <id> < org-id-source
```

After the retire, attribution reads ACTIVE teams only, for every provider: a
retired team takes no work item, and a Jira project that no Atlassian team is
connected to is unassigned. A recompute of an old day leaves the items of a
now-inactive team unassigned. See `architecture/team-attribution.md` §0.4c.

## Maintenance

Operational cleanup tasks. Use `POSTGRES_URI`.

### `maintenance cleanup-tokens`

Delete expired refresh tokens.

```bash
dho maintenance cleanup-tokens
```

### `maintenance cleanup-all`

Run all maintenance cleanup tasks (currently refresh-token cleanup).

```bash
dho maintenance cleanup-all
```

---

## Service Credentials

The `service-credentials` verbs are gone. Nothing validates a `svc_acr_*`, `svc_worker_*` or `svc_wllm_*` token: the internal acr routes take only the acr-api workload token. `dho service-credentials` is an unknown command (exit 2). The `internal_service_credentials` rows stay until a later migration drops the table.

## Billing

### `billing reconcile`

Run billing reconciliation against Stripe. Uses `POSTGRES_URI`.

```bash
# Reconcile all orgs
dho billing reconcile

# Reconcile a single org since a date
dho billing reconcile --org-id <uuid> --since 2025-01-01
```

**Options:**
| Option | Description |
|--------|-------------|
| `--org-id` | Reconcile a single organization (UUID). Omit to reconcile all orgs |
| `--since` | Only reconcile invoices on or after this date (ISO YYYY-MM-DD) |

> **Notes:** the report is one line of JSON (`started_at`, `completed_at`, the three `*_checked` counts, `mismatches`, `missing_local`, `missing_stripe`). The verb needs a database (`MIGRATION_DATABASE_URI` or `POSTGRES_URI`) and `STRIPE_SECRET_KEY`. It lists every subscription, invoice and refund (100 a page, every page followed) and compares them, writes audit rows for a named organization, and runs a second invoice pass for `--since`. A `--since` with no UTC offset is read as UTC. A bad `--org-id` or `--since`, or a missing `STRIPE_SECRET_KEY`, ends the verb with a one-line message and exit 1.

---

## AI Governance

### `ai allowlist`

Manage the org-level AI tool allowlist (which AI tools/models are permitted). Requires `CLICKHOUSE_URI` **and** an organization id.

```bash
# Set a policy for a tool (optionally a specific model)
dho ai allowlist set --tool claude-code --status allowed --reason "approved"
dho ai allowlist set --tool claude-code --model opus --status deprecated

# List the latest allowlist entries for the org
dho ai allowlist list
```

| Subcommand | Description |
|------------|-------------|
| `set` | Create/update an entry (`--tool`, optional `--model`, `--status {allowed,disallowed,deprecated}`, `--reason`) |
| `list` | Show the latest allowlist entries for the org |

---

## Work Graph

> **Deleted:** the `dev-hops work-graph build` verb no longer exists; the Python build compute is gone. To enqueue a fresh `workgraph.build` request, use `dho workers workgraph trigger --org <uuid> [--from <YYYY-MM-DD>] [--to <YYYY-MM-DD>] --review-evidence "<text>" [--dry-run] --reason <code> --correlation-id <id>`, or rely on the scheduled Go run. See [Run workers and jobs](../../operate/run/workers-and-jobs.md).

---

## Investment

> **Deleted:** the `dev-hops investment materialize` verb no longer exists — it was a separate, direct-Python-compute entry point from the `investment.materialize` River kind, which is NATIVE and runs through the same worker dispatch/idempotency every other kind does. Use `dho workers investment trigger --org <uuid> [--from <YYYY-MM-DD>] [--to <YYYY-MM-DD>] [--rerun-tag <tag>] --review-evidence "<text>" [--dry-run] --reason <code> --correlation-id <id>` to enqueue a fresh run through the native executor instead. The request key is org + `--from` + `--to` (+ `--rerun-tag`); reason and correlation id are not part of it. An identical earlier request is not enqueued again: the command prints `"status":"duplicate"` with `existing_state`, logs `duplicate request, no new job` and exits 1 — only `"status":"started"` (exit 0) means a new job was enqueued. To recompute the same window on purpose, pass a new `--rerun-tag` (1-32 characters of `A-Za-z0-9._-`, same rule as `metrics daily-start --rerun-tag`); the same tag twice is a duplicate again. It drops every flag with no Go-side equivalent (`--window-days`, `--repo-id`, `--team-id`, every LLM flag, `--force`, `--persist-evidence-snippets`, `--allow-unscoped`, `--analytics-db`/`--db`) — only an org id and an optional `--from`/`--to` window exist on the request.

During preprocessing, the native materializer emits an `investment repo
attribution` log record scoped by `org_id` and `run_id`. The `own_signal`,
`hierarchy_ancestor`, `hierarchy_children`, and `unassigned` counts partition the
`components` count. The record also includes `cascade_hop1`,
`cascade_hop2_plus`, and `cascade_max_hops` to show transitive inheritance. These
are log fields, not Prometheus counters or a successful-run completion signal.
See [Investment repository inheritance](../data-models/investment.md#repository-inheritance)
for the allocation precedence and persisted evidence. These counts describe the
hierarchy stage; a unit with no repository evidence is unattributed (there is no team ownership fallback).

The run no longer emits an `investment team repository fallback` record, and
the run statistics no longer carry the `repo_ownership_*` fields:
the team-ownership fallback was removed. Inspect persisted
`work_unit_repo_effort` rows from the latest generation to distinguish direct
churn, `hierarchy_cascade` and the unattributed `empty` and
`active_hours_unassigned` rows; rows of an older generation with
`allocation_source=team_ownership` disappear as their units are recomputed. See
[Units without repository evidence](../data-models/investment.md#units-without-repository-evidence).

---

## Recommendations

> **Deleted:** the `dev-hops recommendations compute` preview verb no longer exists — a Python CLI running `RuleEngine` directly is Python compute executing in production tooling, read-only or not. There is no `dev-hops` wrapper verb for recommendations. For the persisted, generation-deduped compute, use `dho workers metrics remaining trigger-backstop --family recommendations --team <team-uuid>` (or `--all-teams`) `--window <days> --review-evidence <why> --reason <code> --correlation-id <id>` directly — **not** `metrics remaining start`, which only accepts `complexity`/`dora`/`release_impact` and rejects `recommendations` outright. A Go-native `workerctl recommendations preview` verb is tracked as a follow-up so the read-only preview capability itself is not lost.

---

## Reports

> ℹ️ **Note:** Reports are not managed or triggered via the CLI. They are managed entirely through the GraphQL API or the Report Center UI. See [Reports](../../use/reports/index.md) for details.

AI-generated reports are managed through the GraphQL API and executed by Go's native report runtime. Reports are not triggered via CLI — they are created, triggered, and scheduled through the Report Center UI or GraphQL mutations.

### How Reports Work

1. **Create** a SavedReport via the Report Center UI or `createSavedReport` mutation
2. **Trigger** execution manually ("Run Now") or via a cron schedule
3. The trigger writes a durable outbox row, relayed to River and executed by Go's `report.execute_on_demand`/`report.execute_scheduled` (no Celery report task remains)
4. The engine fetches metrics from ClickHouse, generates insights, and renders markdown
5. Results are persisted as a `ReportRun` with rendered content and provenance records

### Report Plan

Each report requires a `ReportPlan` that defines scope, time range, sections, and metrics. If no explicit plan is provided, a default plan is generated from the report's `parameters` at execution time:

- `scope` → team/repo/org scoping
- `dateRange` → time window (`last_7_days`, `last_30_days`, `last_90_days`)
- `metrics` → requested metric names

### Scheduling

Reports can be scheduled with a five-field cron expression (via `scheduleCron` in the create/update mutation). Create and update validate the field count and value ranges before persistence. Invalid input returns an error that identifies how to correct it. The periodic scan for due reports was `dispatch_scheduled_reports` (a Celery beat task, run every 5 minutes) until it was deleted. Go's `report.execute_scheduled` fixed schedule now owns that scan, and report execution is Go-only end to end, dispatched through the durable outbox and River.

### Worker Configuration

Reports execution is Go-only now -- no Celery task remains in this path; see [Run workers and jobs](../../operate/run/workers-and-jobs.md) for how the Go-only runtime is started.

### GraphQL Mutations

| Mutation | Description |
|----------|-------------|
| `createSavedReport` | Create a new report definition |
| `updateSavedReport` | Update name, description, parameters, schedule |
| `cloneSavedReport` | Clone a report with optional overrides |
| `deleteSavedReport` | Delete a report and its schedule |
| `triggerReport` | Manually trigger a report execution |

### GraphQL Queries

| Query | Description |
|-------|-------------|
| `savedReports` | List saved reports for an org |
| `savedReport` | Get a single report by ID |
| `reportRuns` | List execution history for a report |

---

## Batch Processing Options

For GitHub/GitLab batch operations:

| Option | Description |
|--------|-------------|
| `-s, --search PATTERN` | Glob pattern for repos |
| `--group NAME` | Organization/group name |
| `--batch-size N` | Records per batch |
| `--max-concurrent N` | Concurrent workers |
| `--max-repos N` | Maximum repos to process |
| `--use-async` | Enable async workers |
| `--rate-limit-delay SECONDS` | Delay between requests |

---

## Environment Variables

### Database

| Variable | Description |
|----------|-------------|
| `POSTGRES_URI` | PostgreSQL connection (semantic layer: users, settings) |
| `CLICKHOUSE_URI` | ClickHouse connection (analytics layer: metrics, data) |
| `DATABASE_URI` | Legacy fallback (deprecated) |
| `DB_ECHO` | Enable SQL logging |

### Provider Auth

| Variable | Provider |
|----------|----------|
| `GITHUB_TOKEN` | GitHub |
| `GITLAB_TOKEN` | GitLab |
| `JIRA_EMAIL` | Jira |
| `JIRA_API_TOKEN` | Jira |
| `JIRA_BASE_URL` | Jira |
| `LINEAR_API_KEY` | Linear |

### Linear Options

| Variable | Default | Description |
|----------|---------|-------------|
| `LINEAR_FETCH_COMMENTS` | `true` | Fetch issue comments |
| `LINEAR_FETCH_HISTORY` | `true` | Fetch status change history |
| `LINEAR_FETCH_CYCLES` | `true` | Fetch cycles as sprints |
| `LINEAR_COMMENTS_LIMIT` | `100` | Max comments per issue |

### Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `BATCH_SIZE` | 100 | Records per batch |
| `MAX_WORKERS` | 4 | Parallel workers |

---

## Migrate Commands

Database schema migrations for PostgreSQL and ClickHouse. `dho migrate upgrade` runs the whole set in order: the PostgreSQL head (`dho migrate postgres upgrade`), the standard feature flags (`dho admin features seed`), then the ClickHouse head (`dho migrate clickhouse upgrade`). `--river` also applies the River schema right after the PostgreSQL step. The first step that fails stops the run, and the exit code is that step's.

### `migrate postgres`

Run PostgreSQL schema migrations. Uses `MIGRATION_DATABASE_URI` (a direct, elevated DSN), else `POSTGRES_URI`. The bare `dho migrate postgres` prints usage only; the verbs are:

```bash
# Apply all ordinary pending migrations
dho migrate postgres upgrade

# Revert one migration
dho migrate postgres downgrade -1

# Show current applied revision
dho migrate postgres current

# Show recorded, missing and pending revisions
dho migrate postgres status

# Read-only application-schema check (exit 1 while required revisions are pending)
dho migrate status --check

# Print, read-only, what the upgrade will do to this database
dho migrate postgres preflight

# Build the failure-streak, open-units or finalize-outbox index without blocking writes (before the upgrade that carries it)
dho migrate postgres build-index failure-streak
dho migrate postgres build-index open-units
dho migrate postgres build-index finalize-outbox

# Show migration history
dho migrate postgres history

# Show available heads
dho migrate postgres heads
```

`upgrade` takes no revision argument: it applies the head baseline to an empty database, then every revision after the head. `downgrade` takes a target: a revision id (`0138` to `0145`, which reverts everything above it) or `-N` (revert N steps).

`upgrade` and `status` require `DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1`, because the head has the River migration (revision `0066`) applied, as production does, and `RIVER_DATABASE_SCHEMA` set to the head's River schema (`river`). `dho` refuses any other value and names it.

`dho migrate status --check` is read-only. It exits 1 if a required migration is pending and 0 if the application schema is current. Only this flat form takes `--check`: `dho migrate postgres status` takes no flags.

`dho migrate postgres preflight` is read-only and exits 0 when the database is at the head, 10 when the upgrade applies cleanly (1 with `--strict`), 1 when the upgrade needs manual work, and 3 when the measurement did not happen.

`dho migrate postgres build-index failure-streak` builds `ix_sync_run_units_failure_streak` with `CREATE INDEX CONCURRENTLY`, outside the upgrade transaction, so a large `sync_run_units` keeps taking writes. Each attempt runs under `--lock-timeout` (default 5s, up to `--attempts`, default 20, `--retry-delay` apart); an invalid leftover index is dropped and rebuilt. It exits 0 only when the index is present and valid. One run acts at a time: a run that finds another run holding the build lock exits 0 when the index is already valid, else non-zero (`build_index_lock_held`) with no DDL. The build lock is a session lock, so `MIGRATION_DATABASE_URI` and the `POSTGRES_URI` fallback must reach PostgreSQL directly or through a session-mode pooler; under a transaction-mode pooler the run exits non-zero (`build_index_session_changed`) with no further DDL. After such a refusal the build lock stays on the pooled backend until the pooler recycles that server connection (PgBouncer `server_lifetime`, default 3600 s; transaction mode runs no reset query); until then other runs exit non-zero (`build_index_lock_held`), or 0 when the index is already valid. The upgrade revision that carries the index (0159) then finds it and does nothing. The chart runs it as a pre-upgrade hook Job (never pre-install: a fresh install has no table yet) when `migrations.hook.streakIndex.enabled=true`.

`dho migrate postgres build-index open-units` does the same for `ix_sync_run_units_open_run` (open units only; the materializer's dispatch and finalize candidate reads use it); the upgrade revision that carries it (0161) then finds it and does nothing. The chart runs it as a pre-upgrade hook Job when `migrations.hook.openUnitsIndex.enabled=true`.

`dho migrate postgres build-index finalize-outbox` does the same for `ix_worker_job_outbox_finalize_domain_id` on `worker_job_outbox` (the `metrics.daily_finalize` rows only; the reconciler's stale-finalize survey reads it); the upgrade revision that carries it (0167) then finds it and does nothing. The chart runs it as a pre-upgrade hook Job when `migrations.hook.finalizeOutboxIndex.enabled=true`.

**Flat aliases:** `dho migrate current`, `heads`, `history`, `status` and `downgrade` target PostgreSQL. `dho migrate upgrade` is not an alias: it runs the full set described above.

### `migrate clickhouse`

Run ClickHouse schema migrations. Uses `CLICKHOUSE_URI` (native protocol), or the `DEV_HEALTH_CH_*` component form.

ClickHouse migrations are tracked in a `schema_migrations` table in ClickHouse. `upgrade` applies the head baseline to an empty database, then every migration after the head. The bare `dho migrate clickhouse` prints usage only.

```bash
# Apply all pending migrations
dho migrate clickhouse upgrade

# Show applied, missing and pending migrations (read-only)
dho migrate clickhouse status

# Exit 1 unless the database is at the head (read-only wait primitive for deploy tooling)
dho migrate clickhouse status --check

# List stale duplicate repo rows (a dry run unless --apply)
dho migrate clickhouse repair
dho migrate clickhouse repair --apply
```

> **Important:** Run `dho migrate clickhouse upgrade` after setting up a fresh environment, before running any sync or metrics commands. ClickHouse tables are **not** auto-created — they require migrations to be applied first.

---

## Workflow Examples

### Full Sync Pipeline

```bash
# Set environment variables
export CLICKHOUSE_URI="clickhouse://ch:ch@localhost:9000/default"
export POSTGRES_URI="postgresql://postgres:postgres@localhost:5555/postgres"
export DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1 RIVER_DATABASE_SCHEMA=river

# 1. Run migrations
dho migrate postgres upgrade
dho migrate clickhouse upgrade

# 2. Sync git data
dho sync git --provider github \
  --auth "$GITHUB_TOKEN" \
  --owner myorg \
  --repo myrepo

# 3. Work items sync automatically via the native Go provider-sync route +
#    webhooks -- no manual command. To force a backfill window
#    for a specific sync config: dho backfill run --config-id <uuid>
#    [--since ...] [--before ...]

# 4. Compute metrics (needs a running worker and the Postgres coordinator)
dho workers metrics daily-start \
  --org "$ORG_ID" \
  --day "$(date -u -d '30 days ago' +%F)" --to "$(date -u -d yesterday +%F)" \
  --reason <code> --correlation-id <id>
```

### Local Development

```bash
# Start databases
docker compose up -d clickhouse postgres

# Run migrations (the compose `migrate` service runs `dho migrate upgrade`)
docker compose run --rm migrate

# Load a frozen synthetic world with its derived metrics and work graph
# (analytics rows only: create the first user with `dho auth users-create`)
dho fixtures generate --sink "$CLICKHOUSE_URI" --provider synthetic \
  --repo-name acme/live-e2e --repo-count 1 --days 14 --commits-per-day 6 \
  --pr-count 24 --team-count 10 --seed 20260219 --with-metrics --with-work-graph
```

### Batch Organization Sync

```bash
# Sync all repos in org
dho sync git --provider github \
  --auth "$GITHUB_TOKEN" \
  -s "myorg/*" \
  --group myorg \
  --max-concurrent 4 \
  --use-async
```

---

## push

`dho push` is the client CLI for [Customer Push](../../integrate/customer-push/overview.md)
— submitting your own data to `/api/v1/external-ingest/*` instead of relying on a FullChaos-managed
connector. See [Register a source](../../integrate/customer-push/register-source.md) for a full first-batch
walkthrough and [Record kinds and enums](../../reference/schemas/record-kinds-and-enums.md)
for the record kinds. `push` subcommands use neither the global `--org` auto-resolution
nor the ClickHouse/PostgreSQL preflight — `validate`/`sample` are fully offline; `batch`/`status`
talk to the FullChaos API over HTTP and resolve their own credentials (below).

### Credentials (`batch` / `status`)

| Flag | Env var | Notes |
|------|---------|-------|
| `--api-url` | `FULLCHAOS_API_URL` | FullChaos API base URL. |
| `--token` | `FULLCHAOS_INGEST_TOKEN` (deprecated alias: `FULLCHAOS_API_TOKEN`) | An `fcpush_...` ingest token — see [Register a source](../../integrate/customer-push/register-source.md). |
| `--org` | `FULLCHAOS_ORG_ID` | Organization id. |

A flag always wins over its env var. If any of the three can't be resolved, the command prints
`error: missing required: ...` to stderr and exits 2 — not an argparse `required=True` error,
so the env-var fallback still works.

### `dho push validate <payload>`

Validates a batch envelope locally — **no network call**. Reads a JSON file, or `-` for stdin.

| Flag | Notes |
|------|-------|
| `--schema` | Schema version to validate against. Default and only supported value: `external-ingest.v1`. |
| `--json` | Emit machine-readable JSON to stdout instead of a human rejection table. |

```bash
dho push validate batch.json
dho push validate - < batch.json --json
```

### `dho push sample`

Prints a canonical sample batch envelope built from the packaged example payloads (the same
files `GET /schemas/{version}` embeds) — no network call.

| Flag | Notes |
|------|-------|
| `--kind KIND` | One record kind, bare or versioned (e.g. `pull_request` or `pull_request.v1`). Mutually exclusive with `--all`. |
| `--all` | Combined batch envelope with one record of every kind. Mutually exclusive with `--kind`. |

```bash
dho push sample --kind pull_request > sample.json
dho push sample --all | dho push validate -
```

### `dho push batch <payload>`

Submits a batch to `POST /api/v1/external-ingest/batches`. Reads a JSON file, or `-` for stdin.

| Flag | Notes |
|------|-------|
| `--api-url`, `--token`, `--org` | See [Credentials](#credentials-batch-status) above. |
| `--poll` | Poll `GET /batches/{id}` until the batch reaches a terminal status, instead of returning immediately after the `202`/`200`. |
| `--poll-interval` | Seconds between polls. Default 5 (an internal floor of 0.5s is enforced). |
| `--poll-timeout` | Give up polling after this many seconds. |
| `--skip-limits-check` | Skip the `GET /schemas` limits pre-flight; enforce hardcoded client defaults (1000 records / 10MB) instead of the server's live limits. |
| `--json` | Emit machine-readable JSON to stdout. |

```bash
dho push batch sample.json --poll
dho push batch - --json < sample.json
```

### `dho push status <ingestion_id>`

Fetches (and optionally polls) a batch's status via `GET /batches/{id}`.

| Flag | Notes |
|------|-------|
| `--api-url`, `--token`, `--org` | See [Credentials](#credentials-batch-status) above. |
| `--poll`, `--poll-interval`, `--poll-timeout` | Same semantics as `push batch`. |
| `--json` | Emit machine-readable JSON to stdout. |

```bash
dho push status b6c1e6b0-...-uuid --poll
```

### `dho push export <provider>`

Reserved extension point for provider-native export helpers (e.g. `github`, `gitlab`). **Not
implemented in v1** — every provider currently prints an error and exits with a data-failure
status. Use `dho push sample` plus a hand-written export, or the provider's native
FullChaos connector, in the meantime.

### `push` exit codes

`push` uses its own exit-code contract, distinct from the rest of `dho` (see
[Exit Codes](#exit-codes) below):

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | Data-level failure — invalid payload, or a batch that completed with rejections / reached a terminal `failed` status |
| 2 | Usage error — bad/missing CLI args, or unresolved `--api-url`/`--token`/`--org` |
| 3 | Transport/API error after retries, or `stream_unavailable` |
| 4 | Poll timeout — the batch was still non-terminal when `--poll-timeout` elapsed |

---

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | Failure: a dependency is down, the operation failed, or the configuration is invalid |
| 2 | Usage error: an unknown command, flag or positional argument, or a missing required input surfaced by the [preflight](#input-validation-preflight) (e.g. unset `CLICKHOUSE_URI`). Nothing ran |
| 3 | Refused: a preflight said no and nothing was written, or the verb is not available in `dho` |
