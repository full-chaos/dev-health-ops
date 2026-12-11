package workersctl

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	platformconfig "github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	chclickhouse "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/google/uuid"
)

// dispatchProvidersync handles the `providersync` verb group.
func dispatchProvidersync(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "retire-linear-pseudo-projects":
		return dispatchProvidersyncRetireLinearPseudoProjects(ctx, runtime, args[1:], stdout, stderr)
	case "retire-stale-linear-project-ownership":
		return dispatchProvidersyncRetireStaleLinearProjectOwnership(ctx, runtime, args[1:], stdout, stderr)
	case "retire-jira-key-projects":
		return dispatchProvidersyncRetireJiraKeyProjects(ctx, runtime, args[1:], stdout, stderr)
	case "retire-jira-project-as-team":
		return dispatchProvidersyncRetireJiraProjectAsTeam(ctx, runtime, args[1:], stdout, stderr)
	case "carry-team-ids":
		return dispatchProvidersyncCarryTeamIDs(ctx, runtime, args[1:], stdout, stderr)
	case "compact-ownership-intervals":
		return dispatchProvidersyncCompactOwnershipIntervals(ctx, runtime, args[1:], stdout, stderr)
	case "drain-removed-dependencies":
		return dispatchProvidersyncDrainRemovedDependencies(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// dispatchProvidersyncRetireLinearPseudoProjects handles `providersync
// retire-linear-pseudo-projects` (CHAOS-4530 follow-up, CF/acr finding): a
// ONE-TIME, operator-invoked cleanup that physically deletes every
// {org_id}:linear:{team_key} pseudo-project row still present in `projects`
// -- across every org, or one org with --org -- because CF found neither an
// active row NOR CHAOS-4530's original is_active=0 tombstone shape is a
// signal acr's identity resolution recognizes: the row must be GONE, not
// soft-deleted. providersync.RetireLinearPseudoProjectRows does the actual
// work; this dispatcher only resolves CLICKHOUSE_URI (lazily -- no other
// workerctl verb needs a ClickHouse connection, so this is not required at
// configureRuntime time) and wires --org/--dry-run, mirroring `metrics
// partition-recompute`'s shape (quiet invalid_request on any malformed
// input, --dry-run reports without writing).
func dispatchProvidersyncRetireLinearPseudoProjects(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-linear-pseudo-projects")
	org := flags.String("org", "", "organization id (uuid) -- omit to run across every org")
	dryRun := flags.Bool("dry-run", false, "report which pseudo-project rows would be deleted, across every org unless --org scopes it, without deleting anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	// Canonicalize, never pass the raw flag value onward: uuid.Parse accepts
	// mixed/upper case, but ClickHouse's org_id comparison is case-sensitive
	// string equality (codex review, 2026-08-29) -- an uppercase --org would
	// otherwise silently match zero rows and report a "successful" no-op
	// instead of the actual scoped org.
	scopedOrg := ""
	if *org != "" {
		parsedOrg, err := uuid.Parse(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		scopedOrg = parsedOrg.String()
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	authorizeResource := scopedOrg
	if authorizeResource == "" {
		authorizeResource = "*"
	}
	// Authorized BEFORE anything ClickHouse-related is even attempted (codex
	// review, 2026-08-29, P1), dry-run included; the delete itself then runs
	// through auditedWrite.
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_linear_pseudo_projects",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireLinearPseudoProjectRows(ctx, conn, scopedOrg, *dryRun)
			})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource, run)
}

// dispatchProvidersyncRetireJiraKeyProjects handles `providersync
// retire-jira-key-projects`: a ONE-TIME, operator-invoked cleanup that
// physically deletes the Jira `projects` rows whose id was built from the
// project key ({org_id}:jira:{KEY}), the second identity the Jira team
// catalog used to give a project the work-items route identifies by its
// native id. A row is deleted only when a native-id row of the same
// organization and project key exists, so it is run AFTER one Jira team
// catalog sync on the native-id writer; before that it refuses
// (no_native_jira_project_rows). It prints counts only.
// providersync.RetireJiraKeyProjectRows does the work; the shape (lazy
// CLICKHOUSE_URI, --org/--dry-run, authorize first, an explicit empty --org
// refused) is retire-stale-linear-project-ownership's.
func dispatchProvidersyncRetireJiraKeyProjects(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-jira-key-projects")
	org := flags.String("org", "", "organization id (uuid) -- omit to run across every org")
	dryRun := flags.Bool("dry-run", false, "count the key-built jira project rows that would be deleted, across every org unless --org scopes it, without deleting anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	orgFlagWasSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "org" {
			orgFlagWasSet = true
		}
	})
	if orgFlagWasSet && *org == "" {
		return writeError(stderr, "invalid_request")
	}
	scopedOrg := ""
	if *org != "" {
		parsedOrg, err := uuid.Parse(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		scopedOrg = parsedOrg.String()
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	authorizeResource := scopedOrg
	if authorizeResource == "" {
		authorizeResource = "*"
	}
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_jira_key_projects",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireJiraKeyProjectRows(ctx, conn, scopedOrg, *dryRun)
			})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", authorizeResource, run)
}

// dispatchProvidersyncRetireJiraProjectAsTeam handles `providersync
// retire-jira-project-as-team` (CHAOS-8888): it retires the Jira
// project-as-team rows of ONE organization now, the same
// providersync.RetireJiraProjectAsTeamRows every Jira team catalog run calls.
// The team rows go inactive; their open ownership and membership rows and the
// repository ownership derived from them are closed. Nothing is deleted. The
// organization comes from stdin only (--org-stdin; there is no --org), so it
// is on no command line, in no output and in no log line of this process; the
// audit row holds it. It prints counts only. A second run reports zero.
func dispatchProvidersyncRetireJiraProjectAsTeam(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-jira-project-as-team")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	dryRun := flags.Bool("dry-run", false, "count the Jira project-as-team rows (teams, ownership, memberships, derived repository ownership) that a real run would retire, without writing anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !*orgStdin || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	org, code := resolveOrgFlag(runtime, "", true, stderr)
	if code != 0 {
		return code
	}
	perform := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_jira_project_as_team",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireJiraProjectAsTeamRows(ctx, conn, org, time.Now().UTC(), *dryRun)
			})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", org, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", org, false, perform)
}

// dispatchProvidersyncCarryTeamIDs handles `providersync carry-team-ids`
// (CHAOS-8940): it moves the bare team ids of ONE organization to their
// provider-prefixed form now, the same providersync.CarryTeamIDs every
// writer of a prefixed team id calls before it writes. The old team rows go
// inactive and their open links are closed; nothing is deleted. Computed
// attribution rows are not rewritten (a recompute writes them under the new
// id). The organization comes from stdin only (--org-stdin; there is no
// --org). It prints counts only. A second run reports zero.
func dispatchProvidersyncCarryTeamIDs(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync carry-team-ids")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	dryRun := flags.Bool("dry-run", false, "count the team ids and the rows that name them (teams, memberships, ownership, observations, sync policies, drift changes, identities, fallbacks) that a real run would move, without writing anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !*orgStdin || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	org, code := resolveOrgFlag(runtime, "", true, stderr)
	if code != 0 {
		return code
	}
	perform := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "carry_team_ids",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.CarryTeamIDs(ctx, conn, org, time.Now().UTC(), *dryRun)
			})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", org, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", org, false, perform)
}

// dispatchProvidersyncCompactOwnershipIntervals handles `providersync
// compact-ownership-intervals` (CHAOS-9556): a ONE-TIME data step that merges
// each run of adjacent closed ownership intervals of one shape into one
// interval and drops the supersede tombstones that cover no instant, in
// team_project_ownership (source native) and team_repo_ownership (source
// inferred). It DELETES rows, so unlike the other verbs of this group it
// writes nothing unless --apply is given; without it, it reads, plans, proves
// the owner-at-T differential and reports. --restore-run puts the rows of an
// earlier run back from its backup table (also dry by default). The
// organization comes from stdin (--org-stdin) or the verb takes every
// organization (--all-orgs); the output holds counts only.
func dispatchProvidersyncCompactOwnershipIntervals(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync compact-ownership-intervals")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	allOrgs := flags.Bool("all-orgs", false, "compact every organization that holds a row of the compacted source")
	batchSize := flags.Int("batch-size", providersync.OwnershipCompactionDefaultBatchSize, "runs per insert block")
	apply := flags.Bool("apply", false, "write: merge the runs and delete the rows they fold. EXCEPTION to the house pattern (the sibling verbs write unless --dry-run is given): this verb deletes rows, so it is dry unless --apply is given")
	dryRun := flags.Bool("dry-run", false, "the default, accepted for the habit of the other verbs; refused together with --apply")
	restoreRun := flags.String("restore-run", "", "put the rows of this earlier run back from its backup table (with --apply; without it, counts only)")
	workersPaused := flags.Bool("workers-paused", false, "required with --apply: the statement that the sync workers that write ownership rows are paused for the organization (no per-organization lease exists for the tool to take)")
	quietSeconds := flags.Int("quiet-seconds", 60, "with --apply: refuse while a row of the organization's ownership tables was written within this many seconds (0 turns the check off)")
	timeout := flags.Duration("timeout", 10*time.Minute, "bounds the read-and-plan phase of a compaction run (every table and organization); the run writes only after every plan finished, so on a timeout it exits non-zero with ownership_compaction_timeout and has written nothing (--restore-run does not use it)")
	progressEvery := flags.Int("progress-every", 5000, "print a counts-only progress line to stderr every this many rows of each plan phase (0 turns it off)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || *orgStdin == *allOrgs || (*apply && *dryRun) || *batchSize < 1 || *quietSeconds < 0 ||
		*timeout <= 0 || *progressEvery < 0 || !mutation.valid(!*apply) {
		return writeError(stderr, "invalid_request")
	}
	org, scope := "", "*"
	if *orgStdin {
		var code int
		if org, code = resolveOrgFlag(runtime, "", true, stderr); code != 0 {
			return code
		}
		scope = org
	}
	options := providersync.OwnershipCompactionOptions{AllOrgs: *allOrgs, BatchSize: *batchSize, Apply: *apply,
		WorkersPaused: *workersPaused, QuietSeconds: *quietSeconds, PlanTimeout: *timeout, ProgressEvery: *progressEvery}
	if *progressEvery > 0 {
		progress := json.NewEncoder(stderr)
		options.Progress = func(line providersync.OwnershipCompactionProgress) {
			_ = progress.Encode(map[string]any{"progress": line})
		}
	}
	if org != "" {
		options.Orgs = []string{org}
	}
	perform := func(ctx context.Context) int {
		if *apply && !*workersPaused {
			return writeError(stderr, "ownership_compaction_workers_not_paused")
		}
		if runtime.lookup == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
		if err != nil {
			return writeConfigError(stderr, err)
		}
		logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
		conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		defer func() { _ = conn.Close() }()
		var outcome providersync.OwnershipCompactionOutcome
		key := "compact_ownership_intervals"
		if *restoreRun != "" {
			key = "restore_ownership_compaction"
			outcome, err = providersync.RestoreOwnershipCompaction(ctx, conn, *restoreRun, options)
		} else {
			outcome, err = providersync.CompactOwnershipIntervals(ctx, conn, options)
		}
		if err != nil {
			// The report so far goes to stdout so that an operator sees how far
			// the run got; the error is a fixed code, never the driver text.
			_ = writeResult(stdout, stderr, map[string]any{key: outcome, "error": ownershipCompactionErrorCode(err)})
			return writeError(stderr, ownershipCompactionErrorCode(err))
		}
		return writeResult(stdout, stderr, map[string]any{key: outcome})
	}
	if !*apply {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", scope, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", scope, false, perform)
}

// dispatchProvidersyncDrainRemovedDependencies handles `providersync
// drain-removed-dependencies` (CHAOS-9706): a data step that deletes the
// blocking rows of work_item_dependencies that the provider no longer reports
// (the end rule of the blocked intervals) and that were last seen before the
// retention. It DELETES rows, so it is dry unless --apply is given; the dry
// run reads, plans, proves that every interval inside the retention is the
// same without the rows, and reports. --restore-run puts the rows of an
// earlier run back from the backup table (also dry by default). The
// organization comes from stdin (--org-stdin) or the verb takes every
// organization (--all-orgs); the output holds counts only.
func dispatchProvidersyncDrainRemovedDependencies(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync drain-removed-dependencies")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	allOrgs := flags.Bool("all-orgs", false, "drain every organization that holds a blocking row")
	retainDays := flags.Int("retain-days", providersync.WorkItemDependencyDrainDefaultRetainDays, fmt.Sprintf("keep every removed row last seen within this many days (floor %d)", providersync.WorkItemDependencyDrainMinRetainDays))
	apply := flags.Bool("apply", false, "write: back up and delete the drainable rows. EXCEPTION to the house pattern (the sibling verbs write unless --dry-run is given): this verb deletes rows, so it is dry unless --apply is given")
	dryRun := flags.Bool("dry-run", false, "the default, accepted for the habit of the other verbs; refused together with --apply")
	restoreRun := flags.String("restore-run", "", "put the rows of this earlier run back from its backup table (with --apply; without it, counts only)")
	workersPaused := flags.Bool("workers-paused", false, "required with --apply: the statement that the sync workers that write work_item_dependencies are paused (no per-organization lease exists for the tool to take)")
	quietSeconds := flags.Int("quiet-seconds", 60, "with --apply: refuse while a part of work_item_dependencies or work_items was modified within this many seconds (0 turns the check off)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || *orgStdin == *allOrgs || (*apply && *dryRun) || *quietSeconds < 0 ||
		*retainDays < providersync.WorkItemDependencyDrainMinRetainDays || !mutation.valid(!*apply) {
		return writeError(stderr, "invalid_request")
	}
	org, scope := "", "*"
	if *orgStdin {
		var code int
		if org, code = resolveOrgFlag(runtime, "", true, stderr); code != 0 {
			return code
		}
		scope = org
	}
	options := providersync.WorkItemDependencyDrainOptions{AllOrgs: *allOrgs, RetainDays: *retainDays, Apply: *apply,
		WorkersPaused: *workersPaused, QuietSeconds: *quietSeconds}
	if org != "" {
		options.Orgs = []string{org}
	}
	perform := func(ctx context.Context) int {
		if *apply && !*workersPaused {
			return writeError(stderr, "work_item_dependency_drain_workers_not_paused")
		}
		if runtime.lookup == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
		if err != nil {
			return writeConfigError(stderr, err)
		}
		logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
		conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		defer func() { _ = conn.Close() }()
		var outcome providersync.WorkItemDependencyDrainOutcome
		key := "drain_removed_dependencies"
		if *restoreRun != "" {
			key = "restore_removed_dependencies"
			outcome, err = providersync.RestoreWorkItemDependencyDrain(ctx, conn, *restoreRun, options)
		} else {
			outcome, err = providersync.DrainWorkItemDependencies(ctx, conn, options)
		}
		if err != nil {
			// The report so far goes to stdout so that an operator sees how far the run got; the error is a
			// fixed code, never the driver text.
			_ = writeResult(stdout, stderr, map[string]any{key: outcome, "error": workItemDependencyDrainErrorCode(err)})
			return writeError(stderr, workItemDependencyDrainErrorCode(err))
		}
		return writeResult(stdout, stderr, map[string]any{key: outcome})
	}
	if !*apply {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionProvidersyncCleanup, "organization", scope, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncCleanup, "organization", scope, false, perform)
}

// workItemDependencyDrainErrorCode names why a drain run stopped, with a fixed code. Nothing of the error text is
// printed: it can hold ids.
func workItemDependencyDrainErrorCode(err error) string {
	switch {
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainDifferential):
		return "work_item_dependency_drain_differential_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainBackup):
		return "work_item_dependency_drain_backup_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainReadback):
		return "work_item_dependency_drain_readback_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainMutation):
		return "work_item_dependency_drain_mutation_failed"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainNotPaused):
		return "work_item_dependency_drain_workers_not_paused"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainWritesActive):
		return "work_item_dependency_drain_writes_active"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainTable):
		return "work_item_dependency_drain_table_unexpected"
	case errors.Is(err, providersync.ErrWorkItemDependencyDrainRetention):
		return "work_item_dependency_drain_retention_below_floor"
	default:
		return "work_item_dependency_drain_failed"
	}
}

// ownershipCompactionErrorCode names why a compaction run stopped, with a fixed
// code. Nothing of the error text is printed: it can hold ids.
func ownershipCompactionErrorCode(err error) string {
	switch {
	case errors.Is(err, providersync.ErrOwnershipCompactionDifferential):
		return "ownership_compaction_differential_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionBackup):
		return "ownership_compaction_backup_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionReadback):
		return "ownership_compaction_readback_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionMutation):
		return "ownership_compaction_mutation_failed"
	case errors.Is(err, providersync.ErrOwnershipCompactionNotPaused):
		return "ownership_compaction_workers_not_paused"
	case errors.Is(err, providersync.ErrOwnershipCompactionWritesActive):
		return "ownership_compaction_writes_active"
	case errors.Is(err, providersync.ErrOwnershipCompactionTable):
		return "ownership_compaction_table_unexpected"
	case errors.Is(err, providersync.ErrOwnershipCompactionTimeout):
		return "ownership_compaction_timeout"
	default:
		return "ownership_compaction_failed"
	}
}

// runProvidersyncCleanup opens ClickHouse and runs one providersync cleanup,
// printing its outcome under key.
func runProvidersyncCleanup(
	ctx context.Context, runtime *operatorRuntime, stdout, stderr io.Writer, key string,
	cleanup func(context.Context, clickhousedriver.Conn) (any, error),
) int {
	if runtime.lookup == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
	if err != nil {
		return writeConfigError(stderr, err)
	}
	logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
	conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
	if err != nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	defer func() { _ = conn.Close() }()
	outcome, err := cleanup(ctx, conn)
	if errors.Is(err, providersync.ErrJiraKeyProjectCleanupNoNativeRows) {
		return writeError(stderr, "no_native_jira_project_rows")
	}
	if err != nil {
		return writeServiceError(stderr, err)
	}
	return writeResult(stdout, stderr, map[string]any{key: outcome})
}

// dispatchProvidersyncRetireStaleLinearProjectOwnership handles `providersync
// retire-stale-linear-project-ownership` (CHAOS-4548): a ONE-TIME,
// operator-invoked cleanup that physically deletes every
// team_project_ownership row for a REAL Linear project (project_id is the
// provider UUID) that still carries the historical team-key project_key
// stamp (written by every sync cycle before CHAOS-4530's writer fix). Pure
// hygiene, not a correctness fix: acr's projectOwnershipJoinSQL only ever
// matches a `projects` row through project_key, and every real Linear
// project's project_key has been NULL since CHAOS-4530, so these rows were
// never reachable through that join; the project_id-keyed readers
// (loadTeamRepoOwnershipProjectLinks, load_team_attribution_context) never
// select project_key at all. providersync.RetireStaleLinearProjectOwnershipRows
// does the actual work and explicitly excludes the
// {org_id}:linear:{team_key} pseudo-identity row -- CHAOS-4560's still-open
// concern, not this verb's. Mirrors `providersync
// retire-linear-pseudo-projects`'s shape exactly (lazy CLICKHOUSE_URI
// resolution, --org/--dry-run, quiet invalid_request on any malformed
// input, authorize before anything ClickHouse-related is attempted).
func dispatchProvidersyncRetireStaleLinearProjectOwnership(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("providersync retire-stale-linear-project-ownership")
	org := flags.String("org", "", "organization id (uuid) -- omit to run across every org")
	dryRun := flags.Bool("dry-run", false, "report which stale team_project_ownership rows would be deleted, across every org unless --org scopes it, without deleting anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	// An explicitly-provided EMPTY --org (e.g. `--org "$UNSET_VAR"` from a
	// caller's shell scripting mistake) must never be silently treated the
	// same as omitting the flag entirely (codex review, 2026-08-30, P1):
	// this is a physically destructive command, and the difference between
	// "operator omitted --org on purpose" and "operator's script passed an
	// empty value by accident" must not collapse into the same global-scope
	// outcome. flags.Visit only reports flags Parse actually saw on the
	// command line, so this distinguishes the two cases the default value
	// alone cannot.
	orgFlagWasSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "org" {
			orgFlagWasSet = true
		}
	})
	if orgFlagWasSet && *org == "" {
		return writeError(stderr, "invalid_request")
	}
	// Canonicalize, never pass the raw flag value onward (same reasoning as
	// retire-linear-pseudo-projects): ClickHouse's org_id comparison is
	// case-sensitive string equality, so an uppercase --org would otherwise
	// silently match zero rows.
	scopedOrg := ""
	if *org != "" {
		parsedOrg, err := uuid.Parse(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		scopedOrg = parsedOrg.String()
	}
	if runtime.service == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	authorizeResource := scopedOrg
	if authorizeResource == "" {
		authorizeResource = "*"
	}
	// Authorized BEFORE anything ClickHouse-related is even attempted, dry-run
	// included -- the same gate retire-linear-pseudo-projects uses; the delete
	// itself then runs through auditedWrite.
	if err := runtime.service.Authorize(ctx, runtime.principal, joboperator.ActionProvidersyncOwnershipCleanup, "organization", authorizeResource); err != nil {
		return writeServiceError(stderr, err)
	}
	run := func(ctx context.Context) int {
		return runProvidersyncCleanup(ctx, runtime, stdout, stderr, "retire_stale_linear_project_ownership",
			func(ctx context.Context, conn clickhousedriver.Conn) (any, error) {
				return providersync.RetireStaleLinearProjectOwnershipRows(ctx, conn, scopedOrg, *dryRun)
			})
	}
	if *dryRun {
		return run(ctx)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionProvidersyncOwnershipCleanup, "organization", authorizeResource, run)
}
