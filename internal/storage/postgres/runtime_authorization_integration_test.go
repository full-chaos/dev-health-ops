//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	runtimeAuthorizationDomainPass = "runtime_authorization_domain_password"
	runtimeAuthorizationQueuePass  = "runtime_authorization_queue_password"
)

func TestRuntimeAuthorizationBindsSeparateLeastPrivilegeRolePools(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closePostgresInstance(t, instance)

	// CREATE ROLE is cluster-scoped, not database-scoped -- a scratch
	// database does not isolate it (CHAOS-4661). Every role this test
	// creates -- the two runtime pool roles and the three capability probe
	// roles further down -- is suffixed from this call's own database
	// identity so two successive runs, and two concurrent lanes, never
	// collide on a CREATE ROLE.
	dbName, err := containers.DatabaseName(instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	runtimeAuthorizationDomainRole, err := containers.RoleName("runtime_authorization_domain", instance)
	if err != nil {
		t.Fatal(err)
	}
	runtimeAuthorizationQueueRole, err := containers.RoleName("runtime_authorization_queue", instance)
	if err != nil {
		t.Fatal(err)
	}
	semanticCapabilityRole, err := containers.RoleName("runtime_authorization_semantic_capability", instance)
	if err != nil {
		t.Fatal(err)
	}
	elevatedRole, err := containers.RoleName("runtime_authorization_elevated", instance)
	if err != nil {
		t.Fatal(err)
	}
	riverCapabilityRole, err := containers.RoleName("runtime_authorization_river_capability", instance)
	if err != nil {
		t.Fatal(err)
	}

	admin := openPostgresPool(t, ctx, instance.URI)
	defer admin.Close()
	defer containers.DropRole(admin, runtimeAuthorizationDomainRole, t.Logf)
	defer containers.DropRole(admin, runtimeAuthorizationQueueRole, t.Logf)
	defer containers.DropRole(admin, semanticCapabilityRole, t.Logf)
	defer containers.DropRole(admin, elevatedRole, t.Logf)
	defer containers.DropRole(admin, riverCapabilityRole, t.Logf)
	for _, statement := range []string{
		"REVOKE TEMPORARY ON DATABASE " + dbName + " FROM PUBLIC",
		"REVOKE CREATE ON SCHEMA public FROM PUBLIC",
		"CREATE TABLE public.runtime_semantic_probe (id bigserial PRIMARY KEY, value text NOT NULL)",
		"CREATE TABLE public.integrations (id bigint PRIMARY KEY)",
		"CREATE TABLE public.integration_sources (id bigint PRIMARY KEY)",
		"CREATE TABLE public.integration_datasets (id bigint PRIMARY KEY)",
		"CREATE TABLE public.integration_credentials (id bigint PRIMARY KEY, is_active boolean, updated_at timestamptz, last_test_at timestamptz, last_test_success boolean, last_test_error text)",
		"CREATE TABLE public.provider_oauth_credentials (id bigint PRIMARY KEY)",
		"CREATE TABLE public.github_app_installations (id bigint PRIMARY KEY, installation_id bigint, account_login text, account_type text, org_id text, suspended_at timestamptz, created_at timestamptz, updated_at timestamptz)",
		"CREATE TABLE public.webhook_sync_requests (delivery_id bigint PRIMARY KEY, org_id text, sync_config_id uuid, mode text, source_ids text[], scheduled_for timestamptz, created_at timestamptz, attempts int, next_attempt_at timestamptz, last_error text, refused_at timestamptz, refused_reason text, minted_at timestamptz, occurrence_id text)",
		"CREATE TABLE public.provider_oauth_revocations (id bigint PRIMARY KEY)",
		"CREATE TABLE public.sync_runs (id bigint PRIMARY KEY)",
		// worker_job_routes is coordinator-exclusive under the Option B split
		// (role-partition manifest, removed in e23ede618; see git history at
		// eda2d6b91) — created but never granted to the domain role here.
		"CREATE TABLE public.worker_job_routes (id bigint PRIMARY KEY)",
		"CREATE TABLE public.sync_run_units (id bigint PRIMARY KEY, state text)",
		// CHAOS-4114: the executed-proof ledger joined domainPosture's manifest
		// (migration 0109). Every domain GRANT is wrapped in a to_regclass guard,
		// so a venue that never CREATEs it silently skips the grant and
		// CheckDomainAuthorization then fails closed with an opaque readiness
		// error naming neither the table nor this venue.
		`CREATE TABLE public.sync_executed_proof_ledger (
			provider text NOT NULL,
			dataset_key text NOT NULL,
			attempted_at timestamptz NOT NULL,
			proven_at timestamptz,
			PRIMARY KEY (provider, dataset_key),
			CONSTRAINT ck_sync_executed_proof_ledger_provider_normalized
				CHECK (provider = lower(provider) AND btrim(provider) <> ''),
			CONSTRAINT ck_sync_executed_proof_ledger_dataset_normalized
				CHECK (dataset_key = lower(dataset_key) AND btrim(dataset_key) <> '')
		)`,
		"CREATE TABLE public.sync_run_unit_effect_snapshots (id bigint PRIMARY KEY, state text)",
		"CREATE TABLE public.sync_run_unit_chunk_checkpoints (id bigint PRIMARY KEY)",
		"CREATE TABLE public.sync_run_unit_effect_chunks (id bigint PRIMARY KEY)",
		"CREATE TABLE public.sync_watermarks (id bigint PRIMARY KEY, state text)",
		"CREATE TABLE public.worker_job_outbox (id uuid PRIMARY KEY, state text NOT NULL)",
		"CREATE TABLE public.worker_job_delivery_abandonments (dedupe_key text PRIMARY KEY)",
		"CREATE TABLE public.worker_job_completion_fences (completion_key text PRIMARY KEY)",
		"CREATE TABLE public.sync_configurations (id bigint PRIMARY KEY, last_sync_at timestamptz, last_sync_success boolean, last_sync_error text, last_sync_stats json)",
		"CREATE TABLE public.scheduled_jobs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.scheduled_report_occurrences (occurrence_id text PRIMARY KEY)",
		// CHAOS-4209: the CHAOS-4175 native reference-discovery and
		// finalize_sync_run ports run on pools.Domain and write these, so
		// domainPosture() now requires them on the domain side. The coordinator
		// keeps its own, unchanged declarations for the first two.
		"CREATE TABLE public.sync_run_reference_discoveries (id uuid PRIMARY KEY)",
		"CREATE TABLE public.sync_run_post_dispatches (id uuid PRIMARY KEY, post_sync_outcome text NULL, post_sync_committed_at timestamptz NULL)",
		"CREATE TABLE public.org_activity (org_id uuid PRIMARY KEY, has_data boolean NOT NULL, computed_at timestamptz, refreshed_at timestamptz NOT NULL)",
		"CREATE TABLE public.sync_run_cancel_requests (id uuid PRIMARY KEY, org_id uuid NOT NULL, sync_run_id uuid NOT NULL, backfill_job_id uuid, requested_by uuid, requested_at timestamptz NOT NULL, status text NOT NULL DEFAULT 'pending', claimed_at timestamptz, attempts integer NOT NULL DEFAULT 0, outcome text, error_code text, completed_at timestamptz)",
		"CREATE TABLE public.sync_compute_checkpoints (id uuid PRIMARY KEY, org_id text, sync_run_id uuid, sync_run_unit_id uuid, source_id uuid, provider text, dataset_key text, compute_type text, status text, window_start timestamptz, window_end timestamptz, checkpointed_at timestamptz, metadata json, created_at timestamptz, updated_at timestamptz)",
		"CREATE TABLE public.job_runs (id uuid PRIMARY KEY)",
		"CREATE TABLE public.backfill_jobs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.sync_coverage_projections (id bigint PRIMARY KEY)",
		"CREATE TABLE public.organizations (id bigint PRIMARY KEY)",
		"CREATE TABLE public.users (id bigint PRIMARY KEY, email text, full_name text)",
		"CREATE TABLE public.memberships (id uuid PRIMARY KEY, user_id uuid NOT NULL, org_id uuid NOT NULL, role text NOT NULL DEFAULT 'member', invited_by_id uuid, joined_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now())",
		"CREATE TABLE public.audit_logs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.remaining_metric_runs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.remaining_metric_partitions (id bigint PRIMARY KEY)",
		"CREATE TABLE public.work_graph_execution_requests (id bigint PRIMARY KEY)",
		"CREATE TABLE public.work_graph_execution_ledger (id bigint PRIMARY KEY)",
		"CREATE TABLE public.sync_dispatch_outbox (id uuid PRIMARY KEY, state text NOT NULL)",
		"CREATE TABLE public.sync_dispatch_transport_routes (kind text PRIMARY KEY, generation bigint NOT NULL)",
		// CHAOS-3033 Option B manifest additions — domain-exclusive tables
		// (role-partition manifest, removed in e23ede618; see git history at eda2d6b91).
		"CREATE TABLE public.billing_notifications (id bigint PRIMARY KEY)",
		"CREATE TABLE public.daily_metrics_partitions (id bigint PRIMARY KEY)",
		"CREATE TABLE public.daily_metrics_runs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.daily_metrics_finalize_redrive_events (id uuid PRIMARY KEY)",
		"CREATE TABLE public.daily_metrics_partition_recompute_events (id uuid PRIMARY KEY)",
		"CREATE TABLE public.metric_compatibility_executions (id uuid PRIMARY KEY)",
		"CREATE TABLE public.external_ingest_batch_payloads (id bigint PRIMARY KEY)",
		"CREATE TABLE public.external_ingest_batches (id bigint PRIMARY KEY)",
		"CREATE TABLE public.external_ingest_recompute_jobs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.external_ingest_rejections (id bigint PRIMARY KEY)",
		"CREATE TABLE public.external_ingest_tokens (id bigint PRIMARY KEY, org_id text, source_id bigint, scopes text[], expires_at timestamptz, revoked_at timestamptz, token_hash text)",
		"CREATE TABLE public.external_ingest_sources (id bigint PRIMARY KEY)",
		"CREATE TABLE public.feature_flags (id bigint PRIMARY KEY)",
		"CREATE TABLE public.org_feature_overrides (id bigint PRIMARY KEY)",
		"CREATE TABLE public.org_licenses (id bigint PRIMARY KEY)",
		"CREATE TABLE public.byo_llm_budget_reservations (id uuid PRIMARY KEY, status text, input_tokens integer, output_tokens integer, cached_input_tokens integer, actual_micro_usd bigint, reconciled_at timestamptz)",
		// domainPosture's RequiredFunctions: a SECURITY DEFINER shell with
		// EXECUTE revoked from PUBLIC, as pgmigrate 0156 and 0158 create them.
		"CREATE FUNCTION public.categorize_byo_opted_in(p_org_id text) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS 'SELECT false'",
		"REVOKE ALL ON FUNCTION public.categorize_byo_opted_in(text) FROM PUBLIC",
		"CREATE FUNCTION public.categorize_byo_settings(p_org_id text) RETURNS TABLE (org_id text, category text, key text, value text, is_encrypted boolean, updated_at timestamptz) LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS 'SELECT NULL::text, NULL::text, NULL::text, NULL::text, NULL::boolean, NULL::timestamptz WHERE false'",
		"REVOKE ALL ON FUNCTION public.categorize_byo_settings(text) FROM PUBLIC",
		// CHAOS-4175 family 3's DispatchGuard total-cap read dual-granted this
		// table; see the doc comment above domainPosture().
		"CREATE TABLE public.tier_limits (id bigint PRIMARY KEY)",
		"CREATE TABLE public.dev_conversations (id uuid PRIMARY KEY)",
		"CREATE TABLE public.dev_conversation_tombstones (id uuid PRIMARY KEY)",
		"CREATE TABLE public.provider_rate_limit_observations (id bigint PRIMARY KEY)",
		"CREATE TABLE public.report_runs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.saved_reports (id bigint PRIMARY KEY)",
		"CREATE TABLE public.webhook_deliveries (id bigint PRIMARY KEY)",
		"CREATE TABLE public.worker_job_runs (id bigint PRIMARY KEY)",
		"CREATE TABLE public.worker_concurrency_leases (id bigint PRIMARY KEY)",
		"CREATE TABLE public.worker_instances (instance_id uuid PRIMARY KEY)",
		"CREATE TABLE public.worker_posture_manifest_applied (manifest_digest text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now(), migrate_build text NOT NULL)",
		"CREATE TABLE public.alembic_version (version_num varchar(32) PRIMARY KEY)",
		"CREATE SCHEMA river",
		"CREATE TABLE river.river_job (id bigserial PRIMARY KEY, state text NOT NULL)",
		"CREATE FUNCTION river.runtime_probe() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
		"REVOKE ALL ON FUNCTION river.runtime_probe() FROM PUBLIC",
		"CREATE FUNCTION public.runtime_public_probe() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
		"REVOKE ALL ON FUNCTION public.runtime_public_probe() FROM PUBLIC",
		"CREATE ROLE " + runtimeAuthorizationDomainRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + runtimeAuthorizationDomainPass + "'",
		"CREATE ROLE " + runtimeAuthorizationQueueRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + runtimeAuthorizationQueuePass + "'",
		"GRANT CONNECT ON DATABASE " + dbName + " TO " + runtimeAuthorizationDomainRole + ", " + runtimeAuthorizationQueueRole,
		"GRANT USAGE ON SCHEMA public TO " + runtimeAuthorizationDomainRole + ", " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.alembic_version, public.integrations, public.integration_credentials, public.sync_dispatch_transport_routes, public.feature_flags, public.org_feature_overrides, public.scheduled_report_occurrences, public.organizations, public.billing_notifications, public.external_ingest_sources, public.org_licenses, public.byo_llm_budget_reservations, public.tier_limits, public.webhook_deliveries TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT (id, email, full_name) ON TABLE public.users TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT (user_id, org_id, role, created_at) ON TABLE public.memberships TO " + runtimeAuthorizationDomainRole,
		"GRANT EXECUTE ON FUNCTION public.categorize_byo_opted_in(text) TO " + runtimeAuthorizationDomainRole,
		"GRANT EXECUTE ON FUNCTION public.categorize_byo_settings(text) TO " + runtimeAuthorizationDomainRole,
		"GRANT INSERT ON TABLE public.byo_llm_budget_reservations TO " + runtimeAuthorizationDomainRole,
		"GRANT UPDATE (status, input_tokens, output_tokens, cached_input_tokens, actual_micro_usd, reconciled_at) ON TABLE public.byo_llm_budget_reservations TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE ON TABLE public.scheduled_jobs TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE ON TABLE public.provider_oauth_credentials TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.github_app_installations TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT ON TABLE public.webhook_sync_requests TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE, DELETE ON TABLE public.provider_oauth_revocations TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.integration_sources, public.integration_datasets, public.sync_runs, public.sync_run_units TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE ON TABLE public.report_runs, public.saved_reports TO " + runtimeAuthorizationDomainRole,
		// CHAOS-4209: observeTerminalSyncRun terminalizes the backfill and
		// job_run rows a finished sync run owns. UPDATE only -- the domain
		// worker never opens either kind of row.
		"GRANT SELECT, UPDATE ON TABLE public.backfill_jobs, public.job_runs TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.sync_coverage_projections TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.sync_executed_proof_ledger, public.sync_dispatch_outbox, public.remaining_metric_runs, public.remaining_metric_partitions, public.work_graph_execution_requests, public.work_graph_execution_ledger, public.daily_metrics_partitions, public.daily_metrics_runs, public.daily_metrics_finalize_redrive_events, public.worker_job_runs TO " + runtimeAuthorizationDomainRole,
		// CHAOS-6622: the Jira rename watermark move deletes the superseded row.
		"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.sync_watermarks TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT ON TABLE public.daily_metrics_partition_recompute_events TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE ON TABLE public.metric_compatibility_executions TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.worker_concurrency_leases TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.worker_instances TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT ON TABLE public.worker_posture_manifest_applied TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT ON TABLE public.worker_job_outbox, public.external_ingest_rejections, public.audit_logs TO " + runtimeAuthorizationDomainRole,
		// CHAOS-5296: see domain_authorization_integration_test.go's twin line.
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.external_ingest_recompute_jobs TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, DELETE ON TABLE public.external_ingest_batch_payloads TO " + runtimeAuthorizationDomainRole,
		// The domain role needs DELETE but explicitly NOT UPDATE here:
		// PostgreSQL treats FOR UPDATE/FOR SHARE as UPDATE-class, and the
		// snapshot read-back must never be able to take a row lock.
		"GRANT SELECT, INSERT, DELETE ON TABLE public.sync_run_unit_effect_snapshots TO " + runtimeAuthorizationDomainRole,
		// Chunked provider persistence (migration 0102) -- see the matching note
		// in domain_authorization_integration_test.go.
		"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.sync_run_unit_chunk_checkpoints TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.sync_run_unit_effect_chunks TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT ON TABLE public.dev_conversation_tombstones TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE, DELETE ON TABLE public.dev_conversations, public.external_ingest_batches, public.provider_rate_limit_observations TO " + runtimeAuthorizationDomainRole,
		"GRANT INSERT ON TABLE public.provider_rate_limit_observations TO " + runtimeAuthorizationDomainRole,
		// CHAOS-4209 and CHAOS-4215. sync_configurations: SELECT plus UPDATE of the
		// four last_sync_* columns stampCanonicalSyncConfig writes; the discovery
		// ledger gains INSERT+UPDATE; the post-dispatch ledger gains INSERT; the
		// compute checkpoint gets a column INSERT and no SELECT. Each set is
		// exactly what domainPosture() declares -- a venue granting more or less
		// than the manifest fails CheckDomainAuthorization in both directions.
		"GRANT SELECT ON TABLE public.sync_configurations TO " + runtimeAuthorizationDomainRole,
		"GRANT UPDATE (last_sync_at, last_sync_success, last_sync_error, last_sync_stats) ON TABLE public.sync_configurations TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.sync_run_reference_discoveries TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT ON TABLE public.sync_run_post_dispatches TO " + runtimeAuthorizationDomainRole,
		"GRANT INSERT (id, org_id, sync_run_id, sync_run_unit_id, source_id, provider, dataset_key, compute_type, status, window_start, window_end, checkpointed_at, metadata, created_at, updated_at) ON TABLE public.sync_compute_checkpoints TO " + runtimeAuthorizationDomainRole,
		"GRANT UPDATE (post_sync_outcome, post_sync_committed_at) ON TABLE public.sync_run_post_dispatches TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, INSERT, UPDATE ON TABLE public.org_activity TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE ON TABLE public.sync_run_cancel_requests TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT (completion_key), INSERT (completion_key) ON TABLE public.worker_job_completion_fences TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT (id, org_id, source_id, scopes, expires_at, revoked_at) ON TABLE public.external_ingest_tokens TO " + runtimeAuthorizationDomainRole,
		"GRANT UPDATE (is_active, updated_at, last_test_at, last_test_success, last_test_error) ON TABLE public.integration_credentials TO " + runtimeAuthorizationDomainRole,
		"GRANT SELECT, UPDATE, DELETE ON TABLE public.worker_job_outbox TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT, INSERT ON TABLE public.worker_job_delivery_abandonments TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT, UPDATE, DELETE ON TABLE public.worker_job_completion_fences TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT, UPDATE ON TABLE public.sync_dispatch_outbox TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.sync_dispatch_transport_routes TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.sync_runs TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.sync_run_units TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.daily_metrics_runs TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.daily_metrics_partitions TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT ON TABLE public.work_graph_execution_requests TO " + runtimeAuthorizationQueueRole,
		"GRANT USAGE ON SCHEMA river TO " + runtimeAuthorizationQueueRole,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA river TO " + runtimeAuthorizationQueueRole,
		"GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA river TO " + runtimeAuthorizationQueueRole,
		"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA river TO " + runtimeAuthorizationQueueRole,
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	domain := openPostgresPool(t, ctx, postgresRoleURI(t, instance.URI, runtimeAuthorizationDomainRole, runtimeAuthorizationDomainPass))
	defer domain.Close()
	queue := openPostgresPool(t, ctx, postgresRoleURI(t, instance.URI, runtimeAuthorizationQueueRole, runtimeAuthorizationQueuePass))
	defer queue.Close()

	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization failed: %v", err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization failed: %v", err)
	}
	if _, err := queue.Exec(ctx, "INSERT INTO public.worker_job_delivery_abandonments (dedupe_key) VALUES ('report.run:abandoned')"); err != nil {
		t.Fatalf("queue cannot preserve minimal delivery-abandonment evidence: %v", err)
	}
	if _, err := queue.Exec(ctx, "UPDATE public.worker_job_delivery_abandonments SET dedupe_key=dedupe_key"); err == nil {
		t.Fatal("queue unexpectedly mutates delivery-abandonment evidence")
	}
	if _, err := queue.Exec(ctx, "DELETE FROM public.worker_job_delivery_abandonments"); err == nil {
		t.Fatal("queue unexpectedly deletes delivery-abandonment evidence")
	}
	if _, err := domain.Exec(ctx, "INSERT INTO public.sync_run_units (id, state) VALUES (1, 'planned')"); err != nil {
		t.Fatalf("domain materializer cannot insert sync-run-unit state: %v", err)
	}
	_, err = queue.Exec(ctx, "INSERT INTO public.sync_run_units (id, state) VALUES (2, 'forbidden')")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("queue domain materializer write-boundary error = %v, want 42501 insufficient_privilege", err)
	}
	if _, err := queue.Exec(ctx, "SELECT id FROM public.sync_run_units LIMIT 1"); err != nil {
		t.Fatalf("queue cannot read sync-run-unit recovery state: %v", err)
	}
	// CHAOS-3997: the strand sweep reads these on the queue pool and must never
	// be able to write them. The tables already existed in this fixture; what
	// was missing were the queue-role GRANTs, which is why the posture check
	// failed closed here. Asserted behaviourally, not just by posture.
	if _, err := queue.Exec(ctx, "SELECT id FROM public.daily_metrics_partitions LIMIT 1"); err != nil {
		t.Fatalf("queue role cannot read daily_metrics_partitions: %v", err)
	}
	if _, err := queue.Exec(ctx, "SELECT id FROM public.work_graph_execution_requests LIMIT 1"); err != nil {
		t.Fatalf("queue role cannot read work_graph_execution_requests: %v", err)
	}
	if _, err := queue.Exec(ctx, "UPDATE public.work_graph_execution_requests SET id = id"); err == nil {
		t.Fatal("queue role unexpectedly writes work-graph execution state")
	}
	if _, err := queue.Exec(ctx, "UPDATE public.daily_metrics_partitions SET id = id"); err == nil {
		t.Fatal("queue role unexpectedly writes daily-metrics partition state")
	}
	if _, err := queue.Exec(ctx, "UPDATE public.sync_run_units SET state = state"); err == nil {
		t.Fatal("queue unexpectedly mutates sync-run-unit recovery state")
	}
	if _, err := admin.Exec(ctx, "GRANT TEMPORARY ON DATABASE "+dbName+" TO PUBLIC"); err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		name  string
		check func() error
	}{
		{name: "domain", check: func() error {
			return postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river")
		}},
		{name: "queue", check: func() error {
			return postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river")
		}},
	} {
		if err := check.check(); !errors.Is(err, postgresstore.ErrUnavailable) {
			t.Fatalf("%s authorization with ambient PUBLIC TEMPORARY error = %v, want ErrUnavailable", check.name, err)
		}
	}
	if _, err := admin.Exec(ctx, "REVOKE TEMPORARY ON DATABASE "+dbName+" FROM PUBLIC"); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization did not recover after revoking ambient PUBLIC TEMPORARY: %v", err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization did not recover after revoking ambient PUBLIC TEMPORARY: %v", err)
	}
	if _, err := queue.Exec(ctx, "INSERT INTO public.sync_dispatch_outbox (id, state) VALUES ('00000000-0000-4000-8000-000000000001', 'forbidden')"); err == nil {
		t.Fatal("queue unexpectedly inserts sync-dispatch outbox state")
	}
	if _, err := queue.Exec(ctx, "DELETE FROM public.sync_dispatch_outbox"); err == nil {
		t.Fatal("queue unexpectedly deletes sync-dispatch outbox state")
	}
	if _, err := queue.Exec(ctx, "UPDATE public.sync_dispatch_transport_routes SET generation = generation + 1"); err == nil {
		t.Fatal("queue unexpectedly mutates sync-dispatch routes")
	}
	if _, err := admin.Exec(ctx, "GRANT DELETE ON TABLE public.sync_dispatch_outbox TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue sync-outbox DELETE authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE DELETE ON TABLE public.sync_dispatch_outbox FROM "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT UPDATE ON TABLE public.sync_dispatch_transport_routes TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue route UPDATE authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE UPDATE ON TABLE public.sync_dispatch_transport_routes FROM "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(
		ctx,
		"GRANT UPDATE (generation) ON TABLE public.sync_dispatch_transport_routes TO "+runtimeAuthorizationQueueRole,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Exec(
		ctx,
		"UPDATE public.sync_dispatch_transport_routes SET generation = generation + 1",
	); err != nil {
		t.Fatalf("column-level route UPDATE grant was not effective: %v", err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue column-level route UPDATE authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(
		ctx,
		"REVOKE UPDATE (generation) ON TABLE public.sync_dispatch_transport_routes FROM "+runtimeAuthorizationQueueRole,
	); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization did not recover after revoking sync-dispatch excess grants: %v", err)
	}
	if _, err := admin.Exec(ctx, "GRANT UPDATE ON TABLE public.worker_job_outbox TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain outbox-mutation authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE UPDATE ON TABLE public.worker_job_outbox FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	// The completion-fence grant is column-scoped (SELECT/INSERT on
	// completion_key only, never completed_at). has_table_privilege cannot
	// see a column-level grant, so a naive reuse of the has_table_privilege
	// pattern here would silently accept a table-wide grant it never checked
	// for. Confirm the dedicated column-scoped check actually catches it.
	if _, err := admin.Exec(ctx, "GRANT SELECT ON TABLE public.worker_job_completion_fences TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain completion-fence table-wide-leakage authorization error = %v, want ErrUnavailable", err)
	}
	// REVOKE SELECT ON TABLE (whole-table form) revokes SELECT for this
	// grantee on this relation entirely — confirmed empirically — including
	// the pre-existing column-level SELECT (completion_key) grant, not just
	// the table-wide ACL entry just added. Restore the column-scoped grant
	// before asserting recovery, or this legitimately fails closed.
	if _, err := admin.Exec(ctx, "REVOKE SELECT ON TABLE public.worker_job_completion_fences FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT SELECT (completion_key) ON TABLE public.worker_job_completion_fences TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization did not recover after revoking completion-fence table-wide leakage: %v", err)
	}
	if _, err := admin.Exec(ctx, "GRANT TRUNCATE ON TABLE public.runtime_semantic_probe TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain destructive authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE TRUNCATE ON TABLE public.runtime_semantic_probe FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization did not recover after revoking excess grants: %v", err)
	}
	if _, err := admin.Exec(ctx, "GRANT MAINTAIN ON TABLE public.runtime_semantic_probe TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain MAINTAIN authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE MAINTAIN ON TABLE public.runtime_semantic_probe FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("mismatched domain role error = %v, want ErrUnavailable", err)
	}

	if _, err := admin.Exec(ctx, "GRANT SELECT ON TABLE public.runtime_semantic_probe TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("overprivileged queue authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE SELECT ON TABLE public.runtime_semantic_probe FROM "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization did not recover after revoking excess grant: %v", err)
	}
	if _, err := admin.Exec(ctx, "GRANT MAINTAIN ON TABLE public.worker_job_outbox TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue MAINTAIN authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE MAINTAIN ON TABLE public.worker_job_outbox FROM "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT SELECT ON TABLE public.alembic_version TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue Alembic authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE SELECT ON TABLE public.alembic_version FROM "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization did not recover after revoking Alembic access: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE FUNCTION public.runtime_queue_escape() RETURNS integer LANGUAGE sql AS 'SELECT 1'"); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue public-function authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE EXECUTE ON FUNCTION public.runtime_queue_escape() FROM PUBLIC"); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization did not recover after revoking public function execute: %v", err)
	}
	if _, err := admin.Exec(ctx, "GRANT EXECUTE ON FUNCTION public.runtime_queue_escape() TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain public-function authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE EXECUTE ON FUNCTION public.runtime_queue_escape() FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization did not recover after revoking public function execute: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE ROLE "+semanticCapabilityRole+" NOLOGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT SELECT ON TABLE public.runtime_semantic_probe TO "+semanticCapabilityRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "ALTER ROLE "+runtimeAuthorizationQueueRole+" NOINHERIT"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT "+semanticCapabilityRole+" TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue NOINHERIT capability membership error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE "+semanticCapabilityRole+" FROM "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); err != nil {
		t.Fatalf("queue authorization did not recover after revoking capability membership: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE ROLE "+elevatedRole+" NOLOGIN CREATEROLE"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT "+elevatedRole+" TO "+runtimeAuthorizationQueueRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckQueueAuthorization(ctx, queue, runtimeAuthorizationQueueRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("queue inherited elevated role error = %v, want ErrUnavailable", err)
	}

	if _, err := admin.Exec(ctx, "GRANT UPDATE ON TABLE public.alembic_version TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain Alembic authorization error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE UPDATE ON TABLE public.alembic_version FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization did not recover after revoking Alembic access: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE ROLE "+riverCapabilityRole+" NOLOGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT USAGE ON SCHEMA river TO "+riverCapabilityRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT SELECT ON TABLE river.river_job TO "+riverCapabilityRole); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "ALTER ROLE "+runtimeAuthorizationDomainRole+" NOINHERIT"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT "+riverCapabilityRole+" TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("domain NOINHERIT capability membership error = %v, want ErrUnavailable", err)
	}
	if _, err := admin.Exec(ctx, "REVOKE "+riverCapabilityRole+" FROM "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); err != nil {
		t.Fatalf("domain authorization did not recover after revoking capability membership: %v", err)
	}

	if _, err := admin.Exec(ctx, "GRANT USAGE ON SCHEMA river TO "+runtimeAuthorizationDomainRole); err != nil {
		t.Fatal(err)
	}
	if err := postgresstore.CheckDomainAuthorization(ctx, domain, runtimeAuthorizationDomainRole, "river"); !errors.Is(err, postgresstore.ErrUnavailable) {
		t.Fatalf("overprivileged domain authorization error = %v, want ErrUnavailable", err)
	}
}
