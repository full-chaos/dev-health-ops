package storedversion

import (
	"go/ast"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/teamkeytables"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// inScopeTables are the ReplacingMergeTree tables whose keys the invariant
// covers.
var inScopeTables = map[string]bool{
	"git_pull_requests": true, "git_pull_request_reviews": true, "git_commits": true,
	"deployments": true, "work_items": true, "repos": true, "identities": true,
}

// contractedWriters write an in-scope table under a stored-version contract;
// each package's own tests pin its inserts to its enumerated contracts.
var contractedWriters = map[string]astcensus.Row{
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes git_commits"): {
		Count: 1, Why: "external commit.v1",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes git_pull_requests"): {
		Count: 1, Why: "external pull_request.v1",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes git_pull_request_reviews"): {
		Count: 1, Why: "external review.v1",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes identities"): {
		Count: 1, Why: "external identity.v1",
	},
	astcensus.Key("internal/api/teamsidentity/store.go", "Store.insertIdentityRow", "writes identities"): {
		Count: 1, Why: "admin identity CRUD: CreateOrUpdateIdentity reads the current row (GetIdentity) and carries forward every field this write did not provide -- R1/R2 applied by hand rather than through storedversion.Contract, since the admin write's own IdentityWrite already distinguishes not-provided (nil) from provided (including empty)",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes repos"): {
		Count: 1, Why: "external repository.v1",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes work_items"): {
		Count: 1, Why: "external work_item.v1",
	},
	astcensus.Key("internal/providersync/stored_version.go", "<decl>", "writes git_pull_requests"): {
		Count: 1, Why: "provider sync pull requests",
	},
	astcensus.Key("internal/providersync/stored_version.go", "<decl>", "writes git_pull_request_reviews"): {
		Count: 1, Why: "provider sync reviews",
	},
	astcensus.Key("internal/providersync/github_work_items_direct_effects_clickhouse.go", "<decl>", "writes work_items"): {
		Count: 1, Why: "provider sync work items (github, gitlab, jira rows)",
	},
	astcensus.Key("internal/providersync/linear_work_items_effects.go", "<decl>", "writes work_items"): {
		Count: 1, Why: "provider sync linear work items",
	},
	astcensus.Key("internal/providersync/stored_version.go", "<decl>", "writes repos"): {
		Count: 1, Why: "provider sync repositories (github, gitlab)",
	},
	astcensus.Key("internal/providersync/stored_version.go", "<decl>", "writes git_commits"): {
		Count: 1, Why: "provider sync commits",
	},
	astcensus.Key("internal/providersync/stored_version.go", "<decl>", "writes deployments"): {
		Count: 1, Why: "provider sync deployments (github, gitlab)",
	},
	astcensus.Key("internal/localgit/stored_version.go", "<decl>", "writes repos"): {
		Count: 1, Why: "local sync repositories (dho sync git|prs|blame --provider local)",
	},
	astcensus.Key("internal/localgit/stored_version.go", "<decl>", "writes git_commits"): {
		Count: 1, Why: "local sync commits",
	},
	astcensus.Key("internal/localgit/stored_version.go", "<decl>", "writes git_pull_requests"): {
		Count: 1, Why: "local sync pull requests (inferred from merge commits and refs)",
	},
	astcensus.Key("internal/storedversion/repair.go", "<decl>", "writes git_pull_requests"): {
		Count: 1, Why: "kept-group repair (migration 166): one INSERT..SELECT of the FINAL row with a NULL lead filled from git_pull_request_kept, at the version + 1 ms; every other column is the FINAL row's (TestEveryKeptTableWriteRepairsItsKeys)",
	},
	astcensus.Key("internal/storedversion/repair.go", "<decl>", "writes deployments"): {
		Count: 1, Why: "kept-group repair (migration 166): one INSERT..SELECT of the FINAL row with a NULL merged_at filled, with its pull request pair, from deployment_kept, at the version + 1 ms; every other column is the FINAL row's",
	},
}

// outOfScopeWriters write operational_* tables: revisioned snapshots under
// their own ordering contract, outside the stored-version invariant.
var outOfScopeWriters = map[string]astcensus.Row{
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_alerts"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_escalation_policies"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_incident_notes"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_incident_responders"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_incident_timeline_events"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_incidents"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_on_call_assignments"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_on_call_schedules"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_service_repository_mappings"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_services"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_teams"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/streamhandlers/external_clickhouse.go", "externalInsertQuery", "writes operational_users"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/jira_incidents_effects_clickhouse.go", "<decl>", "writes operational_incidents"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/testsupport/opfixture/opfixture.go", "InsertIncident", "writes operational_incidents"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/testsupport/opfixture/opfixture.go", "InsertMapping", "writes operational_service_repository_mappings"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/gitlab_incidents_effects_clickhouse.go", "<decl>", "writes operational_services"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/gitlab_incidents_effects_clickhouse.go", "<decl>", "writes operational_service_repository_mappings"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_schedules_effects_clickhouse.go", "PagerDutySchedulesClickHouseEffects.WriteEffect", "writes operational_on_call_schedules"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_users_effects_clickhouse.go", "PagerDutyUsersClickHouseEffects.WriteEffect", "writes operational_users"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_business_services_effects_clickhouse.go", "PagerDutyBusinessServicesClickHouseEffects.WriteEffect", "writes operational_services"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_services_effects_clickhouse.go", "PagerDutyServicesClickHouseEffects.writeServicesSnapshot", "writes operational_services"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_services_effects_clickhouse.go", "PagerDutyServicesClickHouseEffects.writeMappingsSnapshot", "writes operational_service_repository_mappings"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_teams_effects_clickhouse.go", "PagerDutyTeamsClickHouseEffects.WriteEffect", "writes operational_teams"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_oncalls_effects_clickhouse.go", "PagerDutyOnCallsClickHouseEffects.WriteEffect", "writes operational_on_call_assignments"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_incidents_effects_clickhouse.go", "PagerDutyIncidentFamilyClickHouseEffects.writeIncidentRows", "writes operational_incidents"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_incidents_effects_clickhouse.go", "PagerDutyIncidentFamilyClickHouseEffects.writeAlertRows", "writes operational_alerts"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_incidents_effects_clickhouse.go", "PagerDutyIncidentFamilyClickHouseEffects.writeLogEntryRows", "writes operational_incident_timeline_events"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_incidents_effects_clickhouse.go", "PagerDutyIncidentFamilyClickHouseEffects.writeNoteRows", "writes operational_incident_notes"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_escalation_policies_effects_clickhouse.go", "PagerDutyEscalationPoliciesClickHouseEffects.WriteEffect", "writes operational_escalation_policies"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/providersync/pagerduty_incident_responders.go", "PagerDutyWebhookRespondersClickHouseEffects.writeResponderRows", "writes operational_incident_responders"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/operationalbackfill/write.go", "insertPrefix", "writes operational_incidents"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/operationalbackfill/write.go", "insertPrefix", "writes operational_alerts"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/operationalbackfill/write.go", "insertPrefix", "writes operational_on_call_schedules"): {
		Count: 1, Why: "operational",
	},
	astcensus.Key("internal/testsupport/crossorg/crossorg.go", "SeedRepos", "writes repos"): {
		Count: 1, Why: "test support: seeds repos rows into a throwaway testcontainers ClickHouse for the cross-org integration tests; no production binary imports it",
	},
	astcensus.Key("internal/testsupport/retractionseed/retractionseed.go", "seedTeams", "writes repos"): {
		Count: 1, Why: "test support: seeds repos rows into a throwaway ClickHouse for the retraction-row reader tests; no production binary imports it",
	},
}

// unresolvedWriters build the table name at run time; each names why it
// cannot write an in-scope table.
var unresolvedWriters = map[string]astcensus.Row{
	astcensus.Key("internal/providerfoundation/sinks.go", "DefaultClickHouseBatch", runTimeTableKind): {
		Count: 1, Why: "writes the normalized provider-entity schema (schema_version, dedupe_key, attributes_json), which no in-scope table has",
	},
	astcensus.Key("internal/audit/audit.go", "bumpRevision", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema append-only audit and outbox inserts and the per-aggregate revision counter (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/audit/audit.go", "insertAuditEvent", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema append-only audit and outbox inserts and the per-aggregate revision counter (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/audit/audit.go", "insertOutboxRow", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema append-only audit and outbox inserts and the per-aggregate revision counter (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/backfill.go", "Store.grantBackfillRole", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principal and user inserts of the users backfill (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/backfill.go", "Store.insertBackfill", runTimeTableKind): {
		Count: 3, Why: "PostgreSQL auth-schema principal and user inserts of the users backfill (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/backfill_orgs.go", "Store.insertMembership", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema membership insert and role update of the organizations and memberships backfill (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/identities.go", "Store.insertIdentity", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema identity inserts (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/identities.go", "Store.provisionFederated", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema identity inserts (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/organizationbirth.go", "Store.insertOrganizationBirth", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema organization insert of an organization birth (schema name interpolated) and its public organization row; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/joinmembership.go", "Store.insertJoinMembership", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema membership insert of a join (schema name interpolated) and its public.memberships row; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/membership/store.go", "Store.write", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema memberships writes of the membership aggregate (schema name interpolated) and their public.memberships rows; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/repoidentity/repoidentity.go", "PGSink.Apply", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema repository_identities upsert of the repo-identities sync (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/grant/store.go", "Store.Create", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema resource_grants writes of the grant aggregate (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/invite/store.go", "Store.Create", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema invites writes of the invite aggregate (schema name interpolated), their public.org_invites rows and go-api audit_logs rows; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/invite/store.go", "Store.Revoke", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema invites writes of the invite aggregate (schema name interpolated), their public.org_invites rows and go-api audit_logs rows; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/invite/store.go", "Store.acceptOnce", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema invites writes of the invite aggregate (schema name interpolated), their public.org_invites rows and go-api audit_logs rows; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/invite/orgrevocation.go", "Store.ApplyRevokeAll", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema invites revocations of an organization deprovision (schema name interpolated) and their public.org_invites rows; no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/ssodomainproof/store.go", "Store.insert", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema sso_domain_proofs insert of the SSO domain proof store (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/platformrole/store.go", "Store.Grant", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema platform role assignment grants of the platform role aggregate (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/platformrole/store.go", "Store.bootstrapApply", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema platform role assignment grants of the platform role aggregate (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/platformrole/owner.go", "Store.GrantOwner", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema platform role assignment grants of the platform role aggregate (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/local/attempts_pg.go", "PGAttempts.RecordFailure", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema login_attempts insert (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/local/linkcred.go", "PGLinks.Issue", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema link_credentials insert (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/local/linkbind.go", "PGLinks.writeBoundLink", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema link_credentials insert (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/local.go", "Store.ProvisionLocal", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema principal and user inserts (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/adminusers.go", "applyAdminCreate", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema principal and user inserts of the go-api admin users create through auth-service (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/cliuser.go", "Store.ProvisionCLIUser", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema principal and user inserts of the dho auth users-create verb (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/oidc/flowstore.go", "PGFlowStore.Begin", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema sso_flow_states insert (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/identity/saml/pgstore.go", "<decl>", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema sso_flow_states and saml_assertion_uses inserts (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/copyproject/copyproject.go", "InsertOrganizationSQL", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principal, user and organization copy inserts of the session issue (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/copyproject/copyproject.go", "InsertPrincipalSQL", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principal, user and organization copy inserts of the session issue (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/copyproject/copyproject.go", "InsertUserSQL", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principal, user and organization copy inserts of the session issue (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/restorefence/init.go", "initInsertSQL", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema restore-fence state insert of the init verb (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/restorefence/apply.go", "Apply", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema restore-fence state, revocation and replay-mark inserts of the post-restore fence apply (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/keyrotation/store.go", "Operator.write", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema signing_keys inserts of the key rotation operator (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/org/store.go", "Store.Create", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema organizations insert of the organization aggregate (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/outboxprojection/store.go", "Engine.ensureSource", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema principals, push_sources, credential_registry, credential_projection and digest writes of the external credential projection (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/outboxprojection/store.go", "Engine.insertDigest", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principals, push_sources, credential_registry, credential_projection and digest writes of the external credential projection (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/outboxprojection/store.go", "Engine.insertRegistry", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principals, push_sources, credential_registry, credential_projection and digest writes of the external credential projection (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/outboxprojection/store.go", "Engine.upsertProjection", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principals, push_sources, credential_registry, credential_projection and digest writes of the external credential projection (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/pushprojection/reader.go", "Reader.park", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema projection_cursor and projection_retry writes of the push projection reader (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/pushprojection/reader.go", "Reader.readMark", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema projection_cursor and projection_retry writes of the push projection reader (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/repoidentityprojection/reader.go", "Reader.apply", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema repository_identities, projection_cursor and projection_retry writes of the repository identity reader (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/repoidentityprojection/reader.go", "Reader.park", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema repository_identities, projection_cursor and projection_retry writes of the repository identity reader (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/repoidentityprojection/reader.go", "Reader.readMark", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema repository_identities, projection_cursor and projection_retry writes of the repository identity reader (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/serviceaccount/keys.go", "Store.IssueKey", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema credential_registry inserts of the service account key verbs (schema migrated by auth-migrate, not an alembic table)",
	},
	astcensus.Key("internal/auth/serviceaccount/keys.go", "Store.RotateKey", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema credential_registry inserts of the service account key verbs (schema migrated by auth-migrate, not an alembic table)",
	},
	astcensus.Key("internal/auth/serviceaccount/store.go", "Store.Create", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema principals and service_accounts inserts of the organization service account lifecycle (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/workload/assertion_keys.go", "Store.SetAssertionKey", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema workload_assertion_keys insert of the assertion key verb (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/workload/bootstrap_lifecycle.go", "Store.CreateBootstrap", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema credential_registry inserts of the workload bootstrap lifecycle verbs (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/workload/bootstrap_lifecycle.go", "Store.RotateBootstrap", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema credential_registry inserts of the workload bootstrap lifecycle verbs (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/workload/store.go", "Store.AddBinding", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema principals, workloads and workload_bindings inserts of the workload registry (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/workload/store.go", "Store.Register", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema principals, workloads and workload_bindings inserts of the workload registry (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/oauthgrant/store.go", "Store.Approve", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema OAuth authorization requests and grants, written by the store with no stored-version key",
	},
	astcensus.Key("internal/auth/session/client_session.go", "Store.InsertClientSession", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema sessions insert of an OAuth client session; no stored-version key",
	},
	astcensus.Key("internal/auth/session/delegation.go", "Store.insertDelegation", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema sessions insert of a delegated session (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/auth/session/signin.go", "Store.insertSessionAs", runTimeTableKind): {
		Count: 2, Why: "PostgreSQL auth-schema sessions and refresh_credentials inserts of a sign-in (schema name interpolated); no in-scope ClickHouse table; a second writer path of store.go's rows until CHAOS-10411 moves Create onto it",
	},
	astcensus.Key("internal/auth/session/store.go", "Store.rotate", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL auth-schema sessions and refresh_credentials inserts (schema name interpolated); no in-scope ClickHouse table",
	},
	astcensus.Key("internal/storage/postgres/authschema/apply.go", "applyOnce", runTimeTableKind): {
		Count: 1, Why: "PostgreSQL schema-migration ledger",
	},
	astcensus.Key("internal/providersync/catalog_evidence_start.go", "writeCatalogEvidenceCarry", runTimeTableKind): {
		Count: 1, Why: "the CHAOS-10521 evidence start of a catalog link names its table at run time (INSERT INTO + spec.table) and writes team_memberships, team_project_ownership and team_repo_ownership, none of them in-scope tables: a written row is a whole-row copy read by FINAL with every column, only valid_from (the moved row) or valid_to (the retired old key) and updated_at change (updated_at is the run, or raised past the stored stamp for the retired key so the new version wins), so every other column is carried forward unchanged -- R1/R2 applied by hand like ownership_interval_compaction.go, not through storedversion.Contract",
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "ownershipCompactionPlan.applyRuns", runTimeTableKind): {
		Count: 1, Why: "the CHAOS-9556 compaction names its table at run time (INSERT INTO + spec.table) and writes the two ownership interval tables (team_project_ownership, team_repo_ownership) and its own backup table, none of them in-scope tables: a rewritten row is a whole-row copy read by FINAL with every column, only valid_to and updated_at change (updated_at is raised past the stored stamp so the new version wins), so every other column is carried forward unchanged -- R1/R2 applied by hand like jira_project_as_team_retire.go, not through storedversion.Contract",
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "ownershipCompactionSpec.backupInsert", runTimeTableKind): {
		Count: 1, Why: "the CHAOS-9556 compaction names its table at run time (INSERT INTO + spec.table) and writes the two ownership interval tables (team_project_ownership, team_repo_ownership) and its own backup table, none of them in-scope tables: a rewritten row is a whole-row copy read by FINAL with every column, only valid_to and updated_at change (updated_at is raised past the stored stamp so the new version wins), so every other column is carried forward unchanged -- R1/R2 applied by hand like jira_project_as_team_retire.go, not through storedversion.Contract",
	},
	astcensus.Key("internal/providersync/ownership_interval_compaction.go", "restoreOwnershipOrg", runTimeTableKind): {
		Count: 1, Why: "the CHAOS-9556 compaction names its table at run time (INSERT INTO + spec.table) and writes the two ownership interval tables (team_project_ownership, team_repo_ownership) and its own backup table, none of them in-scope tables: a rewritten row is a whole-row copy read by FINAL with every column, only valid_to and updated_at change (updated_at is raised past the stored stamp so the new version wins), so every other column is carried forward unchanged -- R1/R2 applied by hand like jira_project_as_team_retire.go, not through storedversion.Contract",
	},
	astcensus.Key("internal/providersync/work_item_dependency_drain.go", "RestoreWorkItemDependencyDrain", runTimeTableKind): {
		Count: 1, Why: "the CHAOS-9706 drain names its tables through constants it concatenates (INSERT INTO + table) and writes work_item_dependencies_drain_bak (its backup, a copy of every column) and, on restore, work_item_dependencies itself: a restored row is a whole-row copy of the saved version with its own last_synced, inserted only where no row of the key holds a last_synced at or after it, so no stated or held column is changed (R1/R2 applied by hand like the CHAOS-9556 compaction)",
	},
	astcensus.Key("internal/providersync/work_item_dependency_drain.go", "applyDependencyDrain", runTimeTableKind): {
		Count: 1, Why: "the CHAOS-9706 drain names its tables through constants it concatenates (INSERT INTO + table) and writes work_item_dependencies_drain_bak (its backup, a copy of every column) and, on restore, work_item_dependencies itself: a restored row is a whole-row copy of the saved version with its own last_synced, inserted only where no row of the key holds a last_synced at or after it, so no stated or held column is changed (R1/R2 applied by hand like the CHAOS-9556 compaction)",
	},
	astcensus.Key("internal/providersync/team_id_carry.go", "teamIDCarryRun.write", runTimeTableKind): {
		Count: 1, Why: "the team id carry names its table at run time (INSERT INTO + write.table) and writes teams and link rows, team policies, drift changes and fallbacks, which are not in-scope tables; the one in-scope table it writes is identities (planIdentities), and that write is a whole-row copy: the row is read by FINAL with every column, only team_ids and updated_at change (updated_at is bumped past the stored stamp so the new version wins), so every other column is carried forward unchanged -- R1/R2 applied by hand like internal/api/teamsidentity/store.go, not through storedversion.Contract",
	},
	astcensus.Key("internal/jobs/metrics/daily/benchmarking_empty_run_retire.go", "BenchmarkingFinalizeExecutor.retireTable", runTimeTableKind): {
		Count: 1, Why: "the empty-run retraction of benchmarking names its table at run time (INSERT INTO + table.table): one of the six benchmarking output tables (testops_metric_baselines, testops_maturity_bands, testops_metric_anomalies, testops_period_comparisons, testops_metric_correlations, testops_benchmark_insights), none of them an in-scope or operational table",
	},
	astcensus.Key("internal/jobs/metrics/daily/stale_team_keys.go", "writeStaleKeyZeroRows", runTimeTableKind): {
		Count: 1, Why: "the stale-key rule names its table at run time (INSERT INTO + table.Table): one of the team-keyed daily tables that package teamkeytables declares, none of them an in-scope or operational table (TestNoStaleKeyRuleTableIsAnInScopeKey)",
	},
	astcensus.Key("internal/chmigrate/apply.go", "applyBaseline", runTimeTableKind): {
		Count: 1, Why: "ClickHouse schema migrator: records schema_migrations, and seeds the head baseline's captured rows only into a table it has just created and that holds no row; the checked-in baseline seeds no table, and its drift test ties it to the Python chain",
	},
	astcensus.Key("internal/chmigrate/apply.go", "recordVersions", runTimeTableKind): {
		Count: 1, Why: "ClickHouse schema migrator: records schema_migrations, and seeds the head baseline's captured rows only into a table it has just created and that holds no row; the checked-in baseline seeds no table, and its drift test ties it to the Python chain",
	},
}

// The stale-key rule of the daily metric families writes a row of zeros to a
// table it names at run time, so the module scan cannot see which. Its tables
// are the declarations of package teamkeytables; none may be an in-scope key
// or an operational table, or that write would need a stored-version contract.
func TestNoStaleKeyRuleTableIsAnInScopeKey(t *testing.T) {
	tables := teamkeytables.All()
	if len(tables) == 0 {
		t.Fatal("package teamkeytables declares no table: the check did not measure")
	}
	for _, table := range tables {
		if inScopeTables[table.Table] || strings.HasPrefix(table.Table, "operational_") {
			t.Errorf("the stale-key rule writes %s, an in-scope or operational table, with no stored-version contract", table.Table)
		}
	}
}

const runTimeTableKind = "writes a run-time table"

// insertRule finds every Go string literal in the module's production source
// that starts an INSERT statement into an in-scope table, an operational
// table, or a table whose name is not in the literal.
var insertRule = astcensus.Rule{
	Dirs:     []string{"."},
	SkipDir:  skipInsertScanDir,
	MinFiles: 2000,
	Match:    matchInsert,
}

func skipInsertScanDir(rel string) bool {
	name := path.Base(rel)
	return rel != "." && (name == "node_modules" || name == ".venv" || strings.HasPrefix(name, "."))
}

func matchInsert(_ *ast.File, stack []ast.Node) []string {
	literal, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return nil
	}
	text, err := strconv.Unquote(literal.Value)
	if err != nil {
		return nil
	}
	text = strings.TrimSpace(text)
	if !strings.HasPrefix(text, "INSERT INTO") {
		return nil
	}
	fields := strings.Fields(strings.TrimPrefix(text, "INSERT INTO"))
	table := ""
	if len(fields) > 0 {
		table = strings.TrimSuffix(strings.SplitN(fields[0], "(", 2)[0], " ")
	}
	switch {
	case table == "" || strings.ContainsAny(table, "%$"):
		return []string{runTimeTableKind}
	case inScopeTables[table] || strings.HasPrefix(table, "operational_"):
		return []string{"writes " + table}
	}
	return nil
}

// writtenTable is the table of a census key; a run-time table name is no
// table name.
func writtenTable(key string) string {
	_, kind, _ := strings.Cut(key, "|")
	return strings.TrimPrefix(kind, "writes ")
}

// Every Go writer of an in-scope key is under a stored-version contract;
// every operational writer and every run-time table name is named with its
// reason. The rows equal the module scan exactly, so a new writer of an
// in-scope key without a contract, a stale row or a changed count fails.
func TestEveryWriterOfAnInScopeKeyIsContractedOrListed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]astcensus.Row{}
	for _, list := range []map[string]astcensus.Row{contractedWriters, outOfScopeWriters, unresolvedWriters} {
		for key, row := range list {
			if _, dup := rows[key]; dup {
				t.Errorf("%s is on more than one list", key)
			}
			rows[key] = row
		}
	}
	for key := range contractedWriters {
		if !inScopeTables[writtenTable(key)] {
			t.Errorf("contracted writer %s is not an in-scope table", key)
		}
	}
	astcensus.Check(t, root, insertRule, rows)
}

// plantInsertProblems writes one file (repo-relative path -> source) in a temp
// tree and returns the census problems with no rows.
func plantInsertProblems(t *testing.T, rel, source string) []string {
	t.Helper()
	root := t.TempDir()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := insertRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

func TestInsertCensusNamesAPlantedWriter(t *testing.T) {
	insert := func(table string) string {
		return "package x\n\nfunc Planted() string {\n\treturn \"INSERT INTO " + table + " (id) VALUES (?)\"\n}\n"
	}
	for _, c := range []struct{ name, rel, table, want string }{
		{"in-scope table", "internal/x/x.go", "git_commits", astcensus.Key("internal/x/x.go", "Planted", "writes git_commits") + ": found 1, no row"},
		{"operational table", "internal/x/x.go", "operational_alerts", astcensus.Key("internal/x/x.go", "Planted", "writes operational_alerts") + ": found 1, no row"},
		{"run-time table", "internal/x/x.go", "%s", astcensus.Key("internal/x/x.go", "Planted", runTimeTableKind) + ": found 1, no row"},
		{"other table", "internal/x/x.go", "some_other_table", ""},
		{"node_modules", "node_modules/x/x.go", "git_commits", ""},
		{"dot dir", ".hidden/x.go", "git_commits", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var want []string
			if c.want != "" {
				want = []string{c.want}
			}
			if got := plantInsertProblems(t, c.rel, insert(c.table)); !reflect.DeepEqual(got, want) {
				t.Fatalf("problems:\n got  %q\n want %q", got, want)
			}
		})
	}
}

// keptRepairSites are the writes of a table with kept groups (migration 166). Each inserts under SyncContext, so its
// repair read sees the insert, and repairs its keys after the insert.
var keptRepairSites = map[string][]string{
	"internal/providersync/github_prs_effects_clickhouse.go": {
		"sink.Conn.PrepareBatch(storedversion.SyncContext(ctx), pullRequestInsert)", "storedversion.PullRequestKept.Repair(",
	},
	"internal/providersync/github_deployments_effects_clickhouse.go": {
		"sink.Conn.PrepareBatch(storedversion.SyncContext(ctx), deploymentsInsert)", "storedversion.DeploymentKept.Repair(",
	},
	"internal/streamhandlers/external_clickhouse.go": {
		`"pull_request.v1": storedversion.PullRequestKept`, "insertCtx = storedversion.SyncContext(ctx)",
		"s.conn.PrepareBatch(insertCtx, query)", "kept.Repair(",
	},
	"internal/localgit/stored_version.go": {
		`"git_pull_requests": storedversion.PullRequestKept`, "insertCtx = storedversion.SyncContext(ctx)",
		"w.Conn.PrepareBatch(insertCtx, insert)", "kept.Repair(",
	},
}

// CHAOS-6014 C4: every writer of git_pull_requests or deployments is one of the kept-repair sites, and each site inserts
// under SyncContext and repairs after the insert. The contracted writers of the two tables are the module scan's.
func TestEveryKeptTableWriteRepairsItsKeys(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	found, _, err := astcensus.Scan(root, insertRule)
	if err != nil {
		t.Fatal(err)
	}
	writers := map[string]bool{}
	for key := range found {
		rel, _, _ := strings.Cut(key, " ")
		if table := writtenTable(key); table == PullRequestKept.Base || table == DeploymentKept.Base {
			writers[rel+"|"+table] = true
		}
	}
	want := map[string]bool{
		"internal/providersync/stored_version.go|git_pull_requests":        true,
		"internal/providersync/stored_version.go|deployments":              true,
		"internal/streamhandlers/external_clickhouse.go|git_pull_requests": true,
		"internal/localgit/stored_version.go|git_pull_requests":            true,
		"internal/storedversion/repair.go|git_pull_requests":               true,
		"internal/storedversion/repair.go|deployments":                     true,
	}
	for key := range writers {
		if !want[key] {
			t.Errorf("%s writes a table with kept groups and is no kept-repair site", key)
		}
	}
	for key := range want {
		if !writers[key] {
			t.Errorf("%s is a kept-repair writer the module scan does not find", key)
		}
	}
	for file, needles := range keptRepairSites {
		source, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil {
			t.Fatal(err)
		}
		for _, needle := range needles {
			if !strings.Contains(string(source), needle) {
				t.Errorf("%s lacks %q", file, needle)
			}
		}
	}
	// The two provider-sync statements are prepared only at their kept-repair site.
	for _, name := range []string{"pullRequestInsert", "deploymentsInsert"} {
		matches, err := filepath.Glob(filepath.Join(root, "internal", "providersync", "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		sites := 0
		for _, path := range matches {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			source, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			sites += strings.Count(string(source), ", "+name+")")
		}
		if sites != 1 {
			t.Errorf("%s is prepared at %d sites, want 1 (its kept-repair site)", name, sites)
		}
	}
}
