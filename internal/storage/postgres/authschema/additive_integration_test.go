//go:build integration

package authschema

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/auth/repokey"
	"github.com/jackc/pgx/v5"
)

// schemaShape is what the catalog says about the auth schema at one instant:
// every relation, and for every column its nullability and type.
//
// This is the replacement for scanning migration text. The retired regexp was
// walked through six times across two review rounds — a dynamic DO block, a
// quoted name, an UNLOGGED table, a one-line column, an indentation rule, and
// `ALTER COLUMN ... TYPE ... USING` which erases every value while containing
// no destructive token at all. Each was a legal way to write SQL the scanner
// did not understand. A shape read from the catalog cannot be evaded by how
// the statement was spelled, because it is measured AFTER the statement ran.
type schemaShape struct {
	relations   map[string]string      // name -> relkind
	columns     map[string]columnShape // "table.column" -> shape
	constraints map[string]string      // "table.constraint" -> definition
	triggers    map[string]struct{}    // "table.trigger"
	indexes     map[string]indexShape  // index name -> shape
}

type columnShape struct {
	dataType  string
	nullable  bool
	deflt     string
	collation string
}

type indexShape struct {
	unique  bool
	primary bool
}

func snapshotSchema(ctx context.Context, conn *pgx.Conn, schema string) (schemaShape, error) {
	shape := schemaShape{
		relations:   map[string]string{},
		columns:     map[string]columnShape{},
		constraints: map[string]string{},
		triggers:    map[string]struct{}{},
		indexes:     map[string]indexShape{},
	}

	rows, err := conn.Query(ctx, `
		SELECT c.relname, c.relkind::text
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relkind IN ('r','p','v','m','f','S')`, schema)
	if err != nil {
		return shape, fmt.Errorf("snapshot relations: %w", err)
	}
	for rows.Next() {
		var name, kind string
		if err := rows.Scan(&name, &kind); err != nil {
			rows.Close()
			return shape, err
		}
		shape.relations[name] = kind
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return shape, err
	}

	rows, err = conn.Query(ctx, `
		SELECT table_name, column_name, data_type, is_nullable,
		       coalesce(column_default, ''), coalesce(collation_name, '')
		FROM information_schema.columns WHERE table_schema = $1`, schema)
	if err != nil {
		return shape, fmt.Errorf("snapshot columns: %w", err)
	}
	for rows.Next() {
		var table, column, dataType, nullable, deflt, collation string
		if err := rows.Scan(&table, &column, &dataType, &nullable, &deflt, &collation); err != nil {
			rows.Close()
			return shape, err
		}
		shape.columns[table+"."+column] = columnShape{
			dataType: dataType, nullable: nullable == "YES", deflt: deflt, collation: collation,
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return shape, err
	}

	// Constraints, captured by DEFINITION rather than by name, so a WEAKENED
	// CHECK is caught as well as a dropped one. A name-only snapshot would
	// call `CHECK (quota > 0)` becoming `CHECK (quota > -1000)` unchanged.
	rows, err = conn.Query(ctx, `
		SELECT rel.relname, con.conname, pg_get_constraintdef(con.oid)
		FROM pg_constraint con
		JOIN pg_class rel ON rel.oid = con.conrelid
		JOIN pg_namespace n ON n.oid = rel.relnamespace
		WHERE n.nspname = $1`, schema)
	if err != nil {
		return shape, fmt.Errorf("snapshot constraints: %w", err)
	}
	for rows.Next() {
		var table, name, definition string
		if err := rows.Scan(&table, &name, &definition); err != nil {
			rows.Close()
			return shape, err
		}
		shape.constraints[table+"."+name] = definition
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return shape, err
	}

	// Triggers, excluding the internal ones PostgreSQL creates to implement
	// foreign keys — those are already covered by the constraint snapshot and
	// would double-report every FK.
	rows, err = conn.Query(ctx, `
		SELECT rel.relname, tg.tgname
		FROM pg_trigger tg
		JOIN pg_class rel ON rel.oid = tg.tgrelid
		JOIN pg_namespace n ON n.oid = rel.relnamespace
		WHERE n.nspname = $1 AND NOT tg.tgisinternal`, schema)
	if err != nil {
		return shape, fmt.Errorf("snapshot triggers: %w", err)
	}
	for rows.Next() {
		var table, name string
		if err := rows.Scan(&table, &name); err != nil {
			rows.Close()
			return shape, err
		}
		shape.triggers[table+"."+name] = struct{}{}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return shape, err
	}

	rows, err = conn.Query(ctx, `
		SELECT ic.relname, idx.indisunique, idx.indisprimary
		FROM pg_index idx
		JOIN pg_class ic ON ic.oid = idx.indexrelid
		JOIN pg_namespace n ON n.oid = ic.relnamespace
		WHERE n.nspname = $1`, schema)
	if err != nil {
		return shape, fmt.Errorf("snapshot indexes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var unique, primary bool
		if err := rows.Scan(&name, &unique, &primary); err != nil {
			return shape, err
		}
		shape.indexes[name] = indexShape{unique: unique, primary: primary}
	}
	return shape, rows.Err()
}

// diffIsAdditive reports every way `after` is not a superset of `before`.
//
// "Additive" is given a precise meaning here rather than left to a reader's
// intuition: nothing disappears, nothing that was mandatory becomes optional,
// and nothing changes type — extended, after lane-auth-contracts executed a
// single migration that dropped a CHECK, a UNIQUE, a FOREIGN KEY, a DEFAULT
// and a TRIGGER and changed a COLLATION while leaving relations, columns,
// types and NOT NULL byte-identical, to also cover constraint definitions,
// triggers, index uniqueness, defaults and collations. Constraints are
// captured by DEFINITION so a WEAKENED check is caught as well as a dropped
// one, and the collation case is the sharpest: it changes uniqueness and
// ordering semantics for every comparison on the column while the type name
// never moves. The middle clause is the one that matters most and
// the one no text pattern caught — `ALTER COLUMN x DROP NOT NULL` followed by
// `ALTER COLUMN x TYPE text USING NULL::text` erases every value in the column
// while adding no keyword any destructive-statement regexp looks for.
func diffIsAdditive(before, after schemaShape) []string {
	var regressions []string
	for name, kind := range before.relations {
		afterKind, present := after.relations[name]
		if !present {
			regressions = append(regressions, fmt.Sprintf("relation %s disappeared", name))
			continue
		}
		if afterKind != kind {
			regressions = append(regressions,
				fmt.Sprintf("relation %s changed kind %s -> %s", name, kind, afterKind))
		}
	}
	for key, was := range before.columns {
		now, present := after.columns[key]
		if !present {
			regressions = append(regressions, fmt.Sprintf("column %s disappeared", key))
			continue
		}
		if now.dataType != was.dataType {
			regressions = append(regressions,
				fmt.Sprintf("column %s changed type %s -> %s", key, was.dataType, now.dataType))
		}
		if now.nullable && !was.nullable {
			regressions = append(regressions,
				fmt.Sprintf("column %s lost NOT NULL, so existing values can be erased", key))
		}
		if now.deflt != was.deflt {
			regressions = append(regressions,
				fmt.Sprintf("column %s default changed %q -> %q", key, was.deflt, now.deflt))
		}
		// A collation change alters uniqueness and ordering semantics for
		// every comparison on the column while the TYPE NAME stays identical,
		// so the type rule above cannot see it.
		if now.collation != was.collation {
			regressions = append(regressions,
				fmt.Sprintf("column %s collation changed %q -> %q", key, was.collation, now.collation))
		}
	}
	for key, was := range before.constraints {
		now, present := after.constraints[key]
		if !present {
			regressions = append(regressions, fmt.Sprintf("constraint %s dropped", key))
			continue
		}
		if now != was {
			regressions = append(regressions,
				redefinedRegression(key, was, now))
		}
	}
	for key := range before.triggers {
		if _, present := after.triggers[key]; !present {
			regressions = append(regressions, fmt.Sprintf("trigger %s dropped", key))
		}
	}
	for name, was := range before.indexes {
		now, present := after.indexes[name]
		if !present {
			regressions = append(regressions, fmt.Sprintf("index %s dropped", name))
			continue
		}
		if was.unique && !now.unique {
			regressions = append(regressions, fmt.Sprintf("index %s lost UNIQUE", name))
		}
		if was.primary && !now.primary {
			regressions = append(regressions, fmt.Sprintf("index %s lost PRIMARY", name))
		}
	}
	sort.Strings(regressions)
	return regressions
}

// additiveExemption names ONE regression a specific migration is allowed to
// cause, keyed by version and the exact regression text. An exemption that
// matches nothing fails the test, so a fixed or removed one cannot linger.
type additiveExemption struct {
	version int
	// name keys an exemption of a migration whose number is not final yet:
	// it matches by migration name, so a renumber is a file rename only.
	name       string
	regression string
	// redefined holds the raw key, old and new definitions of a redefined
	// constraint; its text is quoted at test time, as diffIsAdditive quotes it.
	redefined [3]string
	reason    string
}

func (e additiveExemption) covers(m Migration) bool {
	return (e.version != 0 && e.version == m.Version) || (e.name != "" && e.name == m.Name)
}

func (e additiveExemption) text() string {
	if e.redefined[0] != "" {
		return redefinedRegression(e.redefined[0], e.redefined[1], e.redefined[2])
	}
	return e.regression
}

func redefinedRegression(key, was, now string) string {
	return fmt.Sprintf("constraint %s redefined %q -> %q", key, was, now)
}

// entitlementSnapshotsDropped is the reason of every 0062 exemption: the whole table goes, with its columns,
// constraints, indexes and guard triggers.
const entitlementSnapshotsDropped = "ACP-ADR-07 is superseded (owner, 2026-12-09): entitlements are enforced per service by " +
	"licensing.OrgHasFeature. The table never had a writer, and the migration refuses a table that holds a row (CHAOS-15230)"

var additiveExemptions = []additiveExemption{
	{
		version:    10,
		regression: "index external_identities_provider_subject_key dropped",
		reason: "(provider, subject) uniqueness is replaced by (issuer, provider, subject) in the same migration; " +
			"keeping the old index would make issuer inert (CHAOS-10156, ruled by acp)",
	},
	{
		version:    11,
		regression: `constraint credential_registry.credential_registry_revoked_reason_code redefined "CHECK (((revoked_reason IS NULL) OR (revoked_reason ~ '^[a-z][a-z0-9_]{2,63}$'::text)))" -> "CHECK (((revoked_reason IS NULL) OR (revoked_reason = ANY (ARRAY['compromised'::text, 'owner_request'::text]))))"`,
		reason: "revoked_reason is closed to the credential wire vocabulary; 0008's pattern admitted " +
			"secret-shaped lowercase codes (CHAOS-10194, ruled by acp)",
	},
	{
		version:    17,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits internal_svc_authsess_token; the redefined list is the old list plus " +
			"that one value, so it only widens (CHAOS-10465)",
	},
	{
		version:    19,
		regression: `constraint memberships.memberships_status_check redefined "CHECK ((status = ANY (ARRAY['invited'::text, 'active'::text, 'suspended'::text])))" -> "CHECK ((status = ANY (ARRAY['invited'::text, 'active'::text, 'suspended'::text, 'removed'::text])))"`,
		reason:     "membership status admits removed; the redefined list is the old list plus that one value, so it only widens (CHAOS-10638)",
	},
	{
		version:    19,
		regression: `constraint memberships.memberships_organization_id_fkey redefined "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE CASCADE" -> "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE RESTRICT"`,
		reason:     "deleting an organization or a principal that still has a membership is refused instead of deleting the memberships (CHAOS-10638)",
	},
	{
		version:    19,
		regression: `constraint memberships.memberships_principal_id_fkey redefined "FOREIGN KEY (principal_id) REFERENCES auth.principals(id) ON DELETE CASCADE" -> "FOREIGN KEY (principal_id) REFERENCES auth.principals(id) ON DELETE RESTRICT"`,
		reason:     "deleting an organization or a principal that still has a membership is refused instead of deleting the memberships (CHAOS-10638)",
	},
	{
		version:    20,
		regression: `constraint resource_grants.resource_grants_organization_id_fkey redefined "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE CASCADE" -> "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE RESTRICT"`,
		reason:     "deleting an organization or a principal that still owns security state is refused instead of deleting it (CHAOS-10639)",
	},
	{
		version:    20,
		regression: `constraint resource_grants.resource_grants_principal_id_fkey redefined "FOREIGN KEY (principal_id) REFERENCES auth.principals(id) ON DELETE CASCADE" -> "FOREIGN KEY (principal_id) REFERENCES auth.principals(id) ON DELETE RESTRICT"`,
		reason:     "deleting an organization or a principal that still owns security state is refused instead of deleting it (CHAOS-10639)",
	},
	{
		version:    20,
		regression: `constraint service_accounts.service_accounts_organization_id_fkey redefined "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE CASCADE" -> "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE RESTRICT"`,
		reason:     "deleting an organization or a principal that still owns security state is refused instead of deleting it (CHAOS-10639)",
	},
	{
		version:    20,
		regression: `constraint workloads.workloads_organization_id_fkey redefined "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE CASCADE" -> "FOREIGN KEY (organization_id) REFERENCES auth.organizations(id) ON DELETE RESTRICT"`,
		reason:     "deleting an organization or a principal that still owns security state is refused instead of deleting it (CHAOS-10639)",
	},
	{
		version:    21,
		regression: `constraint signing_keys.signing_keys_status_check redefined "CHECK ((status = ANY (ARRAY['pending'::text, 'active'::text, 'retiring'::text, 'revoked'::text])))" -> "CHECK ((status = ANY (ARRAY['pending'::text, 'active'::text, 'retiring'::text, 'retired'::text, 'compromised'::text])))"`,
		reason: "signing_keys.status takes the five rotation states; the migration refuses a table that holds a " +
			"'revoked' row, and no writer of the table existed before it (signing-key rotation state machine)",
	},
	{
		version:    22,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits link_credential; the redefined list is the old list plus " +
			"that one value, so it only widens (CHAOS-10688)",
	},
	{
		version:    23,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits pagerduty_webhook_signature; the redefined list is the old list plus " +
			"that one value, so it only widens (CHAOS-10707)",
	},
	{
		version:    27,
		regression: `column workloads.audience disappeared`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `column workloads.issuer disappeared`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `column workloads.namespace disappeared`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `column workloads.service_account_name disappeared`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `column workloads.trust_domain disappeared`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `constraint workloads.workloads_audience_not_null dropped`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `constraint workloads.workloads_issuer_not_null dropped`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `constraint workloads.workloads_namespace_not_null dropped`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `constraint workloads.workloads_service_account_name_not_null dropped`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `constraint workloads.workloads_trust_domain_not_null dropped`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    27,
		regression: `index workloads_federation_key dropped`,
		reason:     "the registration keeps name, audiences and allowed actions; where a workload runs moves to workload_bindings, one row per deployment. workloads had no writer and the migration refuses a table that holds a row (CHAOS-10980, ruled by acp)",
	},
	{
		version:    30,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits kubernetes_sa_token_exchange; the redefined list is the old list plus " +
			"that one value, so it only widens",
	},
	{
		version:    32,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits workload_bootstrap_credential; the redefined list is the old list plus " +
			"that one value, so it only widens",
	},
	{
		version:    33,
		regression: `constraint aggregate_revisions.aggregate_revisions_aggregate_type_check redefined "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text])))" -> "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text])))"`,
		reason:     "aggregate_revisions admits the invite aggregate; the redefined list is the 0013 list plus that one value, so it only widens (CHAOS-10981)",
	},
	{
		version:    44,
		regression: `constraint aggregate_revisions.aggregate_revisions_aggregate_type_check redefined "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text])))" -> "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text, 'external_push_credential'::text])))"`,
		reason:     "aggregate_revisions admits the external_push_credential aggregate; the redefined list is the 0033 list plus that one value, so it only widens (CHAOS-10895)",
	},
	{
		version:    44,
		regression: `constraint aggregate_revisions.aggregate_revisions_aggregate_id_check redefined "CHECK ((aggregate_id ~ '^[a-z]{3}_[A-Za-z0-9_-]{1,64}$'::text))" -> "CHECK (((aggregate_id ~ '^[a-z]{3}_[A-Za-z0-9_-]{1,64}$'::text) OR ((aggregate_type = 'external_push_credential'::text) AND (aggregate_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'::text))))"`,
		reason:     "aggregate_revisions admits a bare UUID id for the external_push_credential aggregate; the redefined pattern is the 0013 pattern or that one shape for that one type, so it only widens (CHAOS-10895)",
	},
	{
		name:       "aggregate_revisions_signing_key",
		regression: `constraint aggregate_revisions.aggregate_revisions_aggregate_type_check redefined "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text, 'external_push_credential'::text])))" -> "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text, 'external_push_credential'::text, 'signing_key'::text])))"`,
		reason:     "aggregate_revisions admits the signing_key aggregate; the redefined list is the 0044 list plus that one value, so it only widens (CHAOS-11816)",
	},
	{
		name:       "repository_identity_outbox",
		regression: `constraint aggregate_revisions.aggregate_revisions_aggregate_type_check redefined "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text, 'external_push_credential'::text, 'signing_key'::text])))" -> "CHECK ((aggregate_type = ANY (ARRAY['principal'::text, 'user'::text, 'external_identity'::text, 'organization'::text, 'membership'::text, 'platform_role_assignment'::text, 'service_account'::text, 'workload'::text, 'resource_grant'::text, 'invite'::text, 'external_push_credential'::text, 'signing_key'::text, 'repository_identity'::text])))"`,
		reason:     "aggregate_revisions admits the repository_identity aggregate; the redefined list is the 0048 list plus that one value, so it only widens (CHAOS-13057)",
	},
	{
		name:       "repository_identity_outbox",
		regression: `constraint aggregate_revisions.aggregate_revisions_aggregate_id_check redefined "CHECK (((aggregate_id ~ '^[a-z]{3}_[A-Za-z0-9_-]{1,64}$'::text) OR ((aggregate_type = 'external_push_credential'::text) AND (aggregate_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'::text))))" -> "CHECK (((aggregate_id ~ '^[a-z]{3}_[A-Za-z0-9_-]{1,64}$'::text) OR ((aggregate_type = 'external_push_credential'::text) AND (aggregate_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'::text)) OR ((aggregate_type = 'repository_identity'::text) AND (aggregate_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/[a-z]{1,16}/[0-9]{1,20}$'::text))))"`,
		reason:     "aggregate_revisions admits the <organization uuid>/<provider>/<provider id> id for the repository_identity aggregate; the redefined pattern is the 0044 pattern or that one shape for that one type, so it only widens (CHAOS-13057)",
	},
	{
		version:    34,
		regression: `constraint platform_role_assignments.platform_role_assignments_principal_id_fkey redefined "FOREIGN KEY (principal_id) REFERENCES auth.principals(id) ON DELETE CASCADE" -> "FOREIGN KEY (principal_id) REFERENCES auth.principals(id) ON DELETE RESTRICT"`,
		reason:     "deleting a principal that holds a platform role is refused instead of deleting the role",
	},
	{
		version:    34,
		regression: `constraint platform_role_assignments.platform_role_assignments_granted_by_fkey redefined "FOREIGN KEY (granted_by) REFERENCES auth.principals(id) ON DELETE SET NULL" -> "FOREIGN KEY (granted_by) REFERENCES auth.principals(id) ON DELETE RESTRICT"`,
		reason:     "deleting the granter of a platform role is refused, so a granted row never loses its granter",
	},
	{
		version:    36,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'legacy_ingest_api_key'::text, 'legacy_ingest_hmac_signature'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))"`,
		reason: "credential_class closes the two retired legacy ingest classes; the redefined list is the old list " +
			"without those two values (no writer since CHAOS-11813; the migration refuses while a row of either exists) " +
			"(CHAOS-11820, ruled by acp)",
	},
	{
		version:    37,
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits acr_browser_refresh_token; the redefined list is the 0036 list plus " +
			"that one value, so it only widens (CHAOS-12141)",
	},
	{
		name:       "platform_owner_role",
		regression: `constraint platform_role_assignments.platform_role_assignments_role_closed redefined "CHECK ((role_key = 'platform_admin'::text))" -> "CHECK ((role_key = ANY (ARRAY['platform_admin'::text, 'platform_owner'::text])))"`,
		reason: "platform_role_assignments.role_key admits platform_owner; the redefined list is the old list plus " +
			"that one value, so it only widens (CHAOS-12294)",
	},
	{
		name:       "credential_class_service_account_key",
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'service_account_key'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits service_account_key; the redefined list is the 0037 list plus " +
			"that one value, so it only widens (CHAOS-12273)",
	},
	{
		name:       "principal_kind_external_source",
		regression: `constraint principals.principals_kind_check redefined "CHECK ((kind = ANY (ARRAY['user'::text, 'service_account'::text, 'workload'::text])))" -> "CHECK ((kind = ANY (ARRAY['user'::text, 'service_account'::text, 'workload'::text, 'external_source'::text])))"`,
		reason: "principals.kind admits external_source; the redefined list is the 0001 list plus " +
			"that one value, so it only widens (CHAOS-10896)",
	},
	{
		name:       "credential_projection",
		regression: `constraint credential_registry.credential_registry_revoked_reason_code redefined "CHECK (((revoked_reason IS NULL) OR (revoked_reason = ANY (ARRAY['compromised'::text, 'owner_request'::text]))))" -> "CHECK (((revoked_reason IS NULL) OR (revoked_reason = ANY (ARRAY['compromised'::text, 'domain_revoked'::text, 'owner_request'::text]))))"`,
		reason: "revoked_reason admits domain_revoked; the redefined list is the 0011 list plus " +
			"that one value, so it only widens (CHAOS-10896)",
	},
	{
		name:       "credential_revoked_reason_org_deprovisioned",
		regression: `constraint credential_registry.credential_registry_revoked_reason_code redefined "CHECK (((revoked_reason IS NULL) OR (revoked_reason = ANY (ARRAY['compromised'::text, 'domain_revoked'::text, 'owner_request'::text]))))" -> "CHECK (((revoked_reason IS NULL) OR (revoked_reason = ANY (ARRAY['compromised'::text, 'domain_revoked'::text, 'org_deprovisioned'::text, 'owner_request'::text]))))"`,
		reason: "revoked_reason admits org_deprovisioned; the redefined list is the 0049 list plus " +
			"that one value, so it only widens (CHAOS-12941)",
	},
	{
		name:       "credential_class_service_account_token",
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'service_account_key'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'service_account_key'::text, 'service_account_token'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits service_account_token; the redefined list is the 0040 list plus " +
			"that one value, so it only widens (CHAOS-12362)",
	},
	{
		name: "grant_repository_key_nested",
		redefined: [3]string{
			"resource_grants.resource_grants_repository_key_canonical",
			`CHECK (((resource_kind <> 'repository'::text) OR (resource_id ~ '^([a-z0-9][a-z0-9._-]{0,99}/[a-z0-9][a-z0-9._-]{0,99}|\*)$'::text)))`,
			`CHECK (((resource_kind <> 'repository'::text) OR ((resource_id ~ '` + repokey.SchemaPattern + `'::text) AND (octet_length(resource_id) <= 255))))`,
		},
		reason: "the repository grant key admits a nested path of 2-20 segments in at most 255 bytes; " +
			"every segment now ends in [a-z0-9], and the migration refuses while a row would break that (CHAOS-12785)",
	},
	{
		name:       "credential_class_oauth_authorization",
		regression: `constraint credential_registry.credential_registry_credential_class_closed redefined "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'service_account_key'::text, 'service_account_token'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))" -> "CHECK ((credential_class = ANY (ARRAY['acr_browser_refresh_token'::text, 'acr_client_credential'::text, 'acr_device_flow_code'::text, 'acr_web_assertion'::text, 'acr_workload_identity_exchange'::text, 'auth_js_browser_session'::text, 'effective_principal_envelope'::text, 'email_verification_token'::text, 'external_push_ingest_token'::text, 'github_app_installation_token'::text, 'github_webhook_signature'::text, 'gitlab_webhook_signature'::text, 'impersonation_session'::text, 'infrastructure_deployment_credentials'::text, 'internal_svc_acr_token'::text, 'internal_svc_authsess_token'::text, 'internal_svc_worker_token'::text, 'jira_webhook_signature'::text, 'kubernetes_sa_token_exchange'::text, 'license_key'::text, 'link_credential'::text, 'llm_api_keys'::text, 'oauth_authorization_code'::text, 'oauth_consent_csrf_token'::text, 'ops_access_token_hs256'::text, 'ops_refresh_token'::text, 'org_context_header'::text, 'org_invite_token'::text, 'pagerduty_oauth_credential'::text, 'pagerduty_webhook_signature'::text, 'password_reset_token'::text, 'refresh_credential'::text, 'service_account_key'::text, 'service_account_token'::text, 'social_oauth_exchange'::text, 'sso_oidc_exchange'::text, 'sso_saml_exchange'::text, 'stripe_webhook_signature'::text, 'user_access_token'::text, 'worker_operational_bridge_token'::text, 'workload_bootstrap_credential'::text, 'workload_token'::text])))"`,
		reason: "credential_class admits oauth_authorization_code and oauth_consent_csrf_token; the redefined list is " +
			"the 0050 list plus those two values, so it only widens (CHAOS-12400)",
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.created_at disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.digest disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.document disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.effective_from disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.effective_to disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.id disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.organization_id disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `column entitlement_snapshots.sequence disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_created_at_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_digest_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_document_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_effective_from_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_id_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_organization_id_fkey dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_organization_id_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_pkey dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `constraint entitlement_snapshots.entitlement_snapshots_sequence_not_null dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `index entitlement_snapshots_effective_idx dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `index entitlement_snapshots_org_sequence_key dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `index entitlement_snapshots_pkey dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `relation entitlement_snapshots disappeared`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `trigger entitlement_snapshots.entitlement_snapshots_commit_guard dropped`,
		reason:     entitlementSnapshotsDropped,
	},
	{
		version:    62,
		regression: `trigger entitlement_snapshots.entitlement_snapshots_truncate_guard dropped`,
		reason:     entitlementSnapshotsDropped,
	},
}

// TestEveryMigrationStepIsAdditive applies the lineage ONE MIGRATION AT A TIME
// against a real database, snapshotting the catalog around each step, and
// asserts every step only adds.
//
// This is the property CHAOS-4882's scope states ("additive-only
// schema/migrations, no existing row moves"), checked where it is actually
// true or false — in the database the migrations built — instead of inferred
// from the text that built it.
func TestEveryMigrationStepIsAdditive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	env := newAuthMigrationOnly(t, ctx)
	migrations, err := Migrations()
	if err != nil {
		t.Fatalf("Migrations: %v", err)
	}

	exemptionUsed := map[string]bool{}
	steps := 0
	for _, migration := range migrations {
		before, err := snapshotSchema(ctx, env.conn, env.schema)
		if err != nil {
			t.Fatalf("snapshot before %04d: %v", migration.Version, err)
		}
		if err := applyOne(ctx, env.conn, env.options, migration); err != nil {
			t.Fatalf("apply %04d_%s: %v", migration.Version, migration.Name, err)
		}
		after, err := snapshotSchema(ctx, env.conn, env.schema)
		if err != nil {
			t.Fatalf("snapshot after %04d: %v", migration.Version, err)
		}
		before.constraints = acceptValidation(migration.Version, before.constraints)
		regressions := diffIsAdditive(before, after)
		for _, exemption := range additiveExemptions {
			if !exemption.covers(migration) {
				continue
			}
			var kept []string
			for _, regression := range regressions {
				if regression == exemption.text() {
					exemptionUsed[exemption.text()] = true
					continue
				}
				kept = append(kept, regression)
			}
			regressions = kept
		}
		if len(regressions) > 0 {
			t.Errorf("migration %04d_%s is not additive:\n  %s",
				migration.Version, migration.Name, strings.Join(regressions, "\n  "))
		}
		steps++
		t.Logf("%04d_%s: +%d relation(s), +%d column(s)", migration.Version, migration.Name,
			len(after.relations)-len(before.relations), len(after.columns)-len(before.columns))
	}
	for _, exemption := range additiveExemptions {
		if !exemptionUsed[exemption.text()] {
			t.Errorf("stale additive exemption, remove it: migration %04d %q %q (%s)",
				exemption.version, exemption.name, exemption.text(), exemption.reason)
		}
	}
	if steps != len(migrations) {
		t.Fatalf("checked %d step(s) of %d", steps, len(migrations))
	}
	if steps == 0 {
		t.Fatal("no migrations were stepped through; this proves nothing")
	}
}

// TestAdditiveDiffCatchesDestructiveMigrations is the control. Each synthetic
// migration below is one a real reviewer found the retired text guard
// accepting, applied for real, and the diff must catch every one.
func TestAdditiveDiffCatchesDestructiveMigrations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cases := []struct {
		name  string
		setup string // optional DDL applied before the snapshot
		sql   string
		want  string
	}{
		{
			name: "ALTER COLUMN erasure (codex round 2, missed by the regexp)",
			sql: `ALTER TABLE principals ALTER COLUMN display_name DROP NOT NULL;
			      ALTER TABLE principals ALTER COLUMN display_name TYPE text USING NULL::text;`,
			want: "lost NOT NULL",
		},
		{
			name: "dropped column",
			sql:  `ALTER TABLE principals DROP COLUMN display_name;`,
			want: "disappeared",
		},
		{
			name: "dropped table",
			sql:  `DROP TABLE refresh_credentials;`,
			want: "disappeared",
		},
		{
			name: "dynamic SQL drop (codex round 1, missed by the regexp)",
			sql:  `DO $$ BEGIN EXECUTE 'DROP ' || 'TABLE refresh_credentials'; END $$;`,
			want: "disappeared",
		},
		{
			// lane-auth-contracts' construction, executed: a single migration
			// that drops a CHECK, a UNIQUE, a FOREIGN KEY, a DEFAULT and a
			// TRIGGER and changes a COLLATION, while leaving relations,
			// columns, types and NOT NULL byte-identical. The first version
			// of diffIsAdditive accepted all six.
			name: "six integrity losses with columns byte-identical",
			setup: `CREATE TABLE auth.demo (
			            id integer PRIMARY KEY,
			            email text NOT NULL,
			            tier text NOT NULL DEFAULT 'free',
			            quota integer NOT NULL,
			            CONSTRAINT demo_quota_sane CHECK (quota > 0),
			            CONSTRAINT demo_email_unique UNIQUE (email));
			        CREATE TABLE auth.demo_child (
			            id integer PRIMARY KEY,
			            demo_id integer NOT NULL REFERENCES auth.demo(id));
			        CREATE FUNCTION auth.demo_touch() RETURNS trigger LANGUAGE plpgsql
			            AS 'BEGIN RETURN NEW; END';
			        CREATE TRIGGER demo_touch_trg BEFORE UPDATE ON auth.demo
			            FOR EACH ROW EXECUTE FUNCTION auth.demo_touch();`,
			sql: `ALTER TABLE auth.demo DROP CONSTRAINT demo_quota_sane;
			      ALTER TABLE auth.demo DROP CONSTRAINT demo_email_unique;
			      ALTER TABLE auth.demo_child DROP CONSTRAINT demo_child_demo_id_fkey;
			      ALTER TABLE auth.demo ALTER COLUMN tier DROP DEFAULT;
			      ALTER TABLE auth.demo ALTER COLUMN email TYPE text COLLATE "C";
			      DROP TRIGGER demo_touch_trg ON auth.demo;`,
			want: "dropped",
		},
		{
			name: "narrowed type",
			sql:  `ALTER TABLE principals ALTER COLUMN display_name TYPE varchar(8);`,
			want: "changed type",
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			env := newAuthMigrationOnly(t, ctx)
			migrations, err := Migrations()
			if err != nil {
				t.Fatalf("Migrations: %v", err)
			}
			for _, migration := range migrations {
				if err := applyOne(ctx, env.conn, env.options, migration); err != nil {
					t.Fatalf("apply %04d: %v", migration.Version, err)
				}
			}

			if testCase.setup != "" {
				if _, err := env.conn.Exec(ctx, testCase.setup); err != nil {
					t.Fatalf("setup: %v", err)
				}
			}
			before, err := snapshotSchema(ctx, env.conn, env.schema)
			if err != nil {
				t.Fatalf("snapshot before: %v", err)
			}
			hostile := Migration{Version: len(migrations) + 1, Name: "hostile", SQL: testCase.sql}
			if err := applyOne(ctx, env.conn, env.options, hostile); err != nil {
				t.Fatalf("the hostile migration did not apply, so this proves nothing: %v", err)
			}
			after, err := snapshotSchema(ctx, env.conn, env.schema)
			if err != nil {
				t.Fatalf("snapshot after: %v", err)
			}

			regressions := diffIsAdditive(before, after)
			if len(regressions) == 0 {
				t.Fatalf("the additive diff accepted a destructive migration:\n%s", testCase.sql)
			}
			// Log EVERY regression, not only the ones matching `want`. Logging
			// just the match hides what else the diff caught -- and for the
			// six-way case it hid whether the DEFAULT and COLLATION losses
			// were detected at all, which are the two subtlest of the six.
			var matched bool
			for _, regression := range regressions {
				t.Logf("caught: %s", regression)
				if strings.Contains(regression, testCase.want) {
					matched = true
				}
			}
			if !matched {
				t.Fatalf("caught %v, but none mentions %q", regressions, testCase.want)
			}
		})
	}
}
