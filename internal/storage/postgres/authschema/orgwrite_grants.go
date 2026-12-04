package authschema

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// OrganizationWriteGrant is what the auth runtime role holds on go-api's public.organizations row while auth-service owns
// the organization writes (the OrgWritesOwned switch, AUTH_ORG_WRITES_OWNED; internal/auth/org): column UPDATE of the
// profile (name, description), the onboarding stamp, the admin settings, the tier and managed_by, and is_active (written
// by suspend, reactivate and deprovision), and column SELECT of those the public read pass does not give. The row lock
// the verbs take needs the UPDATE. No table-level UPDATE, no INSERT beyond RegisterOrganizationGrants, no DELETE, no
// TRUNCATE; id, slug, stripe_customer_id and created_at stay go-api's. Off, the REVOKE ALL that publicReadStatements
// issues on the table removes it. The owner decision of 2026-12-03 on CHAOS-14763 replaces the D6651 rule that go-api
// keeps every update of an organization, for the organization row writes.
type OrganizationWriteGrant struct {
	Table  string
	Update []string
	Select []string
}

// OrganizationWriteGrants returns the grants the switch gives.
func OrganizationWriteGrants() OrganizationWriteGrant {
	return OrganizationWriteGrant{
		Table:  "organizations",
		Update: []string{"name", "description", "onboarding_integration_skipped_at", "settings", "tier", "managed_by", "is_active", "updated_at"},
		Select: []string{"description", "onboarding_integration_skipped_at", "settings", "managed_by"},
	}
}

// organizationWriteStatements grants OrganizationWriteGrants when the switch is on, and nothing when it is off.
func organizationWriteStatements(ctx context.Context, conn querier, options Options, logger *slog.Logger) ([]string, error) {
	if !options.OrgWritesOwned {
		return nil, nil
	}
	g := OrganizationWriteGrants()
	exists, err := publicTableState(ctx, conn, g.Table)
	if err != nil {
		return nil, err
	}
	if !exists {
		if options.RequirePublicTables {
			return nil, fmt.Errorf("%w: %s.%s", ErrPublicTableMissing, publicSchema, g.Table)
		}
		return nil, nil
	}
	roleID, err := NewValidatedIdentifier(options.RuntimeRole)
	if err != nil {
		return nil, err
	}
	tableID, err := NewValidatedIdentifier(g.Table)
	if err != nil {
		return nil, err
	}
	update, err := quotedColumns(g.Update)
	if err != nil {
		return nil, err
	}
	read, err := quotedColumns(g.Select)
	if err != nil {
		return nil, err
	}
	table := quoteIdentifier(mustValidatedIdentifier(publicSchema)) + "." + quoteIdentifier(tableID)
	role := quoteIdentifier(roleID)
	logger.InfoContext(ctx, "applying the organization write grant", "schema", publicSchema, "table", g.Table)
	return []string{
		fmt.Sprintf(`GRANT UPDATE (%s) ON TABLE %s TO %s`, strings.Join(update, ", "), table, role),
		fmt.Sprintf(`GRANT SELECT (%s) ON TABLE %s TO %s`, strings.Join(read, ", "), table, role),
	}, nil
}

// isOrganizationWriteColumn reports whether a public column privilege is one OrganizationWriteGrants declares.
func isOrganizationWriteColumn(table, privilege, column string) bool {
	g := OrganizationWriteGrants()
	if table != g.Table {
		return false
	}
	switch privilege {
	case "UPDATE":
		return slices.Contains(g.Update, column)
	case "SELECT":
		return slices.Contains(g.Select, column)
	}
	return false
}

// organizationWriteMissing reports each privilege of OrganizationWriteGrants the runtime role does not hold while the
// switch is on.
func organizationWriteMissing(ctx context.Context, conn *pgx.Conn, options Options) ([]Violation, error) {
	if !options.OrgWritesOwned {
		return nil, nil
	}
	g := OrganizationWriteGrants()
	exists, err := publicTableState(ctx, conn, g.Table)
	if err != nil || !exists {
		return nil, err
	}
	const detail = "declared in OrganizationWriteGrants (the switch is on) but the runtime role does not hold it (missing grant)"
	var violations []Violation
	for _, part := range []struct {
		privilege string
		names     []string
	}{{"UPDATE", g.Update}, {"SELECT", g.Select}} {
		for _, column := range part.names {
			var held bool
			if err := conn.QueryRow(ctx, `SELECT has_column_privilege($1, format('%I.%I', $2::text, $3::text), $4, $5)`,
				options.RuntimeRole, publicSchema, g.Table, column, part.privilege).Scan(&held); err != nil {
				return nil, fmt.Errorf("%w: column %s.%s.%s is missing or unreadable to the posture check",
					ErrMigrationFailed, publicSchema, g.Table, column)
			}
			if !held {
				violations = append(violations, Violation{Kind: "column", Schema: publicSchema,
					Object: g.Table + "." + column, Privilege: part.privilege, Detail: detail})
			}
		}
	}
	return violations, nil
}
