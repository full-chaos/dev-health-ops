package admin

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const orgCreateSlugKey = "FROM organizations WHERE lower(slug) = $1"

// idInsertDB is a provisionDB that keeps the arguments of each organization insert.
type idInsertDB struct {
	*provisionDB
	inserts [][]any
}

func (d *idInsertDB) Begin(context.Context) (pgx.Tx, error) {
	d.add("BEGIN")
	return &idInsertTx{provisionTx: &provisionTx{db: d.provisionDB}, owner: d}, nil
}

type idInsertTx struct {
	*provisionTx
	owner *idInsertDB
}

func (t *idInsertTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.Contains(sql, "INSERT INTO organizations") {
		t.owner.inserts = append(t.owner.inserts, args)
	}
	return t.provisionTx.Exec(ctx, sql, args...)
}

func createWithID(rows map[string][]any, in CreateOrgInput) (*idInsertDB, *CreateOrgResult, error) {
	db := &idInsertDB{provisionDB: &provisionDB{rows: rows}}
	result, err := Operator{db: db}.CreateOrg(context.Background(), in)
	return db, result, err
}

func requireRefusal(t *testing.T, db *idInsertDB, err error, want string) {
	t.Helper()
	var refusal *OperatorError
	if !errors.As(err, &refusal) || refusal.Message != want {
		t.Fatalf("err %v, want the refusal %q", err, want)
	}
	if len(db.inserts) != 0 {
		t.Fatalf("an organization was inserted: %v", db.inserts)
	}
}

func TestCreateOrgUsesTheGivenID(t *testing.T) {
	db, result, err := createWithID(nil, CreateOrgInput{ID: strp(provOrg.String()), Name: "Acme", Tier: "enterprise"})
	if err != nil {
		t.Fatal(err)
	}
	if len(db.inserts) != 1 || db.inserts[0][0] != provOrg {
		t.Fatalf("insert arguments %v, want the id %v first", db.inserts, provOrg)
	}
	if result.Org.ID != provOrg {
		t.Fatalf("result id %v, want %v", result.Org.ID, provOrg)
	}
}

func TestCreateOrgRefusesAnExistingID(t *testing.T) {
	db, _, err := createWithID(map[string][]any{orgCreateIDRead: orgBornRow()},
		CreateOrgInput{ID: strp(provOrg.String()), Name: "Acme", Tier: "enterprise"})
	requireRefusal(t, db, err, "Organization id already exists")
}

func TestCreateOrgRefusesADeletedOrgID(t *testing.T) {
	db, _, err := createWithID(map[string][]any{"FROM org_deletion_records": {1}},
		CreateOrgInput{ID: strp(provOrg.String()), Name: "Acme", Tier: "enterprise"})
	requireRefusal(t, db, err, "Organization id was deleted before and cannot be reused")
}

func TestCreateOrgWithIDRefusesAClashingExplicitSlug(t *testing.T) {
	db, _, err := createWithID(map[string][]any{orgCreateSlugKey: orgBornRow()},
		CreateOrgInput{ID: strp(provOrg.String()), Name: "Acme", Slug: strp("acme"), Tier: "enterprise"})
	requireRefusal(t, db, err, "Organization slug already exists")
}

func TestCreateOrgRefusesAMalformedGivenIDBeforeAnyCall(t *testing.T) {
	db, _, err := createWithID(nil, CreateOrgInput{ID: strp("not-a-uuid"), Name: "Acme", Tier: "enterprise"})
	requireRefusal(t, db, err, "Invalid organization id")
	if len(db.log) != 0 {
		t.Fatalf("database calls %v, want none", db.log)
	}
}
