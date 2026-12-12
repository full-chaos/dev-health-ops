package identity

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// recordingTx is an AdminTx that records each statement in order; every EXISTS read answers false.
type recordingTx struct{ statements []string }

func (r *recordingTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	r.statements = append(r.statements, sql)
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (r *recordingTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	r.statements = append(r.statements, sql)
	return falseRow{}
}

type falseRow struct{}

func (falseRow) Scan(dest ...any) error {
	for _, d := range dest {
		if b, ok := d.(*bool); ok {
			*b = false
		}
	}
	return nil
}

// The platform role grant of a create runs inside the create's one Apply, after the principal, auth.users and
// public.users inserts on the same transaction, and its failure is the Apply's failure: audit.Commit then rolls the
// whole transaction back (internal/audit atomicity_integration_test.go), so a failed grant leaves no user and no
// principal. The create never commits the user first and grants after.
func TestAdminCreateGrantFaultFailsTheOneApply(t *testing.T) {
	tx := &recordingTx{}
	fault := errors.New("grant refused")
	p := planAdminCreate(AdminCreateRequest{Email: " Admin@Example.com ", Verified: true})
	granted := 0
	err := applyAdminCreate(context.Background(), tx, `"auth"`, p, nil, func(context.Context) error {
		granted++
		var inserts []string
		for _, s := range tx.statements {
			if strings.HasPrefix(strings.TrimSpace(s), "INSERT INTO") {
				inserts = append(inserts, strings.Fields(s)[2])
			}
		}
		if strings.Join(inserts, " ") != `"auth".principals "auth".users public.users` {
			t.Errorf("the grant ran after inserts %v, want the principal, auth.users and public.users rows first", inserts)
		}
		return fault
	})
	if !errors.Is(err, fault) {
		t.Fatalf("applyAdminCreate = %v, want the grant's failure as the Apply's error", err)
	}
	if granted != 1 {
		t.Fatalf("the grant ran %d times, want once", granted)
	}
}

// The create stores go-api's forms: the email lower-cased and stripped, a blank username as "" and an absent one as
// NULL, the provider "local" only when none was sent (an explicit "" is kept).
func TestPlanAdminCreateKeepsGoAPIForms(t *testing.T) {
	blank, name, empty := "   ", " Bob ", ""
	p := planAdminCreate(AdminCreateRequest{Email: " Bob@Example.COM ", Username: &name})
	if p.Email != "bob@example.com" || p.Username == nil || *p.Username != "bob" || p.Provider != "local" {
		t.Fatalf("plan = email %q username %v provider %q", p.Email, p.Username, p.Provider)
	}
	if p := planAdminCreate(AdminCreateRequest{Email: "a@b", Username: &blank, AuthProvider: &empty}); p.Username == nil || *p.Username != "" || p.Provider != "" {
		t.Fatalf("blank username %v provider %q, want \"\" and \"\"", p.Username, p.Provider)
	}
	if p := planAdminCreate(AdminCreateRequest{Email: "a@b", Username: &empty}); p.Username != nil {
		t.Fatalf("empty username %v, want NULL", p.Username)
	}
}

// The update decides as go-api's updateUser does: an email that is empty or whose lower case is the stored address
// changes nothing; a verified flag equal to the stored one changes nothing.
func TestDecideAdminUpdateComparesInTheWritePathForm(t *testing.T) {
	cur := AdminUpdateCurrent{Email: "a@x.test", Verified: false}
	upper, empty, other := "A@X.test", "", " New@X.test"
	yes, no := true, false
	if d := DecideAdminUpdate(cur, AdminUpdatePatch{Email: &upper, Verified: &no}); !d.Empty() {
		t.Errorf("same address in upper case and the same flag: %+v, want no change", d)
	}
	if d := DecideAdminUpdate(cur, AdminUpdatePatch{Email: &empty}); !d.Empty() {
		t.Errorf("empty address: %+v, want no change", d)
	}
	d := DecideAdminUpdate(cur, AdminUpdatePatch{Email: &other, Verified: &yes})
	if d.Email == nil || *d.Email != "new@x.test" || d.Verified == nil || !*d.Verified {
		t.Errorf("new address and verified: %+v, want new@x.test and true", d)
	}
}

// scriptedTx answers each QueryRow with the next bool and each Exec with the next command tag.
type scriptedTx struct {
	bools []bool
	tags  []string
}

func (s *scriptedTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	tag := "UPDATE 1"
	if len(s.tags) > 0 {
		tag, s.tags = s.tags[0], s.tags[1:]
	}
	return pgconn.NewCommandTag(tag), nil
}

func (s *scriptedTx) QueryRow(context.Context, string, ...any) pgx.Row {
	value := true
	if len(s.bools) > 0 {
		value, s.bools = s.bools[0], s.bools[1:]
	}
	return scriptedRow{value}
}

type scriptedRow struct{ value bool }

func (r scriptedRow) Scan(dest ...any) error {
	for _, d := range dest {
		switch v := d.(type) {
		case *bool:
			*v = r.value
		case *uuid.UUID:
			*v = uuid.Nil
		}
	}
	return nil
}

// AlreadyDone is go-api's rule with no live go-api token (CHAOS-10408, CHAOS-11506): the user was inactive. An active
// user is not already done.
func TestAdminSoftDeleteAlreadyDoneIsGoAPIs(t *testing.T) {
	for _, c := range []struct {
		active   bool
		wantDone bool
	}{{false, true}, {true, false}} {
		tx := &scriptedTx{bools: []bool{true, c.active}}
		got, err := applyAdminSoftDelete(context.Background(), tx, `"auth"`, uuid.New())
		if err != nil {
			t.Fatal(err)
		}
		if got.WasActive != c.active || got.AlreadyDone != c.wantDone {
			t.Errorf("active %v: %+v, want already_done %v", c.active, got, c.wantDone)
		}
	}
}

// Every audit row an admin update writes passes the audit attribute vocabulary: the commit refuses a row outside it
// (round r1 P1-1: username, full_name and avatar_url were refused, so every profile update failed).
func TestAdminUpdateAuditRowsPassTheVocabulary(t *testing.T) {
	store := lazyOwnedStore(t)
	none := func(context.Context, audit.TxOps) error { return nil }
	name, full, avatar, email, yes := "Neo", "Thomas A.", "https://example.test/a.png", "new@example.test", true
	cur := AdminUpdateCurrent{Email: "old@example.test"}
	for label, req := range map[string]AdminUpdateRequest{
		"email":                {Email: &email},
		"verified":             {Verified: &yes},
		"profile only":         {Username: &name, FullName: &full, AvatarURL: &avatar},
		"email and profile":    {Email: &email, Username: &name, FullName: &full, AvatarURL: &avatar},
		"verified and profile": {Verified: &yes, AvatarURL: &avatar},
		"profile and role":     {Username: &name, Superuser: none},
	} {
		var rows []audit.AuditEvent
		oldMutation, oldProjection := commitMutation, commitPublicProjection
		commitMutation = func(_ context.Context, _ *pgxpool.Pool, _ authschema.ValidatedIdentifier, m audit.Mutation) error {
			rows = append(rows, m.Audit)
			return nil
		}
		commitPublicProjection = func(_ context.Context, _ *pgxpool.Pool, _ authschema.ValidatedIdentifier, event audit.AuditEvent,
			_ func(context.Context, audit.TxOps) (int64, error)) error {
			rows = append(rows, event)
			return nil
		}
		req.Principal, req.Actor, req.Authorize = uuid.New(), uuid.New(), none
		err := store.AdminUpdateUser(context.Background(), req, cur)
		commitMutation, commitPublicProjection = oldMutation, oldProjection
		if err != nil || len(rows) != 1 {
			t.Fatalf("%s: err %v, %d audit rows", label, err, len(rows))
		}
		if err := audit.ValidateAttributes(rows[0].Attributes); err != nil {
			t.Errorf("%s: the audit row is refused by the vocabulary: %v", label, err)
		}
	}
}

// failingExecTx answers every Exec with err.
type failingExecTx struct{ err error }

func (f failingExecTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, f.err
}
func (f failingExecTx) QueryRow(context.Context, string, ...any) pgx.Row { return falseRow{} }

// A username race (the unique ix_users_username on public.users) is a username refusal, not an email one (round r1
// P2).
func TestAdminPublicUsernameRaceIsUsernameTaken(t *testing.T) {
	race := &pgconn.PgError{Code: "23505", SchemaName: "public", TableName: "users", ConstraintName: "ix_users_username"}
	name := "neo"
	err := updatePublicUserRow(context.Background(), failingExecTx{race}, `UPDATE public.users SET username = $2, updated_at = now() WHERE id = $1`, uuid.New(), &name)
	if !errors.Is(err, ErrUsernameTaken) {
		t.Fatalf("a username race on update = %v, want ErrUsernameTaken", err)
	}
	email := &pgconn.PgError{Code: "23505", SchemaName: "public", TableName: "users", ConstraintName: "ix_users_email"}
	if err := updatePublicUserRow(context.Background(), failingExecTx{email}, `UPDATE public.users SET email = $2, updated_at = now() WHERE id = $1`, uuid.New(), &name); !errors.Is(err, ErrEmailTaken) {
		t.Fatalf("an email race on update = %v, want ErrEmailTaken (control)", err)
	}
}

// The create path maps a username race the same way (round r1 P2): the commit's unique violation on
// ix_users_username is ErrUsernameTaken, one on ix_users_email stays ErrEmailTaken.
func TestAdminCreateUsernameRaceIsUsernameTaken(t *testing.T) {
	store := lazyOwnedStore(t)
	none := func(context.Context, audit.TxOps) error { return nil }
	for index, want := range map[string]error{"ix_users_username": ErrUsernameTaken, "ix_users_email": ErrEmailTaken} {
		race := &pgconn.PgError{Code: "23505", SchemaName: "public", TableName: "users", ConstraintName: index}
		old := commitMutation
		commitMutation = func(context.Context, *pgxpool.Pool, authschema.ValidatedIdentifier, audit.Mutation) error {
			return fmt.Errorf("%w: applying the state mutation: %w", audit.ErrMutationFailed, race)
		}
		_, err := store.AdminCreateUser(context.Background(), AdminCreateRequest{Email: "a@example.test", Actor: uuid.New(), Authorize: none})
		commitMutation = old
		if !errors.Is(err, want) {
			t.Errorf("a create race on %s = %v, want %v", index, err, want)
		}
	}
}
