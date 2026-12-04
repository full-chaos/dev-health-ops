package admin

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// failingDB fails the test on any database call.
type failingDB struct{ t *testing.T }

func (d failingDB) Begin(context.Context) (pgx.Tx, error) {
	d.t.Error("a refused users write opened a transaction")
	return nil, errors.New("unexpected database call")
}

func (d failingDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.t.Error("a refused users write ran a statement")
	return pgconn.CommandTag{}, errors.New("unexpected database call")
}

func (d failingDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	d.t.Error("a refused users write ran a query")
	return nil, errors.New("unexpected database call")
}

func (d failingDB) QueryRow(context.Context, string, ...any) pgx.Row {
	d.t.Error("a refused users write ran a query")
	return failingRow{}
}

type failingRow struct{}

func (failingRow) Scan(...any) error { return errors.New("unexpected database call") }

// auth-service owns users: an operator update that writes a public.users
// column refuses before it opens a transaction (the pool is nil: any database
// work panics).
func TestUsersOwnedOperatorVerbsRefuseBeforeAnyDatabaseWork(t *testing.T) {
	operator := Operator{}
	ctx := context.Background()
	email, password, newName, yes := "a@example.test", "long-enough-password", "new name", true
	for name, in := range map[string]UpdateUserInput{
		"update profile":                   {Email: &email, FullName: &newName},
		"update password":                  {Email: &email, Password: &password},
		"update superuser":                 {Email: &email, Superuser: &yes},
		"update profile with a membership": {Email: &email, FullName: &newName, MembershipOrg: &email},
	} {
		t.Run(name, func(t *testing.T) {
			var err error
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						err = fmt.Errorf("went past the refusal to the database: %v", recovered)
					}
				}()
				_, err = operator.UpdateUser(ctx, in)
			}()
			if !errors.Is(err, ErrUsersOwned) {
				t.Fatalf("err = %v, want ErrUsersOwned", err)
			}
		})
	}
}
