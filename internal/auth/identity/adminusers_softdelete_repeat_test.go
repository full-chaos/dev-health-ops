package identity

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// activeTx is recordingTx with public.users is_active read as active.
type activeTx struct{ recordingTx }

func (a *activeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	a.recordingTx.QueryRow(ctx, sql, args...)
	return trueRow{}
}

type trueRow struct{}

func (trueRow) Scan(dest ...any) error {
	for _, d := range dest {
		if b, ok := d.(*bool); ok {
			*b = true
		}
	}
	return nil
}

// CHAOS-13357 (the deleted go-api cell internal/adminops/users_delete_modes_integration_test.go
// TestUsersDeleteSoftOfADeactivatedUserStillEndsItsCredentials): a repeat soft delete of a user that is already
// inactive is AlreadyDone, and it still ends the user's credentials again: public.users token_version + 1 and
// auth.users legacy_token_version + 1, the same writes as the first soft delete of an active user.
func TestAdminSoftDeleteAlreadyDoneStillBumpsTheTokenVersions(t *testing.T) {
	bumps := []string{
		"UPDATE public.users SET is_active = false, token_version = token_version + 1",
		`UPDATE "auth".users SET legacy_token_version = legacy_token_version + 1`,
	}
	inactive := &recordingTx{}
	repeat, err := applyAdminSoftDelete(context.Background(), inactive, `"auth"`, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	if repeat.WasActive || !repeat.AlreadyDone {
		t.Fatalf("soft delete of an inactive user = %+v, want WasActive false and AlreadyDone true", repeat)
	}
	active := &activeTx{}
	first, err := applyAdminSoftDelete(context.Background(), active, `"auth"`, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	if !first.WasActive || first.AlreadyDone {
		t.Fatalf("soft delete of an active user = %+v, want WasActive true and AlreadyDone false", first)
	}
	for name, statements := range map[string][]string{"already done": inactive.statements, "first": active.statements} {
		all := strings.Join(statements, "\n")
		for _, want := range bumps {
			if n := strings.Count(all, want); n != 1 {
				t.Errorf("%s soft delete runs %q %d times, want once:\n%s", name, want, n, all)
			}
		}
	}
}
