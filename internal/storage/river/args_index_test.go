package riverstore

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/jackc/pgx/v5"
)

type jobArgsIndexRow struct {
	valid bool
	err   error
}

func (row jobArgsIndexRow) Scan(dest ...any) error {
	if row.err != nil {
		return row.err
	}
	*(dest[0].(*bool)) = row.valid
	return nil
}

type jobArgsIndexFake struct {
	row  jobArgsIndexRow
	args []any
}

func (fake *jobArgsIndexFake) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	fake.args = args
	return fake.row
}

func TestCheckJobArgsIndexClassifiesCatalogAnswers(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		row  jobArgsIndexRow
		want JobArgsIndexPosture
		ok   bool
	}{
		{"valid", jobArgsIndexRow{valid: true}, JobArgsIndexPosture{Present: true, Valid: true}, true},
		{"invalid", jobArgsIndexRow{valid: false}, JobArgsIndexPosture{Present: true}, false},
		{"missing", jobArgsIndexRow{err: pgx.ErrNoRows}, JobArgsIndexPosture{}, false},
	} {
		fake := &jobArgsIndexFake{row: test.row}
		got, err := CheckJobArgsIndex(context.Background(), fake, "river")
		if err != nil || got != test.want || got.OK() != test.ok {
			t.Fatalf("%s: got %+v ok=%v err=%v", test.name, got, got.OK(), err)
		}
		if len(fake.args) != 2 || fake.args[0] != "river" || fake.args[1] != JobArgsIndexName {
			t.Fatalf("%s: args %v", test.name, fake.args)
		}
	}
}

func TestCheckJobArgsIndexQueryFailureIsUnavailableNotMissing(t *testing.T) {
	t.Parallel()
	fake := &jobArgsIndexFake{row: jobArgsIndexRow{err: errors.New("synthetic driver failure")}}
	got, err := CheckJobArgsIndex(context.Background(), fake, "river")
	if !errors.Is(err, ErrSchemaCheckUnavailable) || got != (JobArgsIndexPosture{}) {
		t.Fatalf("got %+v err=%v", got, err)
	}
}

func TestCheckJobArgsIndexRefusesBadSchema(t *testing.T) {
	t.Parallel()
	if _, err := CheckJobArgsIndex(context.Background(), &jobArgsIndexFake{}, "Bad Schema"); !errors.Is(err, ErrMigrationConfiguration) {
		t.Fatalf("err = %v", err)
	}
}

func TestJobArgsIndexSQLUsesOnlyDeclaredAliases(t *testing.T) {
	t.Parallel()
	declared := map[string]bool{"pg_catalog": true}
	for _, match := range regexp.MustCompile(`(?i)\bAS\s+([a-z_][a-z0-9_]*)`).FindAllStringSubmatch(jobArgsIndexSQL, -1) {
		declared[match[1]] = true
	}
	for _, match := range regexp.MustCompile(`\b([a-z_][a-z0-9_]*)\.[a-z_][a-z0-9_]*`).FindAllStringSubmatch(jobArgsIndexSQL, -1) {
		if !declared[match[1]] {
			t.Errorf("SQL qualifier %q has no AS alias", match[1])
		}
	}
}
