package riverstore

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// JobArgsIndexName is the GIN index River migration 002 puts on river_job.args.
// The strand surveys reach the outbox through it.
const JobArgsIndexName = "river_job_args_index"

// JobArgsIndexPosture is what pg_catalog says about JobArgsIndexName.
type JobArgsIndexPosture struct {
	Present bool
	Valid   bool
}

// OK reports an index that exists and is valid.
func (posture JobArgsIndexPosture) OK() bool { return posture.Present && posture.Valid }

type jobArgsIndexQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const jobArgsIndexSQL = `
	SELECT idx.indisvalid
	FROM pg_catalog.pg_index AS idx
	JOIN pg_catalog.pg_class AS index_class ON index_class.oid = idx.indexrelid
	JOIN pg_catalog.pg_class AS table_class ON table_class.oid = idx.indrelid
	JOIN pg_catalog.pg_namespace AS ns ON ns.oid = table_class.relnamespace
	WHERE ns.nspname = $1
		AND table_class.relname = 'river_job'
		AND index_class.relname = $2
`

// CheckJobArgsIndex is a read-only catalog check. A query failure is returned
// as ErrSchemaCheckUnavailable: it says nothing about the index.
func CheckJobArgsIndex(ctx context.Context, querier jobArgsIndexQuerier, schema string) (JobArgsIndexPosture, error) {
	if querier == nil || !validIdentifier(schema) {
		return JobArgsIndexPosture{}, ErrMigrationConfiguration
	}
	var valid bool
	err := querier.QueryRow(ctx, jobArgsIndexSQL, schema, JobArgsIndexName).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return JobArgsIndexPosture{}, nil
	}
	if err != nil {
		return JobArgsIndexPosture{}, ErrSchemaCheckUnavailable
	}
	return JobArgsIndexPosture{Present: true, Valid: valid}, nil
}
