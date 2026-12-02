-- Revision 0170 (down_revision 0169), written by hand.
-- org_deletion_records is the durable trail of an organization delete (CHAOS-11730): who deleted which organization,
-- when, and what was purged. audit_logs goes with its organization (a purge target, and ON DELETE CASCADE), so the
-- trail lives here, with no foreign key on any column: no row is removed or changed by the purge or by a user delete.
-- The delete writes one 'postgres_purged' row in the purge's own transaction (a failed insert deletes nothing) and,
-- after the ClickHouse purge, one 'clickhouse_purged' or 'clickhouse_incomplete' row; run_id ties the rows of one run.
-- deleted_org_id is not named org_id: the table holds no organization-scoped data and is no purge target.
-- No name, slug, e-mail or free text is stored; postgres_rows names internal tables and their deleted row counts.
-- The api role inserts and reads; it holds no UPDATE and no DELETE. Expand-only: a new table.

CREATE TABLE public.org_deletion_records (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL,
    deleted_org_id uuid NOT NULL,
    event text NOT NULL,
    occurred_at timestamp with time zone NOT NULL DEFAULT now(),
    source text NOT NULL,
    actor_user_id uuid,
    org_row_deleted boolean,
    postgres_rows jsonb,
    postgres_total bigint,
    disabled_jobs bigint,
    credentials_deleted bigint,
    clickhouse_total bigint,
    clickhouse_tables integer,
    clickhouse_failed_tables integer,
    CONSTRAINT ck_org_deletion_records_event
        CHECK (event IN ('postgres_purged', 'clickhouse_purged', 'clickhouse_incomplete')),
    CONSTRAINT ck_org_deletion_records_source CHECK (source IN ('route', 'cli'))
);

CREATE INDEX ix_org_deletion_records_deleted_org_id_occurred_at
    ON public.org_deletion_records (deleted_org_id, occurred_at);
