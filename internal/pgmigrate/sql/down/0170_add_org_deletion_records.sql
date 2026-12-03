-- Revision 0170 downgrade (0170 -> 0169), the reverse of ../0170_add_org_deletion_records.sql.
-- The migrator runs this file and the alembic_version update in one transaction. Dropping the table drops its index,
-- its constraints and its grants with it.

DROP TABLE public.org_deletion_records;
