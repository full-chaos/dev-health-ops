-- Revision 0169 downgrade (0169 -> 0168), the reverse of ../0169_add_sync_run_cancel_requests.sql.
-- The migrator runs this file and the alembic_version update in one transaction. Dropping the table drops its index,
-- its constraints and its grants with it.

DROP TABLE public.sync_run_cancel_requests;
