-- Revision 0173 downgrade (0173 -> 0172), the reverse of ../0173_add_mint_sync_manual_trigger_function.sql.
-- The migrator runs this file and the alembic_version update in one transaction. Dropping a function drops its grants.
-- A binary that calls the function must not run on 0172: roll go-api and the scheduler back first.

DROP FUNCTION public.mint_sync_manual_trigger(
    text, uuid, uuid, text, text, timestamp with time zone, text, timestamp with time zone, timestamp with time zone,
    text[], text[], text, text
);
DROP FUNCTION public.refuse_sync_manual_trigger(text, text, text);
