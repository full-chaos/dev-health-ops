-- Revision 0176 downgrade (0176 -> 0175), the reverse of ../0176_add_organization_tier_intents.sql.
-- The migrator runs this file and the alembic_version update in one transaction. Dropping the table drops its index,
-- its constraints and its grants with it; an undelivered intent is lost (drain the queue before the downgrade).

DROP TABLE public.organization_tier_intents;
