-- Revision 0175 downgrade (0175 -> 0174), the reverse of ../0175_widen_refund_amount_to_bigint.sql.
-- The migrator runs this file and the alembic_version update in one transaction. A stored value past the integer range
-- fails the cast (22003) and rolls the downgrade back: no value is cut to fit.
ALTER TABLE public.refunds
    ALTER COLUMN amount TYPE integer;
