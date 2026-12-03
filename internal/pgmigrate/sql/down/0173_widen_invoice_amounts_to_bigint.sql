-- Revision 0173 downgrade (0173 -> 0172), the reverse of ../0173_widen_invoice_amounts_to_bigint.sql.
-- The migrator runs this file and the alembic_version update in one transaction. A stored value past the integer range
-- fails the cast (22003) and rolls the downgrade back: no value is cut to fit.
ALTER TABLE public.invoices
    ALTER COLUMN amount_due TYPE integer,
    ALTER COLUMN amount_paid TYPE integer,
    ALTER COLUMN amount_remaining TYPE integer,
    ALTER COLUMN attempt_count TYPE integer;

ALTER TABLE public.invoice_line_items
    ALTER COLUMN amount TYPE integer,
    ALTER COLUMN quantity TYPE integer;
