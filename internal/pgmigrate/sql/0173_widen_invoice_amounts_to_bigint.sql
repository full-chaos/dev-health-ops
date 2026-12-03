-- Revision 0173 (down_revision 0172), written by hand.
-- Stripe sends invoice amounts, line amounts and quantities as 64-bit integers; these columns were integer (int4), so the
-- Go invoice webhook refused, and stored nothing for, any invoice with a value past 2147483647 (CHAOS-6613). Every
-- integer column the webhook writes on invoices and invoice_line_items becomes bigint. Values do not change.
-- int4 -> int8 is not binary-coercible: each ALTER TABLE rewrites its table and rebuilds the table's indexes once (all
-- of its columns in one statement), under ACCESS EXCLUSIVE until the walk commits. Billing tables are small (one row
-- per Stripe invoice; line items a small multiple). The defaults keep their values. The api role's table grants stay.

ALTER TABLE public.invoices
    ALTER COLUMN amount_due TYPE bigint,
    ALTER COLUMN amount_paid TYPE bigint,
    ALTER COLUMN amount_remaining TYPE bigint,
    ALTER COLUMN attempt_count TYPE bigint;

ALTER TABLE public.invoice_line_items
    ALTER COLUMN amount TYPE bigint,
    ALTER COLUMN quantity TYPE bigint;
