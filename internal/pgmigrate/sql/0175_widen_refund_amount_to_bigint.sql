-- Revision 0175 (down_revision 0174), written by hand.
-- Stripe sends a refund amount as a 64-bit integer, and refunds on an invoice widened to bigint in 0174 can pass 2147483647
-- (CHAOS-14852). refunds.amount was integer (int4): the refund route failed at the pending-row insert (22003, answered
-- 500) and the refund webhook refused, and stored nothing for, such an amount. The column becomes bigint. Values do not
-- change.
-- int4 -> int8 is not binary-coercible: the ALTER TABLE rewrites the table and rebuilds its indexes once, under
-- ACCESS EXCLUSIVE until the walk commits. The refunds table is small (one row per Stripe refund). The api role's table
-- grants stay.

ALTER TABLE public.refunds
    ALTER COLUMN amount TYPE bigint;
