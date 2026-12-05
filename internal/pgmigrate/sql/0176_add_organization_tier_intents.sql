-- Revision 0176 (down_revision 0175), written by hand.
-- organization_tier_intents is go-api's queue of organization tier changes while auth-service owns the organizations
-- row writes (AUTH_ORG_WRITES_OWNED, CHAOS-14911): a Stripe webhook or the admin PATCH records an intent in its own
-- transaction instead of writing organizations.tier, and go-api sends the intents of one organization to auth-service's
-- tier-apply route oldest first. intent_seq is the organization's sequence (auth-service applies only a newer one);
-- managed_by is set by an admin intent only. delivered_at is set once auth-service answered (applied or stale);
-- dead_lettered_at once it refused the intent itself (400, 403, 404), which holds the organization's later intents.
-- With the switch off nothing reads or writes the table. The api role inserts, reads and updates; it holds no DELETE
-- (the organization's delete removes its rows by the foreign key). Expand-only: a new table.

CREATE TABLE public.organization_tier_intents (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id uuid NOT NULL REFERENCES public.organizations (id) ON DELETE CASCADE,
    intent_seq bigint NOT NULL,
    tier text NOT NULL,
    managed_by text,
    source text NOT NULL,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    delivered_at timestamp with time zone,
    dead_lettered_at timestamp with time zone,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamp with time zone,
    last_error_class text,
    CONSTRAINT uq_organization_tier_intents_org_id_intent_seq UNIQUE (org_id, intent_seq),
    CONSTRAINT ck_organization_tier_intents_source CHECK (source IN ('stripe', 'admin')),
    CONSTRAINT ck_organization_tier_intents_intent_seq CHECK (intent_seq > 0)
);

CREATE INDEX ix_organization_tier_intents_pending
    ON public.organization_tier_intents (org_id, intent_seq)
    WHERE delivered_at IS NULL AND dead_lettered_at IS NULL;
