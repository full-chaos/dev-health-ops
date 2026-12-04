-- 0059 the last applied tier intent of an organization (CHAOS-14763). ADDITIVE ONLY. See 0001's header.
--
-- With AUTH_ORG_WRITES_OWNED, auth-service applies go-api's tier intents to public.organizations (org.Store.ApplyTier).
-- go-api numbers its intents per organization; an intent at or below the one applied last is stale and writes nothing,
-- so a late or replayed intent never undoes a newer one. NULL: no intent applied yet. The column rides the guarded
-- organizations row, so it is written only inside audit.Commit.
ALTER TABLE organizations ADD COLUMN tier_intent_seq bigint CHECK (tier_intent_seq > 0);
