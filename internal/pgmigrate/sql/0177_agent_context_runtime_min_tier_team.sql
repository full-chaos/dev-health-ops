-- Revision 0177 (down_revision 0176), written by hand.
-- agent_context_runtime (the hosted MCP data tools) comes with the team and enterprise plans: the owner rule is "paid
-- plans only". licensing.Decide reads the tier bar from this feature_flags row (LoadState), not from the Go registry.
-- The baseline seeded the row at community, when the key was an explicit-purchase feature and no tier opened it. From
-- this revision a team or enterprise organization holds it by its plan; a community organization holds it only by a
-- grant (an org override, a license features_override key or a plan bundle), and an org override can still deny it at
-- any tier. Only a row still at community moves: a row an operator set to another tier keeps it. Data only: one row.

UPDATE public.feature_flags
SET min_tier = 'team', updated_at = now()
WHERE key = 'agent_context_runtime' AND min_tier = 'community';
