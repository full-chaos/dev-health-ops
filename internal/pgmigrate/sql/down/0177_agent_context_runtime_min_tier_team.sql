-- Revision 0177 downgrade (0177 -> 0176), the reverse of ../0177_agent_context_runtime_min_tier_team.sql.
-- The migrator runs this file and the alembic_version update in one transaction. The row goes back to community; a row
-- an operator set to a tier other than team keeps it. Downgrade only together with a build from before 0177: a build
-- that opens agent_context_runtime by plan reads a community row as open for every organization.

UPDATE public.feature_flags
SET min_tier = 'community', updated_at = now()
WHERE key = 'agent_context_runtime' AND min_tier = 'team';
