-- Synthetic fixture (no prod literal) in the S0 shape (pm-guard/s0-12292/S0-OUT-1.txt): 4 orgs; 2 of them hold an ACTIVE ENABLED
-- agent_context_runtime override (c1_override 2, c6_active_enabled 2; one with no expiry, one with a future expiry) and a license
-- that is not Stripe-managed (c1_other 2); the other 2 orgs hold a Stripe license with no feature key and no override. No ask_dev
-- row, no license key, no bundle key (c1_license 0, c4 0, c5_ask_only 0).
INSERT INTO public.organizations (id, slug, name) VALUES
  ('00000000-0000-4000-8000-0000000000a1', 'ci-org-1', 'CI Org 1'),
  ('00000000-0000-4000-8000-0000000000a2', 'ci-org-2', 'CI Org 2'),
  ('00000000-0000-4000-8000-0000000000a3', 'ci-org-3', 'CI Org 3'),
  ('00000000-0000-4000-8000-0000000000a4', 'ci-org-4', 'CI Org 4');
INSERT INTO public.org_licenses (id, org_id, tier, features_override, managed_by, created_at, updated_at) VALUES
  ('00000000-0000-4000-8000-0000000000b1', '00000000-0000-4000-8000-0000000000a1', 'team', '{}', 'manual', '2026-11-01 00:00:00+00', '2026-11-01 00:00:00+00'),
  ('00000000-0000-4000-8000-0000000000b2', '00000000-0000-4000-8000-0000000000a2', 'team', '{}', 'manual', '2026-11-01 00:00:00+00', '2026-11-01 00:00:00+00'),
  ('00000000-0000-4000-8000-0000000000b3', '00000000-0000-4000-8000-0000000000a3', 'team', '{}', 'stripe', '2026-11-01 00:00:00+00', '2026-11-01 00:00:00+00'),
  ('00000000-0000-4000-8000-0000000000b4', '00000000-0000-4000-8000-0000000000a4', 'team', '{}', 'stripe', '2026-11-01 00:00:00+00', '2026-11-01 00:00:00+00');
INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, expires_at, config, reason, created_by, updated_by, created_at, updated_at) VALUES
  ('00000000-0000-4000-8000-0000000000c1', '00000000-0000-4000-8000-0000000000a1',
   (SELECT id FROM public.feature_flags WHERE key = 'agent_context_runtime'), true, NULL, '{"src":"ci"}', 'ci seed one', NULL, NULL,
   '2026-11-01 00:00:00+00', '2026-11-02 00:00:00+00'),
  ('00000000-0000-4000-8000-0000000000c2', '00000000-0000-4000-8000-0000000000a2',
   (SELECT id FROM public.feature_flags WHERE key = 'agent_context_runtime'), true, '2099-01-01 00:00:00+00', '{}', 'ci seed two', NULL, NULL,
   '2026-11-03 00:00:00+00', '2026-11-04 00:00:00+00');
