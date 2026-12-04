package authconfig

import "testing"

func TestSSODomainProofsFromLookup(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, " FALSE ": false, "true": true, " True ": true} {
		got, err := SSODomainProofsFromLookup(func(name string) (string, bool) {
			if name != "AUTH_SSO_DOMAIN_PROOFS" {
				return "", false
			}
			return value, value != ""
		})
		if err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", value, got, err, want)
		}
	}
	for _, bad := range []string{"1", "yes", "on", "maybe"} {
		if _, err := SSODomainProofsFromLookup(func(string) (string, bool) { return bad, true }); err == nil {
			t.Errorf("%q is accepted", bad)
		}
	}
}

func TestLoadReadsTheSSODomainProofsSwitchDefaultOff(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, "true": true} {
		env := baseEnv()
		if value != "" {
			env[EnvSSODomainProofs] = value
		}
		cfg, err := Load(Spec{LookupEnv: lookupFrom(env)})
		if err != nil {
			t.Fatalf("%q: %v", value, err)
		}
		if cfg.SSODomainProofs != want {
			t.Errorf("%q: SSODomainProofs = %v, want %v", value, cfg.SSODomainProofs, want)
		}
	}
	env := baseEnv()
	env[EnvSSODomainProofs] = "yes"
	if _, err := Load(Spec{LookupEnv: lookupFrom(env)}); err == nil {
		t.Error("AUTH_SSO_DOMAIN_PROOFS=yes is accepted")
	}
}

// The switch adds no start dependency: with it on, a pod without session secrets needs no AUTH_VALKEY_URI and builds no
// counter store (LimitedRoutesMounted, which alone gates the Valkey client and its readiness check, does not move), and
// with session secrets the store is the one the session routes already need.
func TestTheSSODomainProofsSwitchAddsNoStartDependency(t *testing.T) {
	for _, on := range []string{"false", "true"} {
		env := baseEnv()
		env[EnvSSODomainProofs] = on
		cfg, err := Load(Spec{LookupEnv: lookupFrom(env)})
		if err != nil {
			t.Fatalf("switch %s without session secrets or AUTH_VALKEY_URI: %v", on, err)
		}
		if cfg.LimitedRoutesMounted() {
			t.Fatalf("switch %s without session secrets: a limited route is reported mounted, so a Valkey client and its readiness check would start", on)
		}
		session := withValkey(sessionEnv(testRateKey, testSuccessorKey), testLimitedValkeyURI)
		session[EnvSSODomainProofs] = on
		cfg, err = Load(Spec{LookupEnv: lookupFrom(session)})
		if err != nil || !cfg.LimitedRoutesMounted() {
			t.Fatalf("switch %s with the session routes: err %v, limited %v", on, err, cfg.LimitedRoutesMounted())
		}
	}
}
