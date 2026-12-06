package authconfig

import "testing"

// A value of an owned switch that is not true or false (product rule 3: config hygiene never refuses the start) leaves
// the switch off and the load succeeds.
func TestLoadIgnoresAGarbageOwnedSwitchAndKeepsItOff(t *testing.T) {
	for _, name := range []string{EnvSSOProvidersOwned, EnvOrgWritesOwned, EnvSSODomainProofs} {
		for _, garbage := range []string{"yes", "1", " TRUE x", "sk-test-0000000000000000synthetic"} {
			env := baseEnv()
			env[name] = garbage
			cfg, err := Load(Spec{LookupEnv: lookupFrom(env)})
			if err != nil {
				t.Errorf("%s=%q: Load = %v, want no error", name, garbage, err)
				continue
			}
			if on := map[string]bool{EnvSSOProvidersOwned: cfg.SSOProvidersOwned, EnvOrgWritesOwned: cfg.OrgWritesOwned, EnvSSODomainProofs: cfg.SSODomainProofs}[name]; on {
				t.Errorf("%s=%q: the switch is on, want off", name, garbage)
			}
		}
	}
}
