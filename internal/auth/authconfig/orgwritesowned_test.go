package authconfig

import "testing"

func TestOrgWritesOwnedFromLookup(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, " FALSE ": false, "true": true, " True ": true} {
		got, err := OrgWritesOwnedFromLookup(func(name string) (string, bool) {
			if name != "AUTH_ORG_WRITES_OWNED" {
				return "", false
			}
			return value, value != ""
		})
		if err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", value, got, err, want)
		}
	}
	for _, bad := range []string{"1", "yes", "on", "maybe"} {
		if _, err := OrgWritesOwnedFromLookup(func(string) (string, bool) { return bad, true }); err == nil {
			t.Errorf("%q is accepted", bad)
		}
	}
}

func TestLoadReadsTheOrgWritesOwnedSwitch(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, "true": true} {
		env := baseEnv()
		if value != "" {
			env[EnvOrgWritesOwned] = value
		}
		cfg, err := Load(Spec{LookupEnv: lookupFrom(env)})
		if err != nil {
			t.Fatalf("%q: %v", value, err)
		}
		if cfg.OrgWritesOwned != want {
			t.Errorf("%q: OrgWritesOwned = %v, want %v", value, cfg.OrgWritesOwned, want)
		}
	}
	env := baseEnv()
	env[EnvOrgWritesOwned] = "yes"
	if _, err := Load(Spec{LookupEnv: lookupFrom(env)}); err == nil {
		t.Error("AUTH_ORG_WRITES_OWNED=yes is accepted")
	}
}
