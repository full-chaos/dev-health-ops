package authconfig

import "testing"

func TestOrgWritesOwnedFromLookup(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, " FALSE ": false, "fAlSe": false, "true": true, " True ": true, "tRuE": true, "1": false, "0": false, "t": false, "f": false, "yes": false, "on": false, "maybe": false} {
		got := OrgWritesOwnedFromLookup(func(name string) (string, bool) {
			if name != "AUTH_ORG_WRITES_OWNED" {
				return "", false
			}
			return value, value != ""
		})
		if got != want {
			t.Errorf("%q: %v; want %v", value, got, want)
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
	if cfg, err := Load(Spec{LookupEnv: lookupFrom(env)}); err != nil || cfg.OrgWritesOwned {
		t.Errorf("AUTH_ORG_WRITES_OWNED=yes: OrgWritesOwned %v, err %v; want off and no error", cfg.OrgWritesOwned, err)
	}
}
