package authconfig

import "testing"

// A value of AUTH_PLATFORM_ROLES_OWNED that is not true or false is no configuration error: auth-service reads it as on
// (fail closed), never as off.
func TestAuthConfigLoadReadsAGarbagePlatformRolesSwitchAsOn(t *testing.T) {
	for _, value := range []string{"maybe", "sk-test-0000000000000000synthetic"} {
		env := baseEnv()
		env["AUTH_PLATFORM_ROLES_OWNED"] = value
		cfg, err := Load(Spec{LookupEnv: lookupFrom(env)})
		if err != nil || !cfg.PlatformRolesOwned {
			t.Errorf("AUTH_PLATFORM_ROLES_OWNED=%q: owned %v error %v, want on and no error", value, cfg.PlatformRolesOwned, err)
		}
	}
}
