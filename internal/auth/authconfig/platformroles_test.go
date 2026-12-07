package authconfig

import (
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/platform/usersownedswitch"
)

var switchValues = []string{"", "false", "true", "TRUE", " true ", "False", "yes", "0", "on", "1"}

// auth-service reads AUTH_PLATFORM_ROLES_OWNED through the one parse; a value that is not a bool loads as on.
func TestPlatformRolesOwnedIsParsedByOneFunction(t *testing.T) {
	for _, value := range switchValues {
		env := baseEnv()
		env[rule.OwnedEnv] = value
		cfg, err := Load(Spec{LookupEnv: lookupFrom(env)})
		want, _ := rule.OwnedFromLookup(lookupFrom(env))
		if err != nil || cfg.PlatformRolesOwned != want {
			t.Errorf("%q: owned %v err %v, want %v and no error", value, cfg.PlatformRolesOwned, err, want)
		}
	}
}

// The switch accepts exactly the values AUTH_USERS_OWNED accepts, with the same reading; a value the users parse
// refuses is not valid here and reads as on.
func TestPlatformRolesOwnedParsesLikeUsersOwned(t *testing.T) {
	for _, value := range switchValues {
		on, valid := rule.OwnedFromLookup(func(name string) (string, bool) { return value, name == rule.OwnedEnv })
		class := usersownedswitch.Parse(func(name string) (string, bool) { return value, name == EnvUsersOwned })
		usersValid, users := class != usersownedswitch.ClassInvalid, class == usersownedswitch.ClassOwned
		if valid != usersValid || (valid && on != users) || (!valid && !on) {
			t.Errorf("%q: platform roles on=%v valid=%v, users on=%v valid=%v", value, on, valid, users, usersValid)
		}
	}
}
