package authconfig

import (
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// UsersOwnedFromLookup reads AUTH_USERS_OWNED with the rule auth-service
// applies: unset or empty is false, anything but true or false is refused. The
// grants pass and the operator verbs use it so every process agrees on the
// switch.
func UsersOwnedFromLookup(lookup secrets.LookupEnv) (bool, error) {
	return usersOwned(lookup)
}

// CheckUsersOwned is the dho verbs' one reader of AUTH_USERS_OWNED (CHAOS-13382). Users are always owned, so a value
// other than true (unset and empty too) is ignored with one WARN that names the switch and the value; a value that is
// not true or false is an error. A verb calls it once per process.
func CheckUsersOwned(lookup secrets.LookupEnv, logger *slog.Logger) error {
	owned, err := usersOwned(lookup)
	if err != nil || owned {
		return err
	}
	logger.Warn(EnvUsersOwned+" ignored: users are owned", slog.String("name", EnvUsersOwned), slog.String("value", valueOf(lookup, EnvUsersOwned)))
	return nil
}
