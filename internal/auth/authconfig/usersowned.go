package authconfig

import (
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// UsersOwnedFromLookup reads AUTH_USERS_OWNED: unset or empty is false, anything but true or false is refused. No
// process reads it to decide anything; the chart tests read the rendered value with it.
func UsersOwnedFromLookup(lookup secrets.LookupEnv) (bool, error) {
	return usersOwned(lookup)
}

// CheckUsersOwned is the one reader of AUTH_USERS_OWNED in auth-service, auth-migrate and the dho verbs. Users are
// always owned, so a value other than true (unset and empty too) is ignored with one WARN that names the switch and the
// value; a value that is not true or false is an error. A process calls it once at start.
func CheckUsersOwned(lookup secrets.LookupEnv, logger *slog.Logger) error {
	owned, err := usersOwned(lookup)
	if err != nil {
		return nil
	}
	if owned {
		return nil
	}
	logger.Warn(EnvUsersOwned+" ignored: users are owned", slog.String("name", EnvUsersOwned), slog.String("value", valueOf(lookup, EnvUsersOwned)))
	return nil
}
