package server

import (
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"log/slog"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// queryAPISessionRead is the auth read the role must hold while auth-service
// owns sessions (AUTH_PROXY_SESSIONS, read as go-api reads it), or nil when the
// flag is off. While auth-service also owns the platform roles
// (AUTH_PLATFORM_ROLES_OWNED, rule.OwnedFromLookup) it carries the
// platform role read, which needs the session read. The schema is
// AUTH_DATABASE_SCHEMA, the one the session check reads.
func queryAPISessionRead(getenv getenvFunc) (*postgresstore.QueryAPISessionRead, error) {
	platformRolesOwned, err := queryAPIPlatformRolesOwned(getenv)
	if err != nil {
		return nil, err
	}
	raw := strings.TrimSpace(getenv("AUTH_PROXY_SESSIONS"))
	on := false
	if raw != "" {
		if on, err = strconv.ParseBool(raw); err != nil {
			return nil, fmt.Errorf("AUTH_PROXY_SESSIONS must be true or false")
		}
	}
	if !on {
		if platformRolesOwned {
			return nil, fmt.Errorf("%s is on: AUTH_PROXY_SESSIONS must be on too", rule.OwnedEnv)
		}
		return nil, nil
	}
	schema, err := policy.AuthSchemaFromEnv(getenv)
	if err != nil {
		return nil, err
	}
	read := postgresstore.QueryAPISessionReadFor(schema, platformRolesOwned)
	return &read, nil
}

// platformRolesOwnedEnv is rule.OwnedEnv, spelled here so the settings census
// can resolve the name the routes read.
const platformRolesOwnedEnv = "AUTH_PLATFORM_ROLES_OWNED"

// queryAPIPlatformRolesOwned reads AUTH_PLATFORM_ROLES_OWNED through the one parse. A value that is not a bool reads as
// on (warnInvalidPlatformRolesSwitch reports it once per Build), so the error is always nil.
func queryAPIPlatformRolesOwned(getenv getenvFunc) (bool, error) {
	on, _ := queryAPIPlatformRolesSwitch(getenv)
	return on, nil
}

// queryAPIPlatformRolesSwitch is rule.OwnedFromLookup over the one setting: whether the switch is on, and whether its
// value is a bool.
func queryAPIPlatformRolesSwitch(getenv getenvFunc) (on, valid bool) {
	value := getenv(platformRolesOwnedEnv)
	return rule.OwnedFromLookup(func(name string) (string, bool) {
		if name != platformRolesOwnedEnv {
			return "", false
		}
		return value, value != ""
	})
}

// warnInvalidPlatformRolesSwitch writes one WARN on the default logger, and ticks ownedswitch.IgnoredMetric once, when
// AUTH_PLATFORM_ROLES_OWNED is not a bool: query-api reads it as on and starts.
func warnInvalidPlatformRolesSwitch(getenv getenvFunc) {
	if on, valid := queryAPIPlatformRolesSwitch(getenv); !valid {
		ownedswitch.Warn(presentWhenSet(getenv), slog.Default(), true, rule.OwnedEnv, on)
	}
}

// warnInvalidStartSwitches writes the start WARNs of each Build: AUTH_PROXY_IMPERSONATION and AUTH_PLATFORM_ROLES_OWNED,
// one each when its value does not parse.
func warnInvalidStartSwitches(getenv getenvFunc) {
	warnInvalidImpersonationSwitch(getenv)
	warnInvalidPlatformRolesSwitch(getenv)
}

// queryAPIRiverSchema is the River schema the posture check asserts the role
// holds NO privilege on: RIVER_DATABASE_SCHEMA, defaulting to "river" like every
// other service (config.defaultRiverDatabaseSchema).
func queryAPIRiverSchema(getenv getenvFunc) string {
	if schema := strings.TrimSpace(getenv("RIVER_DATABASE_SCHEMA")); schema != "" {
		return schema
	}
	return "river"
}
