package authconfig

import (
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// WarnInvalidOwnedSwitches writes one WARN for each named owned switch whose value is not a bool (ownedswitch.Warn with
// resolved off): the switch reads as off and the process starts. With count it also ticks ownedswitch.IgnoredMetric once
// for that switch. A valid value (unset, empty, true or false) writes and ticks nothing.
func WarnInvalidOwnedSwitches(lookup secrets.LookupEnv, logger *slog.Logger, count bool, names ...string) {
	for _, name := range names {
		if on, valid := ownedSwitchValue(lookup, name); !valid {
			ownedswitch.Warn(lookup, logger, count, name, on)
		}
	}
}

// WarnInvalidPlatformRolesSwitch writes one WARN, and with count one tick, when AUTH_PLATFORM_ROLES_OWNED is not a bool:
// rule.OwnedFromLookup reads it as on (fail closed) and the process starts. A valid value writes and ticks nothing.
func WarnInvalidPlatformRolesSwitch(lookup secrets.LookupEnv, logger *slog.Logger, count bool) {
	if on, valid := rule.OwnedFromLookup(lookup); !valid {
		ownedswitch.Warn(lookup, logger, count, rule.OwnedEnv, on)
	}
}
