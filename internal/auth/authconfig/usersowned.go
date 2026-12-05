package authconfig

import (
	"context"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// UsersOwnedIgnoredMetric counts the starts that ignored AUTH_USERS_OWNED, by value_class.
const UsersOwnedIgnoredMetric = "auth_users_owned_ignored_total"

// UsersOwnedFromLookup reads AUTH_USERS_OWNED for the chart tests only: no process start reads it.
func UsersOwnedFromLookup(lookup secrets.LookupEnv) (bool, error) {
	return usersOwned(lookup)
}

// CheckUsersOwned is the one reader of AUTH_USERS_OWNED: any value but true is one WARN (class and length, never the value) and one counter tick, never an error.
func CheckUsersOwned(lookup secrets.LookupEnv, logger *slog.Logger) error {
	raw := valueOf(lookup, EnvUsersOwned)
	class := "invalid"
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true":
		return nil
	case "":
		class = "empty"
		if _, set := lookup(EnvUsersOwned); !set {
			class = "unset"
		}
	case "false":
		class = "false"
	}
	logger.Warn(EnvUsersOwned+" ignored: users are owned", slog.String("name", EnvUsersOwned), slog.String("value_class", class), slog.Int("value_len", len(raw)))
	counter, err := otel.GetMeterProvider().Meter("github.com/full-chaos/dev-health-ops/internal/auth/authconfig").Int64Counter(
		UsersOwnedIgnoredMetric, metric.WithDescription("Starts that ignored the users-owned switch because it was not true, by value class."))
	if err != nil {
		logger.Warn(UsersOwnedIgnoredMetric+" counter not registered", slog.String("error", err.Error()))
		return nil
	}
	counter.Add(context.Background(), 1, metric.WithAttributes(attribute.String("value_class", class)))
	return nil
}
