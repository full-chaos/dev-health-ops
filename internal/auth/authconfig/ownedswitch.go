package authconfig

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// OwnedSwitchIgnoredMetric counts the starts that read an owned switch as off because its value is not a bool, by name.
const OwnedSwitchIgnoredMetric = "auth_owned_switch_ignored_total"

// WarnInvalidOwnedSwitches writes one WARN for each named owned switch whose value is not a bool (the name, value_class
// invalid and the value length, never the value): the switch reads as off and the process starts. With count it also
// ticks OwnedSwitchIgnoredMetric once for that switch. A valid value (unset, empty, true or false) writes and ticks
// nothing.
func WarnInvalidOwnedSwitches(lookup secrets.LookupEnv, logger *slog.Logger, count bool, names ...string) {
	var counter metric.Int64Counter
	for _, name := range names {
		if _, valid := ownedSwitchValue(lookup, name); valid {
			continue
		}
		logger.Warn(name+" ignored: not true or false, the switch is off", slog.String("name", name),
			slog.String("value_class", "invalid"), slog.Int("value_len", len(valueOf(lookup, name))))
		if !count {
			continue
		}
		if counter == nil {
			var err error
			counter, err = otel.GetMeterProvider().Meter("github.com/full-chaos/dev-health-ops/internal/auth/authconfig").Int64Counter(
				OwnedSwitchIgnoredMetric, metric.WithDescription("Starts that read an owned switch as off because its value is not a bool, by switch name."))
			if err != nil {
				logger.Warn(OwnedSwitchIgnoredMetric+" counter not registered", slog.String("error", err.Error()))
				return
			}
		}
		counter.Add(context.Background(), 1, metric.WithAttributes(attribute.String("name", name)))
	}
}
