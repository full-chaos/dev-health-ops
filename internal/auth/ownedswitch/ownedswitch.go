// Package ownedswitch reports an owned switch whose value is not a bool: one WARN, and with a meter one tick of
// IgnoredMetric. It imports only secrets, slog and otel, so every process that reads an owned switch reports it without
// linking authconfig.
package ownedswitch

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// IgnoredMetric counts the starts that read an owned switch whose value is not a bool, by switch name.
const IgnoredMetric = "auth_owned_switch_ignored_total"

// Warn writes one WARN that the value of the owned switch name is not true or false and reads as resolved: the name,
// value_class invalid, the value length and resolved (on or off), never the value. With count it also ticks
// IgnoredMetric once for name. The caller calls it once per process start, and only for a value that is not a bool.
func Warn(lookup secrets.LookupEnv, logger *slog.Logger, count bool, name string, resolved bool) {
	state := "off"
	if resolved {
		state = "on"
	}
	value, _ := lookup(name)
	logger.Warn(name+" ignored: not true or false, the switch is "+state, slog.String("name", name),
		slog.String("value_class", "invalid"), slog.Int("value_len", len(value)), slog.String("resolved", state))
	if !count {
		return
	}
	counter, err := otel.GetMeterProvider().Meter("github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch").Int64Counter(
		IgnoredMetric, metric.WithDescription("Starts that read an owned switch whose value is not a bool, by switch name."))
	if err != nil {
		logger.Warn(IgnoredMetric+" counter not registered", slog.String("error", err.Error()))
		return
	}
	counter.Add(context.Background(), 1, metric.WithAttributes(attribute.String("name", name)))
}
