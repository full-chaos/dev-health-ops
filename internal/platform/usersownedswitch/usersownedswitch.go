// Package usersownedswitch is the one reader of the retired users-owned switch (AUTH_USERS_OWNED): auth-service always
// owns users, so every value but true is ignored with one WARN and one counter tick, and no value refuses a start.
// go-api, auth-service, auth-migrate and the dho verbs call Observe once at start; nothing else reads the name.
package usersownedswitch

import (
	"context"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Env is the retired switch.
const Env = "AUTH_USERS_OWNED"

// IgnoredMetric counts the starts that ignored the switch because it was not true, by value_class.
const IgnoredMetric = "auth_users_owned_ignored_total"

const meterName = "github.com/full-chaos/dev-health-ops/internal/platform/usersownedswitch"

// ValueClass is how the switch value reads. It is also the value_class label of the counter, except for ClassOwned,
// which never writes a line or a tick.
type ValueClass string

const (
	// ClassOwned is the value true, in any case and with any surrounding space.
	ClassOwned ValueClass = "owned"
	// ClassUnset is a switch that is not set.
	ClassUnset ValueClass = "unset"
	// ClassEmpty is a switch that is set to an empty or blank value.
	ClassEmpty ValueClass = "empty"
	// ClassFalse is the value false, in any case and with any surrounding space.
	ClassFalse ValueClass = "false"
	// ClassInvalid is any other value.
	ClassInvalid ValueClass = "invalid"
)

// Parse reads the switch: it compares the lower-cased, trimmed value with the literals true and false, and nothing
// else (not strconv.ParseBool: 1 is invalid). It writes nothing.
func Parse(lookup func(string) (string, bool)) ValueClass {
	class, _ := classify(lookup)
	return class
}

func classify(lookup func(string) (string, bool)) (ValueClass, int) {
	raw, set := lookup(Env)
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true":
		return ClassOwned, len(raw)
	case "false":
		return ClassFalse, len(raw)
	case "":
		if set {
			return ClassEmpty, len(raw)
		}
		return ClassUnset, len(raw)
	}
	return ClassInvalid, len(raw)
}

// Observe reads the switch and, for every class but ClassOwned, writes ONE WARN (the name, the class and the byte
// length of the value, never the value) and ticks the counter once. It returns the class and never an error: no value
// refuses a start. Each binary calls it once at start; a process with no meter provider ticks a no-op meter.
func Observe(ctx context.Context, lookup func(string) (string, bool), logger *slog.Logger) ValueClass {
	class, length := classify(lookup)
	if class == ClassOwned {
		return class
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger.WarnContext(ctx, Env+" ignored: users are owned", slog.String("name", Env), slog.String("value_class", string(class)), slog.Int("value_len", length))
	tick(ctx, class, logger)
	return class
}

func tick(ctx context.Context, class ValueClass, logger *slog.Logger) {
	defer func() { _ = recover() }()
	counter, err := otel.GetMeterProvider().Meter(meterName).Int64Counter(
		IgnoredMetric, metric.WithDescription("Starts that ignored the users-owned switch because it was not true, by value class."))
	if err != nil {
		logger.WarnContext(ctx, IgnoredMetric+" counter not registered", slog.String("error", err.Error()))
		return
	}
	counter.Add(ctx, 1, metric.WithAttributes(attribute.String("value_class", string(class))))
}
