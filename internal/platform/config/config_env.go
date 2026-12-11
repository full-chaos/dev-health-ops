package config

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

func boolEnv(lookup secrets.LookupEnv, key string, fallback bool) (bool, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false", key)
	}
	return value, nil
}

func validateIdentifier(key, value string) error {
	if value == "" || len(value) > 63 {
		return fmt.Errorf("%s must be a PostgreSQL identifier", key)
	}
	for index, char := range value {
		if (char >= 'a' && char <= 'z') || char == '_' || (index > 0 && char >= '0' && char <= '9') {
			continue
		}
		return fmt.Errorf("%s must be a lowercase PostgreSQL identifier", key)
	}
	return nil
}

func queueControlModeEnv(lookup secrets.LookupEnv) (QueueControlMode, error) {
	return databaseModeEnv(lookup, "WORKER_DATABASE_MODE", QueueControlDirect)
}

func coordinatorDatabaseModeEnv(lookup secrets.LookupEnv) (QueueControlMode, error) {
	return databaseModeEnv(lookup, "COORDINATOR_DATABASE_MODE", QueueControlDirect)
}

func databaseModeEnv(lookup secrets.LookupEnv, key string, fallback QueueControlMode) (QueueControlMode, error) {
	mode := QueueControlMode(strings.ToLower(envOrDefault(lookup, key, string(fallback))))
	switch mode {
	case QueueControlDirect, QueueControlSession, QueueControlTransaction:
		return mode, nil
	default:
		return "", fmt.Errorf("%s must be direct, session, or transaction", key)
	}
}

func boundedIntEnv(
	lookup secrets.LookupEnv,
	key string,
	fallback, minimum, maximum int,
) (int, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < minimum || value > maximum {
		return 0, fmt.Errorf("%s must be between %d and %d", key, minimum, maximum)
	}
	return value, nil
}

func boundedInt32Env(
	lookup secrets.LookupEnv,
	key string,
	fallback, minimum, maximum int32,
) (int32, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || parsed < int64(minimum) || parsed > int64(maximum) {
		return 0, fmt.Errorf("%s must be between %d and %d", key, minimum, maximum)
	}
	return int32(parsed), nil
}

// presenceOrDefault mirrors os.getenv(key, default): the default applies only
// when the variable is absent. A present empty or blank value is returned
// verbatim, as the Python api reads JWT_ISSUER and JWT_AUDIENCE; the api
// service refuses an empty one at startup.
func presenceOrDefault(lookup secrets.LookupEnv, key, fallback string) string {
	if value, present := lookup(key); present {
		return value
	}
	return fallback
}

func envOrDefault(lookup secrets.LookupEnv, key, fallback string) string {
	if value, ok := lookup(key); ok && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}

// ComponentDatabaseIdentity reports the database an assembled component
// DSN will ACTUALLY connect to, by asking the driver that will consume it
// -- never the requested string an operator typed.
//
// The two can only differ if the assembly is lossy, which
// ResolveDSNFromComponents now refuses outright; publishing the parsed
// value anyway means a regression in that refusal shows up in telemetry
// instead of hiding behind it. That is exactly the failure this rule
// exists for: a component database of "/app" once reached the database
// "app" while Info reported "/app".
//
// A pre-built URI is still never parsed for telemetry: a malformed,
// unescaped URI can "successfully" parse with credential material
// misattributed into the path, and no denylist of suspicious characters
// guards against that. Callers report form="uri" with no name at all.
// Exported so internal/rivermigrate and internal/workersctl
// apply the identical rule.
func ComponentDatabaseIdentity(scheme string, built secrets.Value) string {
	if !built.Configured() {
		return ""
	}
	parsed, err := parseWithDriver(scheme, built.Reveal())
	if err != nil {
		return ""
	}
	return parsed.database
}

// WriteConfigError writes a single-line JSON configuration-error
// diagnostic to w: `{"error":{"code":"configuration_error","detail":"..."}}`.
// The stable "code" lets an operator script keep matching on it unchanged;
// "detail" carries err's message run through logging.RedactText as
// defense in depth.
//
// One JSON diagnostic writer, shared by every Go entry point that can
// surface a configuration error: internal/workersctl and
// internal/rivermigrate for a
// ResolveDSN/ResolveDSNFromComponents/secrets.Resolve error, and
// internal/platform/shell.Execute (dev-health-worker, the reconciler, the
// scheduler and the stream-runner) for a resolveProfile or config.Load
// error -- rather than each entry point inventing its own safe-error
// convention. Every error these callers build is already assembled purely
// from key-name strings, never a resolved value; the redaction below is
// defense in depth on top of that.
func WriteConfigError(w io.Writer, err error) {
	payload := struct {
		Error struct {
			Code   string `json:"code"`
			Detail string `json:"detail"`
		} `json:"error"`
	}{}
	payload.Error.Code = "configuration_error"
	payload.Error.Detail = logging.RedactText(err.Error())
	_ = json.NewEncoder(w).Encode(payload)
}

// rawOrDefault is envOrDefault's UNTRIMMED counterpart: presence is a raw,
// non-empty check, never TrimSpace-based. envOrDefault's own trimmed
// presence check is wrong for PortKey/DBKey specifically: it silently
// treats a whitespace-only value as absent and substitutes the default --
// BEFORE the component's own
// explicit whitespace-refusal guard ever saw it. Every other setting
// envOrDefault serves (HTTP address, role names, schema, ...) keeps its
// existing "whitespace means unset" convention unchanged; only the two
// identifiers this ticket's own whitespace guard is responsible for use
// this stricter counterpart.
func rawOrDefault(lookup secrets.LookupEnv, key, fallback string) string {
	if value, ok := lookup(key); ok && value != "" {
		return value
	}
	return fallback
}

func durationEnv(
	lookup secrets.LookupEnv,
	key string,
	fallback, minimum, maximum time.Duration,
) (time.Duration, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration", key)
	}
	if value < minimum || value > maximum {
		return 0, fmt.Errorf("%s must be between %s and %s", key, minimum, maximum)
	}
	return value, nil
}

func logLevelEnv(lookup secrets.LookupEnv) (slog.Level, error) {
	value := strings.ToLower(envOrDefault(lookup, "DEV_HEALTH_LOG_LEVEL", "info"))
	switch value {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	case "critical", "fatal":
		// dev-hops's --log-level CRITICAL (Python's logging.CRITICAL, 50): above
		// error, so ERROR records are silenced as they are there.
		return slog.LevelError + 4, nil
	default:
		return 0, fmt.Errorf(
			"%s must be debug, info, warn, error, or critical", settingLabel("DEV_HEALTH_LOG_LEVEL"),
		)
	}
}
