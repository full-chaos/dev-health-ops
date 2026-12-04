package token

import (
	"log/slog"
	"time"
)

// KeyStatesStartupGrace bounds how long a process may miss its first key-state
// read before the miss logs at ERROR. The first read lands a few seconds after
// start and no request reaches the process before it does, so a miss inside the
// bound is expected. A miss past the bound, or any miss after a first read
// succeeded, stays an ERROR. Readiness is not touched: the process stays not
// ready until a read succeeds.
const KeyStatesStartupGrace = 30 * time.Second

// MissLogLevel is the level for a failed key read with the given reason:
// WARN for key_states_unavailable inside the start-up grace of a process whose
// first read has not yet succeeded, ERROR otherwise.
func MissLogLevel(reason string, sinceStart time.Duration, everRead bool) slog.Level {
	if reason == string(ReasonKeyStatesUnavailable) && !everRead && sinceStart <= KeyStatesStartupGrace {
		return slog.LevelWarn
	}
	return slog.LevelError
}
