package authruntime

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/token"
)

// The signing_key check logs a key_states_unavailable miss below ERROR before
// the first success and inside the grace, and at ERROR past the grace or after
// a success. Readiness is the check's own error and is not touched.
func TestSigningKeyMissLogLevel(t *testing.T) {
	miss := &token.Error{Reason: token.ReasonKeyStatesUnavailable}
	cases := []struct {
		name      string
		err       error
		since     time.Duration
		everReady bool
		wantError bool
	}{
		{"first miss at start", miss, time.Second, false, false},
		{"miss past the grace", miss, token.KeyStatesStartupGrace + time.Second, false, true},
		{"miss after ready", miss, time.Second, true, true},
		{"other reason at start", errors.New("unrelated"), time.Second, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&out, nil))
			logSigningKeyMiss(context.Background(), logger, tc.err, tc.since, tc.everReady)
			line := out.String()
			if !strings.Contains(line, "readiness check failed") || !strings.Contains(line, "check=signing_key") {
				t.Fatalf("log line = %q", line)
			}
			if got := strings.Contains(line, "level=ERROR"); got != tc.wantError {
				t.Fatalf("ERROR = %v, want %v: %s", got, tc.wantError, line)
			}
		})
	}
}
