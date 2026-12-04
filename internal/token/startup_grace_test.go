package token

import (
	"log/slog"
	"testing"
	"time"
)

func TestMissLogLevelIsWarnOnlyForAFirstKeyStatesMissInsideTheGrace(t *testing.T) {
	states := string(ReasonKeyStatesUnavailable)
	cases := []struct {
		name      string
		reason    string
		since     time.Duration
		everRead  bool
		wantLevel slog.Level
	}{
		{"first miss at start", states, 0, false, slog.LevelWarn},
		{"first miss at the bound", states, KeyStatesStartupGrace, false, slog.LevelWarn},
		{"miss past the bound", states, KeyStatesStartupGrace + time.Nanosecond, false, slog.LevelError},
		{"miss after a read succeeded", states, time.Second, true, slog.LevelError},
		{"another reason inside the grace", string(ReasonProbeMismatch), time.Second, false, slog.LevelError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MissLogLevel(tc.reason, tc.since, tc.everRead); got != tc.wantLevel {
				t.Fatalf("MissLogLevel(%q, %s, %v) = %s, want %s", tc.reason, tc.since, tc.everRead, got, tc.wantLevel)
			}
		})
	}
}
