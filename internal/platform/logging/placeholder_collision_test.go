package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// topLevelKeys returns the object keys of one JSON log line in order, duplicates kept.
func topLevelKeys(t *testing.T, line string) []string {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(line))
	if tok, err := decoder.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("not a JSON object: %q", line)
	}
	var keys []string
	for decoder.More() {
		tok, err := decoder.Token()
		if err != nil {
			t.Fatalf("bad JSON %q: %v", line, err)
		}
		keys = append(keys, tok.(string))
		var skip json.RawMessage
		if err := decoder.Decode(&skip); err != nil {
			t.Fatalf("bad JSON %q: %v", line, err)
		}
	}
	return keys
}

func TestPlaceholderAndReservedNameGroupNeverShareATopLevelKey(t *testing.T) {
	secret, _ := syntheticKeys()
	const benign = "benign-member-v1"
	cases := map[string]func(*slog.Logger){
		"with-dirty-then-withgroup": func(l *slog.Logger) {
			l.With(secret, "x").WithGroup(RedactedKeyName).Info("event", "k", benign)
		},
		"leaf-then-group": func(l *slog.Logger) {
			l.Info("event", secret, "x", slog.Group(RedactedKeyName, "k", benign))
		},
		"group-then-leaf": func(l *slog.Logger) {
			l.Info("event", slog.Group(RedactedKeyName, "k", benign), secret, "x")
		},
		"with-group-then-leaf": func(l *slog.Logger) {
			l.With(slog.Group(RedactedKeyName, "k", benign)).Info("event", secret, "x")
		},
	}
	for name, emit := range cases {
		for _, stacked := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				var buf bytes.Buffer
				logger := NewJSON(&buf, slog.LevelInfo)
				if stacked {
					logger = slog.New(WithValueRedaction(logger.Handler(), func(s string) string { return s }))
				}
				emit(logger)
				out := buf.String()
				assertNoKeyLeak(t, name, out)
				seen := map[string]bool{}
				for _, key := range topLevelKeys(t, out) {
					if seen[key] {
						t.Errorf("duplicate top-level key %q: %q", key, out)
					}
					seen[key] = true
				}
				if !strings.Contains(out, benign) {
					t.Errorf("benign group member lost: %q", out)
				}
			})
		}
	}
}
