package goapiproof

import (
	"testing"
)

// TestMonotoneDescending_InputDomain pins the exact-collapse order rule.
func TestMonotoneDescending_InputDomain(t *testing.T) {
	row := func(ts string) any { return map[string]any{"created_at": ts} }
	cases := []struct {
		name string
		list []any
		want bool
	}{
		{"descending", []any{row("2024-01-03T00:00:00Z"), row("2024-01-02T00:00:00Z")}, true},
		{"ties", []any{row("2024-01-02T00:00:00Z"), row("2024-01-02T00:00:00")}, true},
		{"ascending", []any{row("2024-01-02T00:00:00Z"), row("2024-01-03T00:00:00Z")}, false},
		{"empty", []any{}, true},
		{"single", []any{row("2024-01-02T00:00:00Z")}, true},
		{"missing field", []any{map[string]any{}}, false},
		{"null field", []any{map[string]any{"created_at": nil}}, false},
		{"unparseable", []any{row("ABC-123")}, false},
		{"not an object", []any{"2024-01-02T00:00:00Z"}, false},
	}
	for _, c := range cases {
		if got := monotoneDescending(c.list, "created_at"); got != c.want {
			t.Errorf("%s: monotoneDescending = %v, want %v", c.name, got, c.want)
		}
	}
}
