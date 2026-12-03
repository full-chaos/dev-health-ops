package sync

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestInvalidPlanReasonAllowList(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"cap overflow keeps counts and cap", fmt.Errorf("%w: plan has %d units over cap %d", ErrInvalidPlan, 7, 5), "plan has 7 units over cap 5"},
		{"source id wrap falls back", fmt.Errorf("%w: invalid source_id: %s", ErrInvalidPlan, "src-0001"), invalidPlanClassText},
		{"unit id wrap falls back", fmt.Errorf("%w: deterministic sync run contains unexpected unit %s", ErrInvalidPlan, "unit-0001"), invalidPlanClassText},
		{"cap text with an id in front falls back", fmt.Errorf("unit unit-0001: %w: plan has %d units over cap %d", ErrInvalidPlan, 7, 5), invalidPlanClassText},
		{"cap text with a tail falls back", fmt.Errorf("%w: plan has %d units over cap %d (source src-0001)", ErrInvalidPlan, 7, 5), invalidPlanClassText},
		{"bare sentinel", ErrInvalidPlan, invalidPlanClassText},
		{"nil", nil, invalidPlanClassText},
		{"foreign error", errors.New("dial tcp 192.0.2.7:5432: refused"), invalidPlanClassText},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := invalidPlanReason(test.err)
			if got != test.want {
				t.Fatalf("invalidPlanReason() = %q, want %q", got, test.want)
			}
			for _, id := range []string{"src-0001", "unit-0001", "192.0.2.7"} {
				if strings.Contains(got, id) {
					t.Fatalf("invalidPlanReason() = %q carries %q", got, id)
				}
			}
		})
	}
}

func TestOccurrenceClassTextIsFixedPerCode(t *testing.T) {
	want := map[string]string{
		OccurrenceErrorPlannerError:     "planner error",
		OccurrenceErrorIneligible:       "occurrence not eligible",
		OccurrenceErrorRetryExhausted:   "retry attempts exhausted",
		OccurrenceErrorInvalidPlan:      invalidPlanClassText,
		OccurrenceErrorIdentityConflict: "planner error",
	}
	for code, text := range want {
		if got := occurrenceClassText(code); got != text {
			t.Errorf("occurrenceClassText(%q) = %q, want %q", code, got, text)
		}
	}
}

func TestTruncateRunesIsRuneSafeAndBounded(t *testing.T) {
	short := "plan has 7 units over cap 5"
	if got := truncateRunes(short, occurrenceDetailMaxRunes); got != short {
		t.Fatalf("a short text changed: %q", got)
	}
	long := strings.Repeat("a", occurrenceDetailMaxRunes+40)
	if got := truncateRunes(long, occurrenceDetailMaxRunes); len(got) != occurrenceDetailMaxRunes {
		t.Fatalf("ascii truncation length = %d, want %d", len(got), occurrenceDetailMaxRunes)
	}
	multibyte := strings.Repeat(string(rune(0xe9))+string(rune(0x4e16)), occurrenceDetailMaxRunes)
	got := truncateRunes(multibyte, occurrenceDetailMaxRunes)
	if !utf8.ValidString(got) {
		t.Fatal("truncation split a rune")
	}
	if count := utf8.RuneCountInString(got); count != occurrenceDetailMaxRunes {
		t.Fatalf("multibyte truncation = %d runes, want %d", count, occurrenceDetailMaxRunes)
	}
}
