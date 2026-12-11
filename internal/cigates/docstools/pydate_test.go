package docstools

import (
	"strings"
	"testing"
)

func TestDateReaderTakesOnlyYYYYMMDD(t *testing.T) {
	for _, in := range []string{"2026-07-16", "0001-01-01", "9999-12-31", "2024-02-29"} {
		got, err := pdFromISOFormat(in)
		if err != nil || pdISO(got) != in {
			t.Errorf("%q: got %v, %v", in, got, err)
		}
	}
	for _, in := range []string{"20260716", "2026-W29-4", "2026W294", "2026-07-16xx", "2026-7-16", "２０２６-07-16", "", "2026-07-1", " 2026-07-16"} {
		if _, err := pdFromISOFormat(in); err == nil || !strings.HasPrefix(err.Error(), "ValueError: Invalid isoformat string: ") {
			t.Errorf("%q: got %v, want an invalid-format refusal", in, err)
		}
	}
	for in, want := range map[string]string{
		"2026-02-30": "day 30 must be in range 1..28",
		"2026-13-01": "month must be in 1..12",
		"0000-01-01": "year must be in 1..9999, not 0",
	} {
		if _, err := pdFromISOFormat(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: got %v, want %q", in, err, want)
		}
	}
}
