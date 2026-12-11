package wiretime

import (
	"testing"
	"time"
)

func TestWireTimeForms(t *testing.T) {
	zone := time.FixedZone("plus0530", 5*3600+30*60)
	for _, tc := range []struct {
		name   string
		at     time.Time
		z      string
		plus00 string
	}{
		{"whole second", time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), "2026-01-02T03:04:05Z", "2026-01-02T03:04:05+00:00"},
		{"fraction is six digits, never trimmed", time.Date(2026, 1, 2, 3, 4, 5, 500_000_000, time.UTC), "2026-01-02T03:04:05.500000Z", "2026-01-02T03:04:05.500000+00:00"},
		{"one microsecond", time.Date(2026, 1, 2, 3, 4, 5, 1_000, time.UTC), "2026-01-02T03:04:05.000001Z", "2026-01-02T03:04:05.000001+00:00"},
		{"nanoseconds are cut, not rounded", time.Date(2026, 1, 2, 3, 4, 5, 123_456_789, time.UTC), "2026-01-02T03:04:05.123456Z", "2026-01-02T03:04:05.123456+00:00"},
		{"below one microsecond is a whole second", time.Date(2026, 1, 2, 3, 4, 5, 999, time.UTC), "2026-01-02T03:04:05Z", "2026-01-02T03:04:05+00:00"},
		{"another zone is written in UTC", time.Date(2026, 1, 2, 8, 34, 5, 0, zone), "2026-01-02T03:04:05Z", "2026-01-02T03:04:05+00:00"},
		{"year 1", time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), "0001-01-01T00:00:00Z", "0001-01-01T00:00:00+00:00"},
		{"year 9999", time.Date(9999, 12, 31, 23, 59, 59, 999_999_000, time.UTC), "9999-12-31T23:59:59.999999Z", "9999-12-31T23:59:59.999999+00:00"},
	} {
		if got := UTCZ(tc.at); got != tc.z {
			t.Errorf("%s: UTCZ %q, want %q", tc.name, got, tc.z)
		}
		if got := UTCPlus0000(tc.at); got != tc.plus00 {
			t.Errorf("%s: UTCPlus0000 %q, want %q", tc.name, got, tc.plus00)
		}
	}
}

func TestWireTimeNaiveForm(t *testing.T) {
	zone := time.FixedZone("plus0530", 5*3600+30*60)
	for _, tc := range []struct {
		at   time.Time
		want string
	}{
		{time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), "2026-01-02T03:04:05"},
		{time.Date(2026, 1, 2, 3, 4, 5, 500_000_000, time.UTC), "2026-01-02T03:04:05.500000"},
		{time.Date(2026, 1, 2, 3, 4, 5, 123_456_789, time.UTC), "2026-01-02T03:04:05.123456"},
		{time.Date(2026, 1, 2, 8, 34, 5, 0, zone), "2026-01-02T03:04:05"},
		{time.Date(9999, 12, 31, 23, 59, 59, 999_999_000, time.UTC), "9999-12-31T23:59:59.999999"},
	} {
		if got := UTCNaive(tc.at); got != tc.want {
			t.Errorf("%v: UTCNaive %q, want %q", tc.at, got, tc.want)
		}
	}
}
