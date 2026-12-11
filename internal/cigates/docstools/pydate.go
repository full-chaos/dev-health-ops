package docstools

import "time"

// pdFromISOFormat reads a date written YYYY-MM-DD with ASCII digits. Any other text is "Invalid isoformat string"; an
// impossible date is refused with the reason of ylCheckDate.
func pdFromISOFormat(s string) (time.Time, error) {
	invalid := a1Exception{"ValueError", "Invalid isoformat string: " + a1Repr(s)}
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return time.Time{}, invalid
	}
	num := func(from, to int) (int, bool) {
		v := 0
		for i := from; i < to; i++ {
			if s[i] < '0' || s[i] > '9' {
				return 0, false
			}
			v = v*10 + int(s[i]-'0')
		}
		return v, true
	}
	year, ok1 := num(0, 4)
	month, ok2 := num(5, 7)
	day, ok3 := num(8, 10)
	if !ok1 || !ok2 || !ok3 {
		return time.Time{}, invalid
	}
	if err := ylCheckDate(year, month, day); err != nil {
		return time.Time{}, a1Exception{"ValueError", err.(a1Exception).msg}
	}
	return time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC), nil
}

// pdISO is the YYYY-MM-DD text of a date.
func pdISO(t time.Time) string { return t.Format("2006-01-02") }

// pdDays is (a - b) in whole days for two dates (UTC midnights; no Duration, which overflows past 292 years).
func pdDays(a, b time.Time) int { return int((a.Unix() - b.Unix()) / 86400) }
