// Package wiretime writes the two timestamp spellings of the api's JSON responses for an instant: the
// bytes are fixed by what clients already read, never by a library default.
package wiretime

import "time"

// UTCZ is "2006-01-02T15:04:05" in UTC, ".ffffff" only when the microseconds are non-zero, then "Z".
func UTCZ(at time.Time) string { return "" }

// UTCPlus0000 is UTCZ with "+00:00" in place of "Z".
func UTCPlus0000(at time.Time) string { return "" }
