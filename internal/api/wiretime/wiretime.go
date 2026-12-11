// Package wiretime writes the two timestamp spellings of the api's JSON responses for an instant: the
// bytes are fixed by what clients already read, never by a library default.
package wiretime

import (
	"fmt"
	"time"
)

// UTCZ is "2006-01-02T15:04:05" in UTC, ".ffffff" only when the microseconds are non-zero, then "Z".
func UTCZ(at time.Time) string { return stamp(at) + "Z" }

// UTCPlus0000 is UTCZ with "+00:00" in place of "Z".
func UTCPlus0000(at time.Time) string { return stamp(at) + "+00:00" }

func stamp(at time.Time) string {
	at = at.UTC()
	text := at.Format("2006-01-02T15:04:05")
	if micro := at.Nanosecond() / 1000; micro != 0 {
		text += fmt.Sprintf(".%06d", micro)
	}
	return text
}

// UTCNaive is the UTC wall clock with no zone: "2006-01-02T15:04:05", then ".ffffff" only when the
// microseconds are non-zero.
func UTCNaive(at time.Time) string { return stamp(at) }
