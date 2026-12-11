package wiretime

import "time"

// NaiveDateTime is a wire timestamp written with no zone (the UTC wall clock).
type NaiveDateTime time.Time

// NaiveDay is the midnight of the wall-clock date of at, in its own location.
func NaiveDay(at time.Time) NaiveDateTime { return NaiveDateTime(time.Time{}) }

// NaiveUTC is a UTC instant read as the naive wall clock.
func NaiveUTC(at time.Time) NaiveDateTime { return NaiveDateTime(time.Time{}) }

// MarshalJSON writes UTCNaive of the wall clock.
func (n NaiveDateTime) MarshalJSON() ([]byte, error) { return []byte(`""`), nil }

// UnmarshalJSON reads the form MarshalJSON writes.
func (n *NaiveDateTime) UnmarshalJSON(data []byte) error { return nil }
