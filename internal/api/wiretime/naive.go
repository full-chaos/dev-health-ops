package wiretime

import (
	"encoding/json"
	"time"
)

// NaiveDateTime is a wire timestamp that carries no zone: a `date` from a ClickHouse Date column, or a
// DateTime('UTC') read. It marshals as the UTC wall clock through UTCNaive: ISO date and time, ".ffffff" only
// when the microseconds are non-zero. The struct field types of a response model use it in place of time.Time,
// whose encoding/json form always carries a "Z".
type NaiveDateTime time.Time

// NaiveDay is the midnight of the wall-clock date of at (in its own location, never converted).
func NaiveDay(at time.Time) NaiveDateTime {
	year, month, day := at.Date()
	return NaiveDateTime(time.Date(year, month, day, 0, 0, 0, 0, time.UTC))
}

// NaiveUTC is a UTC instant read as the naive wall clock.
func NaiveUTC(at time.Time) NaiveDateTime { return NaiveDateTime(at.UTC()) }

// MarshalJSON writes the naive form of the UTC wall clock.
func (n NaiveDateTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(UTCNaive(time.Time(n)))
}

// UnmarshalJSON reads the form MarshalJSON writes (fixtures and tests).
func (n *NaiveDateTime) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	at, err := time.Parse("2006-01-02T15:04:05.999999", text)
	if err != nil {
		return err
	}
	*n = NaiveDateTime(at)
	return nil
}
