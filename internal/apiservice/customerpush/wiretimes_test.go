package customerpush

import (
	"testing"
	"time"
)

func TestCustomerPushTimeKeepsItsBytes(t *testing.T) {
	zone := time.FixedZone("minus0300", -3*3600)
	if got := pydanticTime(time.Date(2026, 3, 4, 2, 6, 5, 120_000_000, zone)); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("pydanticTime %q", got)
	}
	if got := pydanticTime(time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)); got != "2026-03-04T05:06:05Z" {
		t.Errorf("pydanticTime whole second %q", got)
	}
}
