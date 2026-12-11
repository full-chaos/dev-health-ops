package authapi

import (
	"testing"
	"time"
)

func TestAuthAPITimeSiteKeepsItsBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 7, 6, 5, 120_000_000, zone)
	whole := time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)
	if got := pydanticTime(at); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("pydanticTime %q", got)
	}
	if got := pydanticTime(whole); got != "2026-03-04T05:06:05Z" {
		t.Errorf("pydanticTime whole %q", got)
	}
}
