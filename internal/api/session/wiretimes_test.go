package session

import (
	"testing"
	"time"
)

func TestSessionTimeSiteKeepsItsBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 7, 6, 5, 120_000_000, zone)
	whole := time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)
	if got := optionalTime(&at); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("optionalTime %v", got)
	}
	if got := optionalTime(&whole); got != "2026-03-04T05:06:05Z" {
		t.Errorf("optionalTime whole %v", got)
	}
	if got := optionalTime(nil); got != nil {
		t.Errorf("optionalTime(nil) %v", got)
	}
}
