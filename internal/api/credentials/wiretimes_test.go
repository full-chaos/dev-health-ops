package credentials

import (
	"testing"
	"time"
)

func TestCredentialsTimeSiteKeepsItsBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 7, 6, 5, 120_000_000, zone)
	whole := time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)
	if got := timeOrNil(&at); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("timeOrNil %v", got)
	}
	if got := timeOrNil(&whole); got != "2026-03-04T05:06:05Z" {
		t.Errorf("timeOrNil whole %v", got)
	}
	if got := timeOrNil(nil); got != nil {
		t.Errorf("timeOrNil(nil) %v", got)
	}
	out := credential{CreatedAt: at, UpdatedAt: whole}.responseJSON()
	if got, _ := out.Get("created_at"); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("created_at %v", got)
	}
	if got, _ := out.Get("updated_at"); got != "2026-03-04T05:06:05Z" {
		t.Errorf("updated_at %v", got)
	}
}
