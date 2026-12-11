package admin

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestAdminTimeSitesKeepTheirBytes pins the timestamp text of the admin responses whose value is an instant:
// the "Z" form of pyTimeString and of the PagerDuty binding fields, the zone-less form of spendTime.
func TestAdminTimeSitesKeepTheirBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 7, 6, 5, 120_000_000, zone)
	whole := time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)

	if got := pyTimeString(at); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("pyTimeString %q", got)
	}
	if got := pyTimeString(whole); got != "2026-03-04T05:06:05Z" {
		t.Errorf("pyTimeString whole second %q", got)
	}
	if got := spendTime(at); got != "2026-03-04T05:06:05.120000" {
		t.Errorf("spendTime %q", got)
	}
	if got := spendTime(whole); got != "2026-03-04T05:06:05" {
		t.Errorf("spendTime whole second %q", got)
	}
	binding := bindingResponse(bindingRow{ID: uuid.New(), CreatedAt: at, RotatedAt: &whole})
	for key, want := range map[string]any{
		"created_at": "2026-03-04T05:06:05.120000Z",
		"rotated_at": "2026-03-04T05:06:05Z",
		"revoked_at": nil,
	} {
		if got, _ := binding.Get(key); got != want {
			t.Errorf("binding %s %v, want %v", key, got, want)
		}
	}
}
