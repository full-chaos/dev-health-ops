package billing

import (
	"testing"
	"time"
)

// TestBillingTimeSitesKeepTheirBytes pins the timestamp text of the billing responses: the pydantic "Z" form of
// invoice fields, the isoformat "+00:00" form of subscription, entitlement and reconcile fields.
func TestBillingTimeSitesKeepTheirBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 7, 6, 5, 120_000_000, zone)
	whole := time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)

	if got := pydanticTime(&at); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("pydanticTime %v", got)
	}
	if got := pydanticTime(nil); got != nil {
		t.Errorf("pydanticTime(nil) %v", got)
	}
	if got := isoformat(&at); got != "2026-03-04T05:06:05.120000+00:00" {
		t.Errorf("isoformat %v", got)
	}
	if got := isoformat(&whole); got != "2026-03-04T05:06:05+00:00" {
		t.Errorf("isoformat whole second %v", got)
	}
	if got := isoformat(nil); got != nil {
		t.Errorf("isoformat(nil) %v", got)
	}
	if got := isoOrEmpty(&at); got != "2026-03-04T05:06:05.120000+00:00" {
		t.Errorf("isoOrEmpty %q", got)
	}
	if got := isoOrEmpty(nil); got != "" {
		t.Errorf("isoOrEmpty(nil) %q", got)
	}
	if got, err := recordValue(at, false); err != nil || got != "2026-03-04T05:06:05.120000+00:00" {
		t.Errorf("recordValue(time) %v %v", got, err)
	}
	report := reportJSON(reconcileResult{started: at, completed: whole})
	if got, _ := report.Get("started_at"); got != "2026-03-04T05:06:05.120000+00:00" {
		t.Errorf("reconcile started_at %v", got)
	}
	if got, _ := report.Get("completed_at"); got != "2026-03-04T05:06:05+00:00" {
		t.Errorf("reconcile completed_at %v", got)
	}
}
