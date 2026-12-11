package externalingest

import (
	"testing"
	"time"
)

func TestExternalIngestTimeSitesKeepTheirBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 7, 6, 5, 120_000_000, zone)
	whole := time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC)
	if got := formatOptionalRFC3339(&at); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("formatOptionalRFC3339 %v", got)
	}
	if got := formatOptionalRFC3339(&whole); got != "2026-03-04T05:06:05Z" {
		t.Errorf("formatOptionalRFC3339 whole %v", got)
	}
	if got := formatOptionalRFC3339(nil); got != nil {
		t.Errorf("formatOptionalRFC3339(nil) %v", got)
	}
	item := batchListItem(&BatchRow{CreatedAt: at})
	if got, _ := item.Get("createdAt"); got != "2026-03-04T05:06:05.120000Z" {
		t.Errorf("batchListItem createdAt %v", got)
	}
}
