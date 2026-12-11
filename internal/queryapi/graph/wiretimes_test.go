package graph

import (
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/wiretime"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/home"
)

func TestGraphTimeSitesKeepTheirBytes(t *testing.T) {
	zone := time.FixedZone("plus0200", 2*3600)
	at := time.Date(2026, 3, 4, 5, 6, 5, 120_000_000, time.UTC)
	naive := wiretime.NaiveDateTime(at)
	if got := naiveDateTimeToGraphQL(&naive); got == nil || *got != "2026-03-04T05:06:05.120000" {
		t.Errorf("naiveDateTimeToGraphQL %v", got)
	}
	whole := wiretime.NaiveDateTime(time.Date(2026, 3, 4, 5, 6, 5, 0, time.UTC))
	if got := naiveDateTimeToGraphQL(&whole); got == nil || *got != "2026-03-04T05:06:05" {
		t.Errorf("naiveDateTimeToGraphQL whole %v", got)
	}
	if got := naiveDateTimeToGraphQL(nil); got != nil {
		t.Errorf("naiveDateTimeToGraphQL(nil) %v", got)
	}
	shifted := wiretime.NaiveDateTime(time.Date(2026, 3, 4, 7, 6, 5, 0, zone))
	points := homeSparkFromResponse([]home.SparkPoint{{TS: naive, Value: 1}, {TS: shifted, Value: 2}})
	if len(points) != 2 || points[0].Ts != "2026-03-04T05:06:05.120000" || points[1].Ts != "2026-03-04T05:06:05" {
		t.Errorf("homeSparkFromResponse %+v", points)
	}
}
