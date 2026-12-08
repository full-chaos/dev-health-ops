package daily

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type failingCoverageCache struct{ calls int }

func (cache *failingCoverageCache) InvalidateOrg(context.Context, string) error {
	cache.calls++
	return errors.New("valkey (VALKEY_URI) open failed: Valkey readiness check failed")
}

func coverageCacheFailedPoints(t *testing.T, reader *sdkmetric.ManualReader) []int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatal(err)
	}
	var values []int64
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != CoverageCacheInvalidationFailedCounter {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				values = append(values, point.Value)
			}
		}
	}
	return values
}

// A failed bump after a committed finalize is counted and its line names the
// dependency (CHAOS-14874): before, the only trace was an unnamed log line.
func TestAFailedCoverageCacheBumpIsCountedAndNamesValkey(t *testing.T) {
	reader := manualMeterProvider(t)
	handler, err := NewFinalizeHandler(finalizeStoreWithClaim())
	if err != nil {
		t.Fatal(err)
	}
	cache := &failingCoverageCache{}
	handler.SetCoverageCacheInvalidator(cache)
	if got := coverageCacheFailedPoints(t, reader); len(got) != 1 || got[0] != 0 {
		t.Fatalf("series after attaching an invalidator = %v, want exactly one at 0", got)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	handler.invalidateCoverageCache(context.Background(), logger, Run{
		ID: "run-1", OrganizationID: "org-1", TargetDay: time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC),
	})
	if cache.calls != 1 {
		t.Fatalf("invalidator calls = %d, want 1", cache.calls)
	}
	if got := coverageCacheFailedPoints(t, reader); len(got) != 1 || got[0] != 1 {
		t.Fatalf("series after one failed bump = %v, want exactly one at 1", got)
	}
	line := logs.String()
	if !strings.Contains(line, CoverageCacheInvalidationFailedLogMessage) || !strings.Contains(line, `"dependency":"valkey"`) {
		t.Fatalf("failure line does not carry the message and dependency=valkey: %s", line)
	}
}
