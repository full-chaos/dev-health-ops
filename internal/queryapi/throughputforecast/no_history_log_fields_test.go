package throughputforecast

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

func noHistoryLogRecord(t *testing.T, ids []string, workScope *string) (map[string]any, string) {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	client := &fakeClient{responses: []*fakeRowScanner{
		{},                          // 1 no throughput rows
		coverageRow(40, 60, 100, 3), // 2 estimate coverage (backlog is supplied)
	}}
	if _, err := Resolve(context.Background(), client, "org-1",
		model.ThroughputForecastInput{TeamIds: ids, WorkScopeID: workScope, HistoryWeeks: 12, BacklogSize: intPointer(250)},
		mustDay(t, "2026-09-01")); err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if record["msg"] == "query_api.throughput_forecast.empty" {
			return record, line
		}
	}
	t.Fatalf("no empty record in log output:\n%s", buf.String())
	return nil, ""
}

func TestNoHistoryLogCarriesCountsAndBucketsOnly(t *testing.T) {
	workScope := "ws-marker-y"
	record, raw := noHistoryLogRecord(t, []string{"team-marker-x\nforged=1"}, &workScope)
	for _, key := range []string{"scope", "history_weeks", "backlog_size"} {
		if _, ok := record[key]; ok {
			t.Errorf("record carries key %q", key)
		}
	}
	if record["team_count"] != float64(1) {
		t.Errorf("team_count = %v, want 1", record["team_count"])
	}
	if record["work_scope_set"] != true {
		t.Errorf("work_scope_set = %v, want true", record["work_scope_set"])
	}
	if record["history_weeks_bucket"] != "10-99" {
		t.Errorf("history_weeks_bucket = %v, want 10-99", record["history_weeks_bucket"])
	}
	if record["backlog_size_bucket"] != "100-999" {
		t.Errorf("backlog_size_bucket = %v, want 100-999", record["backlog_size_bucket"])
	}
	if _, ok := record["reason"]; !ok {
		t.Error("record has no reason")
	}
	for _, marker := range []string{"team-marker-x", "ws-marker-y"} {
		if strings.Contains(raw, marker) {
			t.Errorf("record contains request text %q: %s", marker, raw)
		}
	}
}

func TestNoHistoryLogBlankOnlyHasNoScopeText(t *testing.T) {
	record, raw := noHistoryLogRecord(t, []string{" "}, nil)
	if record["team_count"] != float64(0) {
		t.Errorf("team_count = %v, want 0", record["team_count"])
	}
	if record["work_scope_set"] != false {
		t.Errorf("work_scope_set = %v, want false", record["work_scope_set"])
	}
	if strings.Contains(raw, "teams=blank-only") {
		t.Errorf("record carries the scope text: %s", raw)
	}
}

func TestCountBucket(t *testing.T) {
	for n, want := range map[int]string{-1: "0", 0: "0", 1: "1-9", 9: "1-9", 10: "10-99", 99: "10-99", 100: "100-999", 999: "100-999", 1000: "1000+"} {
		if got := countBucket(n); got != want {
			t.Errorf("countBucket(%d) = %q, want %q", n, got, want)
		}
	}
}
