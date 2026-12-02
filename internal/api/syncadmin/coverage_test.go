package syncadmin

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// coverageReader is faultReader with a chosen projection row.
type coverageReader struct {
	*faultReader
	row *coverageProjection
	err error
	// asked records the lookback and version the handler asked for.
	askedLookback, askedVersion int
}

func (c *coverageReader) coverageProjection(_ context.Context, _ string, _ uuid.UUID, lookback, version int) (*coverageProjection, error) {
	c.askedLookback, c.askedVersion = lookback, version
	return c.row, c.err
}

const coverageMinimal = `{"config_id": "c", "provider": "github", "generated_at": "2026-09-01T10:00:00",
"data_basis": "legacy", "history_lookback_days": "3650", "truncated_before": "2016-09-03T10:00:00+05:30",
"projection_version": 2.0, "projection_complete": 1, "is_truncated": "off", "unknown": [1, 2],
"overall": {"health": "healthy", "gap_count": true, "stale_dataset_count": 0, "failed_range_count": "0"},
"datasets": [], "sources": [],
"backfill_windows": [{"since": "2026-01-01", "before": "2026-01-02T00:00:00", "reasons": ["failed"]}]}`

const coverageMinimalWant = `{"config_id":"c","provider":"github","generated_at":"2026-09-01T10:00:00",` +
	`"data_basis":"legacy","history_lookback_days":3650,"truncated_before":"2016-09-03T10:00:00+05:30",` +
	`"coverage_since":null,"coverage_through":null,"is_truncated":false,"truncation_reason":null,` +
	`"projection_version":2,"projection_complete":true,"projection_refreshing":%s,` +
	`"overall":{"health":"healthy","latest_successful_run_at":null,"latest_covered_through":null,` +
	`"next_scheduled_run_at":null,"gap_count":1,"stale_dataset_count":0,"failed_range_count":0},` +
	`"datasets":[],"sources":[],"backfill_windows":[{"since":"2026-01-01T00:00:00Z",` +
	`"before":"2026-01-02T00:00:00Z","source_ids":[],"dataset_keys":[],"reasons":["failed"]}]}`

func serveCoverage(t *testing.T, reader *coverageReader) (*bytes.Buffer, int, string, http.Header) {
	t.Helper()
	var logs bytes.Buffer
	h := &handlers{store: reader, features: faultFeatures{}, logger: slog.New(slog.NewTextHandler(&logs, nil))}
	recorder := serveAs(t, h, h.getCoverage, "/x", map[string]string{"config_id": faultConfigID.String()})
	return &logs, recorder.Code, recorder.Body.String(), recorder.Header()
}

// TestCoverageAnswers pins get_sync_config_coverage's decisions: the row
// asked for, the pending 503, projection_refreshing from invalidated_at
// (never the stored value), the model's lax values and defaults, and every
// refused payload a logged 500.
func TestCoverageAnswers(t *testing.T) {
	reader := &coverageReader{faultReader: &faultReader{}}
	logs, status, body, header := serveCoverage(t, reader)
	if status != http.StatusServiceUnavailable || header.Get("Retry-After") != "30" ||
		body != `{"detail":{"code":"sync_coverage_projection_pending","message":"Coverage is being prepared. Retry shortly."}}` {
		t.Errorf("no row: %d %s %v", status, body, header)
	}
	if reader.askedLookback != 3650 || reader.askedVersion != 2 {
		t.Errorf("asked lookback %d version %d, want 3650 and 2", reader.askedLookback, reader.askedVersion)
	}
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("pending logged a failure: %s", logs)
	}

	for _, tc := range []struct {
		name        string
		payload     string
		invalidated bool
		want        string
	}{
		{"fresh", coverageMinimal, false, "false"},
		{"invalidated", coverageMinimal, true, "true"},
		{"stored as pairs", `[["config_id", "c"], ["provider", "github"], ["generated_at", "2026-09-01T10:00:00"],
["data_basis", "legacy"], ["history_lookback_days", "3650"], ["truncated_before", "2016-09-03T10:00:00+05:30"],
["projection_version", 2.0], ["projection_complete", 1], ["is_truncated", "off"],
["overall", {"health": "healthy", "gap_count": true, "stale_dataset_count": 0, "failed_range_count": "0"}],
["datasets", []], ["sources", []],
["backfill_windows", [{"since": "2026-01-01", "before": "2026-01-02T00:00:00", "reasons": ["failed"]}]]]`, false, "false"},
		{"stored refreshing is overwritten", strings.Replace(coverageMinimal, `"datasets"`, `"projection_refreshing": true, "datasets"`, 1), false, "false"},
	} {
		reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: tc.payload, Invalidated: tc.invalidated}}
		_, status, body, _ := serveCoverage(t, reader)
		if want := strings.Replace(coverageMinimalWant, "%s", tc.want, 1); status != http.StatusOK || body != want {
			t.Errorf("%s: %d\n got  %s\n want %s", tc.name, status, body, want)
		}
	}

	for _, tc := range []struct{ name, payload, step string }{
		{"null", `null`, "coverage_payload_dict"},
		{"number", `5`, "coverage_payload_dict"},
		{"not json", `{`, "decode_coverage_payload"},
		{"empty", `{}`, "coverage_log_fields"},
		{"null required datetime", strings.Replace(coverageMinimal, `"generated_at": "2026-09-01T10:00:00"`, `"generated_at": null`, 1), "coverage_model"},
		{"null default bool", strings.Replace(coverageMinimal, `"is_truncated": "off"`, `"is_truncated": null`, 1), "coverage_model"},
		{"null default list", strings.Replace(coverageMinimal, `"backfill_windows": [{"since": "2026-01-01", "before": "2026-01-02T00:00:00", "reasons": ["failed"]}]`, `"backfill_windows": null`, 1), "coverage_model"},
		{"bad literal", strings.Replace(coverageMinimal, `"healthy"`, `"Healthy"`, 1), "coverage_model"},
		{"unreadable window", strings.Replace(coverageMinimal, `"2026-01-01"`, `"1767225600x"`, 1), "coverage_model"},
		{"string datasets", strings.Replace(coverageMinimal, `"datasets": []`, `"datasets": "x"`, 1), "coverage_model"},
	} {
		reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: tc.payload}}
		logs, status, body, _ := serveCoverage(t, reader)
		if status != http.StatusInternalServerError || body != `{"detail":"Internal Server Error"}` ||
			!strings.Contains(logs.String(), "step="+tc.step) {
			t.Errorf("%s: %d %s %s", tc.name, status, body, logs)
		}
	}

	reader = &coverageReader{faultReader: &faultReader{}, err: errInjected}
	logs, status, _, _ = serveCoverage(t, reader)
	if status != http.StatusInternalServerError || !strings.Contains(logs.String(), "step=coverage_projection") {
		t.Errorf("store failure: %d %s", status, logs)
	}
	reader = &coverageReader{faultReader: &faultReader{fail: "configByID"}}
	if logs, status, _, _ := serveCoverage(t, reader); status != http.StatusInternalServerError ||
		!strings.Contains(logs.String(), "step=get_config") {
		t.Errorf("config failure: %d %s", status, logs)
	}
}

// TestCoverageDatasetClosedWithReasonRanges pins closed_with_reason_ranges
// (CHAOS-13988) through the dataset model: a stored list passes with its
// since, before, source_ids and reasons; a dataset stored before the field
// (no key) still validates and answers without the key; a refused shape is
// the logged 500.
func TestCoverageDatasetClosedWithReasonRanges(t *testing.T) {
	datasets := `"datasets": [
{"dataset_key": "tests", "status": "healthy", "covered_through": "2026-01-02T00:00:00+00:00",
 "requested_ranges": [], "covered_ranges": [], "gaps": [], "stale_ranges": [], "failed_ranges": [],
 "closed_with_reason_ranges": [{"since": "2026-01-01T00:00:00+00:00", "before": "2026-01-02T00:00:00+00:00",
  "source_ids": ["s1"], "reasons": ["artifact_expired", "malformed"], "extra": 1}]},
{"dataset_key": "git", "status": "healthy", "covered_through": null,
 "requested_ranges": [], "covered_ranges": [], "gaps": [], "stale_ranges": [], "failed_ranges": []}]`
	payload := strings.Replace(coverageMinimal, `"datasets": []`, datasets, 1)
	reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: payload}}
	_, status, body, _ := serveCoverage(t, reader)
	want := `"datasets":[{"dataset_key":"tests","status":"healthy","covered_through":"2026-01-02T00:00:00Z",` +
		`"requested_ranges":[],"covered_ranges":[],"gaps":[],"stale_ranges":[],"failed_ranges":[],` +
		`"closed_with_reason_ranges":[{"since":"2026-01-01T00:00:00Z","before":"2026-01-02T00:00:00Z",` +
		`"source_ids":["s1"],"reasons":["artifact_expired","malformed"]}]},` +
		`{"dataset_key":"git","status":"healthy","covered_through":null,` +
		`"requested_ranges":[],"covered_ranges":[],"gaps":[],"stale_ranges":[],"failed_ranges":[]}]`
	if status != http.StatusOK || !strings.Contains(body, want) {
		t.Errorf("closed ranges: %d\n got  %s\n want %s", status, body, want)
	}
	for _, tc := range []struct{ name, from, to string }{
		{"null list", `"closed_with_reason_ranges": [{`, `"closed_with_reason_ranges": null, "x": [{`},
		{"reason not a string", `"reasons": ["artifact_expired", "malformed"]`, `"reasons": [1]`},
		{"missing since", `"since": "2026-01-01T00:00:00+00:00", "before": "2026-01-02T00:00:00+00:00",
  "source_ids"`, `"before": "2026-01-02T00:00:00+00:00", "source_ids"`},
	} {
		bad := strings.Replace(payload, tc.from, tc.to, 1)
		if bad == payload {
			t.Fatalf("%s: replacement did not apply", tc.name)
		}
		reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: bad}}
		logs, status, _, _ := serveCoverage(t, reader)
		if status != http.StatusInternalServerError || !strings.Contains(logs.String(), "step=coverage_model") {
			t.Errorf("%s: %d %s", tc.name, status, logs)
		}
	}
}

// TestABackfillBoundaryReadsISOFormsBeforeTimestamps pins the before-
// validator's order: datetime.fromisoformat first, pydantic's lax parse
// only for what it refuses. A basic ISO date is 2026-01-01, never Unix
// seconds (the digits read as a timestamp would be 1970-08-23).
func TestABackfillBoundaryReadsISOFormsBeforeTimestamps(t *testing.T) {
	payload := strings.Replace(coverageMinimal, `"since": "2026-01-01", "before": "2026-01-02T00:00:00"`,
		`"since": "20260101", "before": "2026-W01-5"`, 1)
	reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: payload}}
	_, status, body, _ := serveCoverage(t, reader)
	if status != http.StatusOK || !strings.Contains(body, `"backfill_windows":[{"since":"2026-01-01T00:00:00Z","before":"2026-01-02T00:00:00Z"`) {
		t.Errorf("basic and week boundaries: %d %s", status, body)
	}
}

// TestCoverageEmitsTheBuildersInfoEvents pins build_sync_coverage_summary's
// Info events: waiting on every read; pending when no row; completed with
// the payload's gap and failed-range counts, projection version and
// refreshing flag, read before the model runs; no completed event when
// the payload lacks them (Python raises on the subscript first).
func TestCoverageEmitsTheBuildersInfoEvents(t *testing.T) {
	events := func(logs string) []string {
		var out []string
		for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
			if strings.Contains(line, "level=INFO") {
				out = append(out, line)
			}
		}
		return out
	}
	config := "sync_config_id=" + faultConfigID.String() + " history_lookback_days=3650"

	logs, status, _, _ := serveCoverage(t, &coverageReader{faultReader: &faultReader{}})
	got := events(logs.String())
	if status != http.StatusServiceUnavailable || len(got) != 2 ||
		!strings.Contains(got[0], "msg=sync_coverage_summary_waiting") || !strings.Contains(got[0], config) ||
		!strings.Contains(got[1], "msg=sync_coverage_projection_pending") || !strings.Contains(got[1], config) {
		t.Errorf("pending: %d %q", status, got)
	}

	reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: coverageMinimal, Invalidated: true}}
	logs, status, _, _ = serveCoverage(t, reader)
	got = events(logs.String())
	if status != http.StatusOK || len(got) != 2 || !strings.Contains(got[0], "msg=sync_coverage_summary_waiting") ||
		!strings.Contains(got[1], "msg=sync_coverage_summary_completed") || !strings.Contains(got[1], config) ||
		!strings.Contains(got[1], "elapsed_seconds=") || !strings.Contains(got[1], "gap_count=true") ||
		!strings.Contains(got[1], `failed_range_count=`) || !strings.Contains(got[1], "projection_version=2.0") ||
		!strings.Contains(got[1], "projection_refreshing=true") {
		t.Errorf("completed: %d %q", status, got)
	}

	reader = &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: `{"projection_version": 2, "overall": {"gap_count": 1}}`}}
	logs, status, _, _ = serveCoverage(t, reader)
	if status != http.StatusInternalServerError || strings.Contains(logs.String(), "sync_coverage_summary_completed") ||
		!strings.Contains(logs.String(), "step=coverage_log_fields") {
		t.Errorf("missing failed_range_count: %d %s", status, logs)
	}
}

// TestCoverageCompletedEventCarriesStoredValuesAsJSON pins the completed
// event's payload fields as the Python JSON logger writes extras: an
// integer past int64 is a number, a string is a string, and a list, an
// object or null is JSON, never a repr.
func TestCoverageCompletedEventCarriesStoredValuesAsJSON(t *testing.T) {
	payload := strings.Replace(strings.Replace(coverageMinimal, `"gap_count": true`, `"gap_count": 9223372036854775808`, 1),
		`"failed_range_count": "0"`, `"failed_range_count": [1, {"a": null}]`, 1)
	var logs bytes.Buffer
	reader := &coverageReader{faultReader: &faultReader{}, row: &coverageProjection{Payload: payload}}
	h := &handlers{store: reader, features: faultFeatures{}, logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	serveAs(t, h, h.getCoverage, "/x", map[string]string{"config_id": faultConfigID.String()})
	var completed map[string]json.RawMessage
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var event map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line), &event); err == nil && string(event["msg"]) == `"sync_coverage_summary_completed"` {
			completed = event
		}
	}
	for key, want := range map[string]string{
		"gap_count": `9223372036854775808`, "failed_range_count": `[1,{"a":null}]`,
		"projection_version": `2.0`, "projection_refreshing": `false`,
	} {
		if got := string(completed[key]); got != want {
			t.Errorf("%s = %s, want %s (all: %v)", key, got, want, completed)
		}
	}
}

// TestCoverageInfoEventsHaveExactNamesAndAttributeKeys pins each Info event's
// exact msg and its exact attribute key set, so a renamed event or an extra
// attribute (a payload, say) cannot enter the logs unnoticed.
func TestCoverageInfoEventsHaveExactNamesAndAttributeKeys(t *testing.T) {
	infoEvents := func(row *coverageProjection) []map[string]json.RawMessage {
		t.Helper()
		var logs bytes.Buffer
		reader := &coverageReader{faultReader: &faultReader{}, row: row}
		h := &handlers{store: reader, features: faultFeatures{}, logger: slog.New(slog.NewJSONHandler(&logs, nil))}
		serveAs(t, h, h.getCoverage, "/x", map[string]string{"config_id": faultConfigID.String()})
		var out []map[string]json.RawMessage
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			var event map[string]json.RawMessage
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				t.Fatalf("log line %q: %v", line, err)
			}
			if string(event["level"]) == `"INFO"` {
				out = append(out, event)
			}
		}
		return out
	}
	shape := func(event map[string]json.RawMessage) (string, string) {
		var keys []string
		for key := range event {
			if key != "time" && key != "level" && key != "msg" {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		return string(event["msg"]), strings.Join(keys, ",")
	}
	const configKeys = "history_lookback_days,org_id,sync_config_id"
	const completedKeys = "elapsed_seconds,failed_range_count,gap_count,history_lookback_days,org_id,projection_refreshing,projection_version,sync_config_id"
	for _, tc := range []struct {
		name  string
		row   *coverageProjection
		wants [][2]string
	}{
		{"pending", nil, [][2]string{
			{`"sync_coverage_summary_waiting"`, configKeys},
			{`"sync_coverage_projection_pending"`, configKeys},
		}},
		{"completed", &coverageProjection{Payload: coverageMinimal}, [][2]string{
			{`"sync_coverage_summary_waiting"`, configKeys},
			{`"sync_coverage_summary_completed"`, completedKeys},
		}},
	} {
		got := infoEvents(tc.row)
		if len(got) != len(tc.wants) {
			t.Errorf("%s: %d Info events, want %d", tc.name, len(got), len(tc.wants))
			continue
		}
		for i, want := range tc.wants {
			if msg, keys := shape(got[i]); msg != want[0] || keys != want[1] {
				t.Errorf("%s event %d: msg %s keys %s, want msg %s keys %s", tc.name, i, msg, keys, want[0], want[1])
			}
		}
	}
}
