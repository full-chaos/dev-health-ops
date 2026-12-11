package jobruntime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The daily bridge's compatibility executor could only report a status
// code: a partition where a native family wrote real rows and one where it
// silently wrote nothing looked identical from outside. These tests assert
// the numbers reach the EXPOSITION, mirroring dora_telemetry_test.go for the
// daily bridge's per-family (not per-kind) shape (CHAOS-4276).
func TestDailyMetricsNativeFamilyCountersReachTheExposition(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatalf("new collector: %v", err)
	}

	if err := collector.ObserveDailyMetricsNativeFamily(
		"team_wellbeing", DailyMetricsNativeFamilyOutcomeComputed, 12, 50*time.Millisecond,
	); err != nil {
		t.Fatalf("observe: %v", err)
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"team_wellbeing", DailyMetricsNativeFamilyOutcomeRefused, 0, 0,
	); err != nil {
		t.Fatalf("observe: %v", err)
	}

	exposition := collector.PrometheusText()
	for _, want := range []string{
		`worker_daily_metrics_native_family_outcome_total{family="team_wellbeing",outcome="computed"} 1`,
		`worker_daily_metrics_native_family_outcome_total{family="team_wellbeing",outcome="refused"} 1`,
		`worker_daily_metrics_native_family_rows_written_total{family="team_wellbeing"} 12`,
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing %q\nfull exposition:\n%s", want, exposition)
		}
	}
}

// TestDailyMetricsNativeFamilyAcceptsCICD pins cicd (CHAOS-4292) into the
// closed dailyMetricsNativeFamilies allowlist -- a family flipped to
// families.json's "go" without also being added here has EVERY
// ObserveDailyMetricsNativeFamily("cicd", ...) call refused with "daily
// metrics native family is not registered", silently losing the family's
// outcome/rows-written/duration series (found in review before merge).
func TestDailyMetricsNativeFamilyAcceptsCICD(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatalf("new collector: %v", err)
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"cicd", DailyMetricsNativeFamilyOutcomeComputed, 4, 25*time.Millisecond,
	); err != nil {
		t.Fatalf("observe cicd: %v", err)
	}
	exposition := collector.PrometheusText()
	for _, want := range []string{
		`worker_daily_metrics_native_family_outcome_total{family="cicd",outcome="computed"} 1`,
		`worker_daily_metrics_native_family_rows_written_total{family="cicd"} 4`,
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing %q\nfull exposition:\n%s", want, exposition)
		}
	}
}

// TestDailyMetricsNativeFamilyIncludesFileHotspotsFamilies is CHAOS-4277's
// telemetry registration proof (codex round 1 finding #2): dailyMetrics
// NativeFamilies is a CLOSED allow-list, and computeNativeFamilies
// (internal/jobs/metrics/daily/daily.go) discards ObserveDailyMetricsNative
// Family's error (`_ = handler.nativeObserver.Observe...`), so a family
// absent from this list silently loses ALL its telemetry -- both the
// "computed" and "refused" outcomes, forever, with no visible symptom short
// of reading this source file. Before this ticket's fix, "file_hotspots"
// and "file_risk_hotspots" were both absent.
func TestDailyMetricsNativeFamilyIncludesFileHotspotsFamilies(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatalf("new collector: %v", err)
	}
	for _, family := range []string{"file_hotspots", "file_risk_hotspots"} {
		if err := collector.ObserveDailyMetricsNativeFamily(
			family, DailyMetricsNativeFamilyOutcomeComputed, 7, 5*time.Millisecond,
		); err != nil {
			t.Fatalf("%s must be a registered native family, got: %v", family, err)
		}
		exposition := collector.PrometheusText()
		want := `worker_daily_metrics_native_family_rows_written_total{family="` + family + `"} 7`
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing %q\nfull exposition:\n%s", want, exposition)
		}
	}
}

// TestDailyMetricsNativeFamiliesCoverEveryPortedFamily is the drift guard
// for the whole CLASS, not just one instance: dailyMetricsNativeFamilies has
// missed a newly-ported family SIX times now (team_wellbeing/repo_user_commit
// landed together; then CHAOS-4277, CHAOS-4292 (cicd), CHAOS-4293, CHAOS-4294,
// and CHAOS-4295 (incident) each either needed a human to remember to add
// this line or, in incident's/cicd's case, initially forgot to -- a check
// that depends on a human remembering is not a check). This reads
// families.json directly (the same drift-gated source families_test.go
// reads) and asserts every family already flipped to "port":"go" there is
// ALSO present in dailyMetricsNativeFamilies -- so the next lane that flips
// its family's port without touching this list gets a red test instead of a
// silently-refused telemetry call in production.
func TestDailyMetricsNativeFamiliesCoverEveryPortedFamily(t *testing.T) {
	repoRoot := jobruntimeRepositoryRoot(t)
	raw, err := os.ReadFile(filepath.Join(repoRoot, "internal", "jobs", "metrics", "daily", "families.json"))
	if err != nil {
		t.Fatalf("read families.json: %v", err)
	}
	var registry struct {
		Families []struct {
			Name string `json:"name"`
			Port string `json:"port"`
		} `json:"families"`
	}
	if err := json.Unmarshal(raw, &registry); err != nil {
		t.Fatalf("decode families.json: %v", err)
	}

	registered := make(map[string]bool, len(dailyMetricsNativeFamilies))
	seen := make(map[string]int, len(dailyMetricsNativeFamilies))
	for _, family := range dailyMetricsNativeFamilies {
		registered[family] = true
		seen[family]++
	}
	// The map conversion above is what this coverage check needs, and it is
	// also what HIDES a duplicate: a second "work_item" entry satisfies every
	// membership test while writeDailyMetricsNativeFamily (telemetry_daily_metrics.go) ranges
	// over the SLICE, emitting two Prometheus samples for one label set. Codex
	// r2 P3, executed: "telemetry duplicate allowlist passes map coverage: true
	// has duplicate: true". Assert on the slice, not on its map projection.
	for family, count := range seen {
		if count > 1 {
			t.Errorf(
				"dailyMetricsNativeFamilies lists %q %d times -- the collector "+
					"ranges over this slice, so a duplicate emits duplicate "+
					"Prometheus samples for one label set",
				family, count)
		}
	}

	var missing []string
	for _, family := range registry.Families {
		if family.Port == "go" && !registered[family.Name] {
			missing = append(missing, family.Name)
		}
	}
	if len(missing) > 0 {
		t.Fatalf(
			"families.json marks %v as port=\"go\" but dailyMetricsNativeFamilies "+
				"(telemetry_daily_metrics.go) does not list them -- every ObserveDailyMetricsNativeFamily "+
				"call for these families is silently refused with \"not registered\", losing "+
				"all outcome/rows-written/duration telemetry for the family. Add each name to "+
				"dailyMetricsNativeFamilies.",
			missing,
		)
	}
}

func jobruntimeRepositoryRoot(t *testing.T) string {
	t.Helper()
	working, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for directory := working; ; {
		if _, err := os.Stat(filepath.Join(directory, "go.mod")); err == nil {
			return directory
		}
		parent := filepath.Dir(directory)
		if parent == directory {
			t.Fatal("could not find repository root (no go.mod found)")
		}
		directory = parent
	}
}

// TestDailyMetricsNativeFamilyAcceptsTestopsRisk pins testops_risk
// (CHAOS-4294) into the registered set the same way team_wellbeing/
// repo_user_commit already are -- without dailyMetricsNativeFamilies
// listing it, ObserveDailyMetricsNativeFamily silently refuses every
// observation TestopsRiskExecutor reports (the exact failure mode this
// test guards: a family flips families.json to "go" and gets a real Go
// executor, but its telemetry reports "not registered" forever because
// this second, independent closed set was never updated to match).
func TestDailyMetricsNativeFamilyAcceptsTestopsRisk(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatalf("new collector: %v", err)
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"testops_risk", DailyMetricsNativeFamilyOutcomeComputed, 3, 5*time.Millisecond,
	); err != nil {
		t.Fatalf("testops_risk must be a registered native family: %v", err)
	}
	exposition := collector.PrometheusText()
	for _, want := range []string{
		`worker_daily_metrics_native_family_outcome_total{family="testops_risk",outcome="computed"} 1`,
		`worker_daily_metrics_native_family_rows_written_total{family="testops_risk"} 3`,
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing %q\nfull exposition:\n%s", want, exposition)
		}
	}
}

func TestDailyMetricsNativeFamilyRejectsUnregisteredFamily(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"not_a_registered_family", DailyMetricsNativeFamilyOutcomeComputed, 1, time.Millisecond,
	); err == nil {
		t.Fatal("an unregistered family must be refused")
	}
}

func TestDailyMetricsNativeFamilyRefusesNegativeCounts(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"team_wellbeing", DailyMetricsNativeFamilyOutcomeComputed, -1, time.Millisecond,
	); err == nil {
		t.Error("negative rowsWritten must be refused")
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"team_wellbeing", DailyMetricsNativeFamilyOutcomeComputed, 1, -time.Millisecond,
	); err == nil {
		t.Error("negative duration must be refused")
	}
	if strings.Contains(collector.PrometheusText(), `family="team_wellbeing",outcome="computed"} 1`) {
		t.Error("a refused observation must not have been counted")
	}
}

// TestDailyMetricsNativeFamilyZeroSeriesExistBeforeAnyObservation proves the
// series exist at zero from process start, exactly like
// dailyMetricsFamilyZeroRowsWithSource: an operator's alert must be able to
// bind to the series before the first failure, not only after it.
func TestDailyMetricsNativeFamilyZeroSeriesExistBeforeAnyObservation(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatal(err)
	}
	exposition := collector.PrometheusText()
	for _, want := range []string{
		`worker_daily_metrics_native_family_outcome_total{family="team_wellbeing",outcome="computed"} 0`,
		`worker_daily_metrics_native_family_outcome_total{family="team_wellbeing",outcome="refused"} 0`,
		`worker_daily_metrics_native_family_rows_written_total{family="team_wellbeing"} 0`,
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing zero-value series %q", want)
		}
	}
}

// CHAOS-4290, #2241 r2 Finding 4.
//
// The partial_write outcome's own doc promises it "carries the TRUE
// rows-written count, not zero ... precisely the number an operator needs to
// reason about duplication". The collector recorded rows and duration only for
// Computed, so the event was counted and the count was thrown away -- the
// contract and the code said opposite things, and the code won silently.
//
// The rows a partial write landed are the only number that says how much
// duplication a redrive could cause, which is exactly the decision this series
// exists to support now that any native finalize failure redrives.
func TestPartialWriteRecordsItsRowsAndDuration(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatalf("new collector: %v", err)
	}
	if err := collector.ObserveDailyMetricsNativeFamily(
		"team_wellbeing", DailyMetricsNativeFamilyOutcomePartialWrite, 7, 30*time.Millisecond,
	); err != nil {
		t.Fatalf("observe partial_write: %v", err)
	}
	// A REFUSED observation carrying a NONZERO row count that must be ignored.
	//
	// The obvious version passes 0 here, and it proves nothing: the assertion
	// below would pass whether refused is filtered or not, so it could not tell
	// "records rows for partial_write" from "records rows for everything". 99 is
	// a number that WILL show up in the total if the asymmetry breaks. (Caught
	// by lane-port-review-bench on the #2235 side of the same fix.)
	if err := collector.ObserveDailyMetricsNativeFamily(
		"team_wellbeing", DailyMetricsNativeFamilyOutcomeRefused, 99, 5*time.Millisecond,
	); err != nil {
		t.Fatalf("observe refused: %v", err)
	}

	exposition := collector.PrometheusText()
	for _, want := range []string{
		`worker_daily_metrics_native_family_outcome_total{family="team_wellbeing",outcome="partial_write"} 1`,
		`worker_daily_metrics_native_family_outcome_total{family="team_wellbeing",outcome="refused"} 1`,
		`worker_daily_metrics_native_family_rows_written_total{family="team_wellbeing"} 7`,
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing %q -- a partial_write whose row count is "+
				"dropped tells an operator an event happened but not how much data it "+
				"may duplicate\nfull exposition:\n%s", want, exposition)
		}
	}
}

// TestDailyMetricsNativeFamilyPartialWriteCarriesItsRowCount pins the one
// thing the partial_write outcome exists to communicate.
//
// A family that fails on its third output table has already committed the
// first two. The row count is not decoration: it is the number an operator
// uses to size the duplication a fail-open re-drive would create, and it is
// the only number that distinguishes "wrote nothing, safe to re-drive" from
// "wrote nine thousand rows, do NOT re-drive". Counting the EVENT while
// dropping the COUNT -- which is what ObserveDailyMetricsNativeFamily did
// until codex r2 on #2241 found it -- leaves rows_written_total understating
// what is on disk. That is the same silent undercount ErrPartialWrite was
// introduced to remove, reintroduced one layer further out, which is why it
// survived review: the executor side was correct and only the telemetry lied.
//
// The refused half of this test is not filler. It pins the ASYMMETRY on
// purpose: a later "just record for every outcome" simplification would make
// refused contribute its rowsWritten argument too, and this test goes red.
func TestDailyMetricsNativeFamilyPartialWriteCarriesItsRowCount(t *testing.T) {
	collector, err := NewMetricsCollector(MetricDimensions{})
	if err != nil {
		t.Fatalf("new collector: %v", err)
	}

	if err := collector.ObserveDailyMetricsNativeFamily(
		"benchmarking", DailyMetricsNativeFamilyOutcomePartialWrite, 1234, 700*time.Millisecond,
	); err != nil {
		t.Fatalf("observe partial_write: %v", err)
	}
	// A refused observation carrying a NONZERO count. Passing 0 here would make
	// the assertion below pass whether refused is filtered or not, and would
	// prove nothing.
	if err := collector.ObserveDailyMetricsNativeFamily(
		"benchmarking", DailyMetricsNativeFamilyOutcomeRefused, 99, 5*time.Second,
	); err != nil {
		t.Fatalf("observe refused: %v", err)
	}

	exposition := collector.PrometheusText()
	for _, want := range []string{
		`worker_daily_metrics_native_family_outcome_total{family="benchmarking",outcome="partial_write"} 1`,
		`worker_daily_metrics_native_family_outcome_total{family="benchmarking",outcome="refused"} 1`,
		// 1234, not 1333: the refused observation's 99 must NOT be included.
		`worker_daily_metrics_native_family_rows_written_total{family="benchmarking"} 1234`,
		// The duration histogram observed the partial_write and not the
		// refused, so its count is exactly 1.
		`worker_daily_metrics_native_family_duration_seconds_count{family="benchmarking"} 1`,
	} {
		if !strings.Contains(exposition, want) {
			t.Errorf("exposition is missing %q\nfull exposition:\n%s", want, exposition)
		}
	}

	// Stated as its own assertion so the failure message names the actual
	// defect rather than a missing substring.
	if strings.Contains(exposition,
		`worker_daily_metrics_native_family_rows_written_total{family="benchmarking"} 0`) {
		t.Error(
			"partial_write recorded 1234 rows but rows_written_total reads 0 -- the outcome is " +
				"counted while its row count is dropped, so an operator sees a partial write " +
				"happened but cannot tell whether 0 or 9000 rows are on disk, which is the only " +
				"input to the re-drive decision")
	}
}
