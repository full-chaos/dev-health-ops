package cicd

import (
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/testops"
	"github.com/full-chaos/dev-health-ops/internal/platform/percentileinput"
)

// pipelineBucket mirrors compute_cicd.py's PipelineBucket TypedDict.
type pipelineBucket struct {
	pipelines int
	success   int
	durations []float64
	queues    []float64
	// runDurations/runQueues hold one element per counted run (nil = no sample of that kind), parallel.
	runDurations []*float64
	runQueues    []*float64
}

// nonNilSamples is a non-nil sample array: a row with no sample stores an empty array.
func nonNilSamples(samples []*float64) []*float64 {
	if samples == nil {
		return []*float64{}
	}
	return samples
}

func utcDayWindow(day time.Time) (time.Time, time.Time) {
	start := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	return start, start.AddDate(0, 0, 1)
}

// percentile mirrors compute_cicd.py's module-level _percentile: linear
// interpolation between closest ranks. This is the SAME formula
// internal/jobs/metrics/daily/repouser/compute.go's percentile implements
// (Python duplicates the identical function across compute.py and
// compute_cicd.py rather than sharing it; this package follows the same
// convention rather than importing repouser's unexported helper).
func percentile(values []float64, pct float64) float64 {
	values = percentileinput.DropNonFinite(values, percentileinput.CICDPercentile)
	if len(values) == 0 {
		return 0
	}
	switch {
	case pct <= 0:
		return minFloat(values)
	case pct >= 100:
		return maxFloat(values)
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	if len(sorted) == 1 {
		return sorted[0]
	}
	// float64(...) on rank is load-bearing (CHAOS-4818): sort.Float64s above
	// can push the compiler to rematerialize rank after the call instead of
	// reusing the already-rounded value, fusing that recomputation with the
	// next statement's subtraction (frac := rank - float64(lo)) into one
	// FNMSUBD on arm64 -- fusion "across statements", not just within one.
	rank := float64(float64(len(sorted)-1) * (pct / 100.0))
	lo := int(rank)
	hi := lo + 1
	if hi > len(sorted)-1 {
		hi = len(sorted) - 1
	}
	frac := rank - float64(lo)
	// float64(...) around each product prevents Go from fusing this into one
	// FMA on arm64, which would round differently than CPython's
	// compute_cicd._percentile (CHAOS-4818).
	return float64(sorted[lo]*(1-frac)) + float64(sorted[hi]*frac)
}

func minFloat(values []float64) float64 {
	result := values[0]
	for _, value := range values[1:] {
		if value < result {
			result = value
		}
	}
	return result
}

func maxFloat(values []float64) float64 {
	result := values[0]
	for _, value := range values[1:] {
		if value > result {
			result = value
		}
	}
	return result
}

func mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, value := range values {
		sum += value
	}
	return sum / float64(len(values))
}

func ptr(value float64) *float64 { return &value }

// successStatuses mirrors compute_cicd.py's literal set:
// {"success", "succeeded", "passed"}.
var successStatuses = map[string]bool{"success": true, "succeeded": true, "passed": true}

// ComputeCICDMetricsDaily mirrors compute_cicd_metrics_daily (compute_cicd.py:42).
//
// day is the target UTC calendar day (time-of-day/location ignored). A run
// counts on the UTC day it finishes: pipelineRuns is expected to already be
// filtered by LoadPipelineRuns' finished_at window (see the package doc) and
// this function re-applies that filter in-process. started_at only feeds the
// duration and queue samples.
func ComputeCICDMetricsDaily(day time.Time, pipelineRuns []PipelineRunRow, computedAt time.Time) []CICDMetric {
	start, end := utcDayWindow(day)
	computedAtUTC := computedAt.UTC()

	byRepo := map[string]*pipelineBucket{}
	order := make([]string, 0)
	for _, row := range pipelineRuns {
		if row.FinishedAt == nil {
			continue
		}
		finishedAt := row.FinishedAt.UTC()
		if finishedAt.Before(start) || !finishedAt.Before(end) {
			continue
		}
		startedAt := row.StartedAt.UTC()
		if testops.ExcludedFromPipelineCounts(row.Status) || testops.IsOpenRun(row.Status) {
			continue
		}
		repoKey := row.RepoID.String()
		bucket, ok := byRepo[repoKey]
		if !ok {
			bucket = &pipelineBucket{}
			byRepo[repoKey] = bucket
			order = append(order, repoKey)
		}

		bucket.pipelines++
		status := strings.ToLower(strings.TrimSpace(row.Status))
		if successStatuses[status] {
			bucket.success++
		}

		var runDuration, runQueue *float64
		durationMin := finishedAt.Sub(startedAt).Minutes()
		if durationMin >= 0 {
			bucket.durations = append(bucket.durations, durationMin)
			runDuration = ptr(durationMin)
		}

		// A re-run's queued_at is the run's first creation and its started_at the latest attempt's start: no queue sample.
		if row.RetryCount == 0 && row.QueuedAt != nil {
			queueMin := startedAt.Sub(row.QueuedAt.UTC()).Minutes()
			if queueMin >= 0 {
				bucket.queues = append(bucket.queues, queueMin)
				runQueue = ptr(queueMin)
			}
		}
		bucket.runDurations = append(bucket.runDurations, runDuration)
		bucket.runQueues = append(bucket.runQueues, runQueue)
	}

	// sorted(by_repo.items(), key=lambda kv: kv[0]) -- ascending by repo_id
	// string.
	sort.Strings(order)

	records := make([]CICDMetric, 0, len(order))
	for _, repoKey := range order {
		bucket := byRepo[repoKey]
		repoID := uuid.MustParse(repoKey)
		pipelines := bucket.pipelines
		success := bucket.success
		successRate := 0.0
		if pipelines > 0 {
			successRate = float64(success) / float64(pipelines)
		}

		var avgDuration, p90Duration, avgQueue *float64
		if len(bucket.durations) > 0 {
			avgDuration = ptr(mean(bucket.durations))
			p90Duration = ptr(percentile(bucket.durations, 90.0))
		}
		if len(bucket.queues) > 0 {
			avgQueue = ptr(mean(bucket.queues))
		}

		records = append(records, CICDMetric{
			RepoID:             repoID,
			Day:                day,
			PipelinesCount:     pipelines,
			SuccessRate:        successRate,
			AvgDurationMinutes: avgDuration,
			P90DurationMinutes: p90Duration,
			AvgQueueMinutes:    avgQueue,
			ComputedAt:         computedAtUTC,
			PooledRunMinutes:   nonNilSamples(bucket.runDurations),
			PooledQueueMinutes: nonNilSamples(bucket.runQueues),
		})
	}
	return records
}
