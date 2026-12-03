package admin

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestAPagerDutyWaitEdgeKeepsItsExactValueInTheRefusedHeader(t *testing.T) {
	for _, row := range []struct{ name, retryAfter, want string }{
		{"overflowing float", "1e309", "9223372036854775807"},
		{"past 2^53", "9007199254740993", "9007199254740993"},
		{"one nanosecond past 5 s rounds up", "5.0000000000000001", "6"},
	} {
		t.Run(row.name, func(t *testing.T) {
			doer := &scriptedPagerDuty{answers: repeatAnswer(5, scriptedAnswer{status: 429, headers: http.Header{"Retry-After": {row.retryAfter}}})}
			var sleeps []time.Duration
			_, failure := recordingHandlers(&sleeps).pagerDutyGET(context.Background(), doer, pagerDutyTarget, pagerDutyAuthForTest())
			if failure == nil || failure.status != http.StatusTooManyRequests {
				t.Fatalf("failure = %+v, WANT 429", failure)
			}
			if got := failure.header.Get("Retry-After"); got != row.want || doer.calls != 1 || len(sleeps) != 0 {
				t.Fatalf("Retry-After %q, requests %d, sleeps %v, WANT %s, 1, none", got, doer.calls, sleeps, row.want)
			}
		})
	}
}

func TestAPagerDutyFarDateWaitKeepsItsSecondsInTheRefusedHeader(t *testing.T) {
	when := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	doer := &scriptedPagerDuty{answers: []scriptedAnswer{{status: 429, headers: http.Header{"Retry-After": {when.Format(http.TimeFormat)}}}}}
	var sleeps []time.Duration
	_, failure := recordingHandlers(&sleeps).pagerDutyGET(context.Background(), doer, pagerDutyTarget, pagerDutyAuthForTest())
	if failure == nil || failure.status != http.StatusTooManyRequests {
		t.Fatalf("failure = %+v, WANT 429", failure)
	}
	got, err := strconv.ParseInt(failure.header.Get("Retry-After"), 10, 64)
	want := when.Unix() - time.Now().Unix()
	if err != nil || got < want-5 || got > want+5 || doer.calls != 1 || len(sleeps) != 0 {
		t.Fatalf("Retry-After %v (%v), requests %d, sleeps %v, WANT about %d, 1, none", got, err, doer.calls, sleeps, want)
	}
}
