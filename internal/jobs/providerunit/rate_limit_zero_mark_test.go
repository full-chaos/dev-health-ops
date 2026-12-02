package providerunit

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
)

// A wait that starts before the first chunk is saved stores a zero mark, so the first committed chunk restarts the wait
// sequence (CHAOS-14702). Both arms: the provider rate limit and the gateway burst.
func TestWaitBeforeTheFirstSavedChunkStoresAZeroMarkAndTheFirstChunkRestartsIt(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		failure error
	}{
		{"rate limit", rateLimitError(time.Minute)},
		{"gateway burst", &providerfoundation.ProviderError{Class: providerfoundation.ErrorTransient, StatusCode: http.StatusServiceUnavailable}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
			unit := providerUnit()
			unit.Provider, unit.Dataset = "github", "cicd"
			handler, repository := gatewayUnitHandler(unit, now, test.failure)
			var live *providersync.RateLimitProgressMark
			repository.checkpointProgress = func() *providersync.RateLimitProgressMark { return live }
			work := func() {
				t.Helper()
				execution := providerExecution(unit, now, 1)
				execution.Definition.MaxAttempts = 5
				if _, snoozed := jobruntime.SnoozeDelay(handler.Work(context.Background(), execution)); !snoozed {
					t.Fatal("not deferred; want an attempt-neutral snooze")
				}
				now = repository.availableAt
			}

			work()
			if mark := repository.rateLimitProgressMark; mark == nil || *mark != (providersync.RateLimitProgressMark{}) {
				t.Fatalf("mark after a wait before any saved chunk = %v, want the zero mark", mark)
			}
			work()
			if repository.rateLimitEpisodeRestarts != 0 {
				t.Fatalf("restarts=%d with no chunk saved, want 0", repository.rateLimitEpisodeRestarts)
			}

			live = &providersync.RateLimitProgressMark{PreparedChunks: 1, NextOrdinal: 1}
			work()
			if repository.rateLimitEpisodeRestarts != 1 || repository.rateLimitDeferrals != 1 {
				t.Fatalf("restarts=%d deferrals=%d after the first committed chunk, want 1 restart and a fresh episode",
					repository.rateLimitEpisodeRestarts, repository.rateLimitDeferrals)
			}
		})
	}
}
