package workerservice

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
)

type recordingCoverageCache struct{ orgs []string }

func (cache *recordingCoverageCache) InvalidateOrg(_ context.Context, orgID string) error {
	cache.orgs = append(cache.orgs, orgID)
	return nil
}

type scriptedCoverageCacheOpener struct {
	results []error
	calls   int
	closes  int
	cache   *recordingCoverageCache
}

func (opener *scriptedCoverageCacheOpener) open(context.Context) (daily.CoverageCacheInvalidator, func(), error) {
	result := opener.results[opener.calls]
	opener.calls++
	if result != nil {
		return nil, nil, result
	}
	return opener.cache, func() { opener.closes++ }, nil
}

func TestLazyCoverageCacheInvalidatorDoesNoIOAtConstruction(t *testing.T) {
	opener := &scriptedCoverageCacheOpener{results: []error{nil}, cache: &recordingCoverageCache{}}
	_ = newLazyCoverageCacheInvalidator(opener.open)
	if opener.calls != 0 {
		t.Fatalf("construction opened Valkey %d times, want 0", opener.calls)
	}
}

func TestLazyCoverageCacheInvalidatorRetriesTheOpenAfterAFailure(t *testing.T) {
	refused := errors.New("Valkey readiness check failed")
	opener := &scriptedCoverageCacheOpener{results: []error{refused, nil}, cache: &recordingCoverageCache{}}
	lazy := newLazyCoverageCacheInvalidator(opener.open)

	err := lazy.InvalidateOrg(context.Background(), "org-1")
	if !errors.Is(err, errCoverageCacheValkeyOpen) || !errors.Is(err, refused) {
		t.Fatalf("first bump error = %v, want the named open failure wrapping the cause", err)
	}
	if !strings.Contains(err.Error(), "valkey (VALKEY_URI)") {
		t.Fatalf("first bump error does not name the dependency: %v", err)
	}
	if err := lazy.InvalidateOrg(context.Background(), "org-2"); err != nil {
		t.Fatalf("second bump after Valkey became reachable: %v", err)
	}
	if err := lazy.InvalidateOrg(context.Background(), "org-3"); err != nil {
		t.Fatalf("third bump: %v", err)
	}
	if opener.calls != 2 {
		t.Fatalf("opens = %d, want 2 (one failed, one kept)", opener.calls)
	}
	if got := strings.Join(opener.cache.orgs, ","); got != "org-2,org-3" {
		t.Fatalf("bumped orgs = %q, want org-2,org-3", got)
	}
	if err := lazy.Close(); err != nil {
		t.Fatal(err)
	}
	if opener.closes != 1 {
		t.Fatalf("closes = %d, want 1", opener.closes)
	}
}
