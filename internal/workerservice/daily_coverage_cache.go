package workerservice

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/full-chaos/dev-health-ops/internal/cacheinvalidation"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	valkeystore "github.com/full-chaos/dev-health-ops/internal/storage/valkey"
)

// errCoverageCacheValkeyOpen names the dependency in every failed bump, so the
// finalize's failure line says Valkey without a code trace.
var errCoverageCacheValkeyOpen = errors.New("valkey (VALKEY_URI) open failed")

type coverageCacheOpener func(context.Context) (daily.CoverageCacheInvalidator, func(), error)

// lazyCoverageCacheInvalidator opens Valkey on the first bump, never at boot.
// The bump is optional by contract (a failure never fails the committed
// finalize), so an unreachable Valkey must not keep the daily family, and with
// it every queue of the worker, from starting. A failed open is tried again on
// the next bump, so the bump comes back once Valkey is reachable.
type lazyCoverageCacheInvalidator struct {
	open        coverageCacheOpener
	mu          sync.Mutex
	invalidator daily.CoverageCacheInvalidator
	close       func()
}

func newLazyCoverageCacheInvalidator(open coverageCacheOpener) *lazyCoverageCacheInvalidator {
	return &lazyCoverageCacheInvalidator{open: open}
}

func (lazy *lazyCoverageCacheInvalidator) InvalidateOrg(ctx context.Context, orgID string) error {
	invalidator, err := lazy.opened(ctx)
	if err != nil {
		return err
	}
	return invalidator.InvalidateOrg(ctx, orgID)
}

func (lazy *lazyCoverageCacheInvalidator) opened(ctx context.Context) (daily.CoverageCacheInvalidator, error) {
	lazy.mu.Lock()
	defer lazy.mu.Unlock()
	if lazy.invalidator != nil {
		return lazy.invalidator, nil
	}
	invalidator, closeFn, err := lazy.open(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCoverageCacheValkeyOpen, err)
	}
	lazy.invalidator, lazy.close = invalidator, closeFn
	return invalidator, nil
}

func (lazy *lazyCoverageCacheInvalidator) Close() error {
	lazy.mu.Lock()
	defer lazy.mu.Unlock()
	if lazy.close != nil {
		lazy.close()
	}
	lazy.invalidator, lazy.close = nil, nil
	return nil
}

func openValkeyCoverageCache(uri secrets.Value) coverageCacheOpener {
	return func(ctx context.Context) (daily.CoverageCacheInvalidator, func(), error) {
		client, err := valkeystore.Open(ctx, valkeystore.DefaultConfig(uri.Reveal()))
		if err != nil {
			return nil, nil, err
		}
		invalidator, err := cacheinvalidation.NewValkeyOrgCacheInvalidator(client)
		if err != nil {
			client.Close()
			return nil, nil, err
		}
		return invalidator, client.Close, nil
	}
}
