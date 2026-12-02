package containers

import (
	"context"
	"errors"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

// retryCreate gives the first create half of the caller's remaining time, so
// a hung Docker create cannot eat the whole caller deadline. When that first
// attempt fails on its own deadline while the caller ctx is still live, it
// terminates any container the attempt returned and creates once more with
// the caller ctx. Any other error is returned as is.
func retryCreate(
	ctx context.Context,
	create func(context.Context) (testcontainers.Container, error),
) (testcontainers.Container, error) {
	attemptCtx, cancel := ctx, context.CancelFunc(func() {})
	if deadline, ok := ctx.Deadline(); ok {
		attemptCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
	}
	container, err := create(attemptCtx)
	cancel()
	if err == nil || ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
		return container, err
	}
	if container != nil {
		termCtx, termCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		_ = container.Terminate(termCtx)
		termCancel()
	}
	return create(ctx)
}
