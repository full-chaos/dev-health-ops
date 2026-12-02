package containers

import (
	"context"
	"errors"

	"github.com/testcontainers/testcontainers-go"
)

// retryCreate runs create once more when the first call failed on a create
// deadline while the caller's own ctx is still live (a slow Docker daemon or
// image pull). Any other error, or a dead ctx, is returned as is.
func retryCreate(
	ctx context.Context,
	create func(context.Context) (testcontainers.Container, error),
) (testcontainers.Container, error) {
	container, err := create(ctx)
	if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return create(ctx)
	}
	return container, err
}
