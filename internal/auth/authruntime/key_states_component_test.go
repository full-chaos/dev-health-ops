package authruntime

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/token"
)

// The key-state reader is registered right after the store, so shutdown (the
// reverse of this order) ends its read before the pool closes.
func TestConfigureRegistersTheKeyStatesComponentAfterTheStore(t *testing.T) {
	cfg, err := authconfig.Load(authconfig.Spec{LookupEnv: lookupFrom(map[string]string{
		authconfig.EnvDatabaseURI:     "postgres://auth@127.0.0.1:1/devhealth",
		authconfig.EnvSigningKeyFile:  "/nonexistent",
		authconfig.EnvSigningKeyID:    "key-states-test",
		authconfig.EnvAPIAddress:      "127.0.0.1:0",
		authconfig.EnvOperatorAddress: "127.0.0.1:1",
	})})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	components, err := configure(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() {
		for _, component := range components {
			_ = component.Shutdown(context.Background())
		}
	})
	for i, component := range components {
		if _, ok := component.(keyStatesComponent); ok {
			if i != 1 {
				t.Fatalf("key-state component at index %d, want 1 (right after the store)", i)
			}
			return
		}
	}
	t.Fatal("configure did not register the key-state component")
}

// deafStates ignores its context: a read blocks until the test releases it,
// as a driver stuck below cancellation does. It reports the context's error
// at release.
type deafStates struct {
	release chan struct{}
	ctxErr  chan error
}

func (d *deafStates) KeyStates(ctx context.Context) ([]token.KeyStateRow, error) {
	<-d.release
	d.ctxErr <- ctx.Err()
	return nil, errors.New("released")
}

// Shutdown ends at its own context's deadline, not at the read timeout, when
// the read in flight ignores cancellation; the read's context is cancelled
// first, and the read goroutine ends once the source lets it go.
func TestKeyStatesComponentShutdownEndsAtItsContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &deafStates{release: make(chan struct{}), ctxErr: make(chan error, 1)}
		// The read timeout is an hour: only the shutdown context can end the wait in time.
		states := token.NewKeyStates(token.KeyStatesConfig{Source: source, ReadTimeout: time.Hour})
		cold, cancelCold := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancelCold()
		if _, err := states.Rows(cold); err == nil {
			t.Fatal("a cold read against a blocked source answered")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		deadline, _ := ctx.Deadline()
		component := keyStatesComponent{states: states}
		if err := component.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown = %v", err)
		}
		if at := time.Now(); !at.Equal(deadline) {
			t.Errorf("Shutdown returned at %v of virtual time relative to its deadline, want exactly at it", at.Sub(deadline))
		}
		close(source.release)
		if err := <-source.ctxErr; !errors.Is(err, context.Canceled) {
			t.Errorf("the read's context at release = %v, want %v (Close cancels the read first)", err, context.Canceled)
		}
		synctest.Wait()
		// The read goroutine has ended: with no read in flight a second Shutdown returns at once.
		before := time.Now()
		if err := component.Shutdown(context.Background()); err != nil {
			t.Fatalf("second Shutdown = %v", err)
		}
		if waited := time.Since(before); waited != 0 {
			t.Errorf("second Shutdown waited %v of virtual time: the read goroutine is still in flight", waited)
		}
	})
}
