package containers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

type fakeContainer struct {
	testcontainers.Container
	terminated int
}

func (f *fakeContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	f.terminated++
	return nil
}

func TestRetryCreateDecision(t *testing.T) {
	boom := errors.New("boom")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	cases := []struct {
		name      string
		ctx       context.Context
		errs      []error
		wantCalls int
		wantErr   error
	}{
		{"deadline then ok retries once", context.Background(), []error{context.DeadlineExceeded, nil}, 2, nil},
		{"deadline twice stops after one retry", context.Background(), []error{context.DeadlineExceeded, context.DeadlineExceeded, nil}, 2, context.DeadlineExceeded},
		{"other error no retry", context.Background(), []error{boom, nil}, 1, boom},
		{"ok no retry", context.Background(), []error{nil}, 1, nil},
		{"dead caller ctx no retry", cancelled, []error{context.DeadlineExceeded, nil}, 1, context.DeadlineExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			_, err := retryCreate(tc.ctx, func(context.Context) (testcontainers.Container, error) {
				e := tc.errs[calls]
				calls++
				return nil, e
			})
			if calls != tc.wantCalls {
				t.Fatalf("calls = %d, want %d", calls, tc.wantCalls)
			}
			if !errors.Is(err, tc.wantErr) && err != tc.wantErr {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestRetryCreateTerminatesFirstContainer(t *testing.T) {
	first := &fakeContainer{}
	calls := 0
	_, err := retryCreate(context.Background(), func(context.Context) (testcontainers.Container, error) {
		calls++
		if calls == 1 {
			return first, context.DeadlineExceeded
		}
		return &fakeContainer{}, nil
	})
	if err != nil || calls != 2 || first.terminated != 1 {
		t.Fatalf("err=%v calls=%d terminated=%d", err, calls, first.terminated)
	}
}

func TestRetryCreateFirstAttemptCannotTakeWholeCallerBudget(t *testing.T) {
	caller, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	calls := 0
	_, err := retryCreate(caller, func(ctx context.Context) (testcontainers.Container, error) {
		calls++
		if calls == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if caller.Err() != nil {
			t.Fatal("caller ctx dead before the retry")
		}
		return nil, nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
