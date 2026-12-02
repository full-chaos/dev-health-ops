package containers

import (
	"context"
	"errors"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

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
