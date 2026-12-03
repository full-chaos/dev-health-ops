package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Normal work of one classifier call is under 1 ms and the shared method deadline is 100 ms; a call that has not returned after
// blockingBound is blocked on the error's own method (margin: 20x the deadline, 2000x the work).
const blockingBound = 2 * time.Second

// gate holds every blocking method until the test ends, so abandoned calls do not stay counted against leakCap.
var gate chan struct{}

type blockingAs struct{}

func (blockingAs) Error() string { return "blocking as" }
func (blockingAs) As(any) bool   { <-gate; return false }

type blockingIs struct{}

func (blockingIs) Error() string { return "blocking is" }
func (blockingIs) Is(error) bool { <-gate; return false }

type blockingUnwrap struct{}

func (blockingUnwrap) Error() string { return "blocking unwrap" }
func (blockingUnwrap) Unwrap() error { <-gate; return nil }

type blockingUnwrapMulti struct{}

func (blockingUnwrapMulti) Error() string   { return "blocking unwrap multi" }
func (blockingUnwrapMulti) Unwrap() []error { <-gate; return nil }

func openGate(t *testing.T) {
	t.Helper()
	gate = make(chan struct{})
	t.Cleanup(func() {
		close(gate)
		deadline := time.Now().Add(blockingBound)
		for leakedCalls.Load() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	})
}

func TestBlockingChainMethodsReturnWithinBound(t *testing.T) {
	openGate(t)
	methods := map[string]error{
		"As":          blockingAs{},
		"Is":          blockingIs{},
		"Unwrap":      blockingUnwrap{},
		"UnwrapMulti": blockingUnwrapMulti{},
	}
	var target *blockingAs
	classifiers := map[string]func(error){
		"ErrorClass":         func(err error) { _ = ErrorClass(err) },
		"TransportClass":     func(err error) { _ = TransportClass(err) },
		"ErrorAs":            func(err error) { _ = ErrorAs(err, &target) },
		"RetryableTransport": func(err error) { _ = RetryableTransport(err) },
		"ErrorLeaves":        func(err error) { _, _ = ErrorLeaves(err) },
		"ErrorType":          func(err error) { _ = ErrorType(err) },
		"ErrorAttrs":         func(err error) { _ = ErrorAttrs(err) },
	}
	forms := map[string]func(error) error{
		"joined": func(blocking error) error { return errors.Join(errors.New("outer"), blocking) },
		"direct": func(blocking error) error { return blocking },
	}
	for method, blocking := range methods {
		for form, wrap := range forms {
			for name, classify := range classifiers {
				wrapped := wrap(blocking)
				done := make(chan struct{})
				go func() {
					defer close(done)
					classify(wrapped)
				}()
				select {
				case <-done:
				case <-time.After(blockingBound):
					t.Errorf("%s over a %s error with a blocking %s did not return in %s", name, form, method, blockingBound)
				}
			}
		}
	}
}

type countingAs struct{ calls *atomic.Int64 }

func (countingAs) Error() string { return "counting as" }
func (c countingAs) As(any) bool { c.calls.Add(1); return true }

func TestUntrustedMethodNotCalledAtLeakCap(t *testing.T) {
	var calls atomic.Int64
	err := countingAs{&calls}
	var target *blockingAs

	if !ErrorAs(err, &target) || calls.Load() != 1 {
		t.Fatalf("below the cap: ErrorAs matched = false or calls = %d, want a match and 1 call", calls.Load())
	}

	saved := leakCap
	leakCap = leakedCalls.Load()
	t.Cleanup(func() { leakCap = saved })
	calls.Store(0)
	done := make(chan bool, 1)
	go func() { done <- ErrorAs(err, &target) }()
	select {
	case matched := <-done:
		if matched || calls.Load() != 0 {
			t.Errorf("at the cap: matched = %v, calls = %d, want no match and no call", matched, calls.Load())
		}
	case <-time.After(blockingBound):
		t.Errorf("at the cap: ErrorAs did not return in %s", blockingBound)
	}
}

func TestTrustedChainsClassifyAsBefore(t *testing.T) {
	dns := &net.DNSError{Err: "no such host", Name: "host.invalid"}
	cases := []struct {
		name      string
		err       error
		class     string
		transport string
	}{
		{"fmt wrap", fmt.Errorf("op: %w", context.Canceled), ErrorClassCanceled, "canceled"},
		{"join", errors.Join(errors.New("a"), io.EOF), "eof", "eof"},
		{"net op", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, "refused", "refused"},
		{"url dns", &url.Error{Op: "Get", URL: "http://host.invalid", Err: dns}, "dns", "dns"},
		{"pg", &pgconn.PgError{Code: "23505"}, ErrorClassPostgres, "protocol"},
	}
	for _, tc := range cases {
		if got := ErrorClass(tc.err); got != tc.class {
			t.Errorf("%s: ErrorClass = %q, want %q", tc.name, got, tc.class)
		}
		if got := TransportClass(tc.err); got != tc.transport {
			t.Errorf("%s: TransportClass = %q, want %q", tc.name, got, tc.transport)
		}
	}
	var gotDNS *net.DNSError
	if !ErrorAs(&url.Error{Op: "Get", Err: dns}, &gotDNS) || gotDNS != dns {
		t.Error("ErrorAs did not reach the *net.DNSError under a *url.Error")
	}
	var gotPg *pgconn.PgError
	pg := &pgconn.PgError{Code: "23505"}
	if !ErrorAs(fmt.Errorf("x: %w", pg), &gotPg) || gotPg != pg {
		t.Error("ErrorAs did not reach the *pgconn.PgError under a wrap")
	}
}
