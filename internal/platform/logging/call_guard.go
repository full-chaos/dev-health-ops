package logging

import (
	"reflect"
	"strings"
	"sync/atomic"
	"time"
)

// An error's own As, Is and Unwrap methods are code the log path does not own (CHAOS-10234): recover stops a panic, not a method
// that never returns. A method of a type outside the stdlib and the pgx family runs in a goroutine under one shared deadline for
// the whole classifier call. A call that misses the deadline is abandoned and counted; at leakCap abandoned calls no untrusted
// method is called at all, so a hostile type cannot grow memory without bound.
var (
	callDeadline = 100 * time.Millisecond
	leakCap      = int64(64)
	leakedCalls  atomic.Int64
)

// guard is the shared deadline of one classifier call; it starts at the first untrusted method call.
type guard struct{ deadline time.Time }

func newGuard() *guard { return &guard{} }

// trusted reports whether the dynamic type of err is declared in the stdlib or in github.com/jackc/ (pgx, pgconn). Types of this
// module are not trusted.
func trusted(err error) bool {
	typ := reflect.TypeOf(err)
	if typ == nil {
		return false
	}
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	path := typ.PkgPath()
	if path == "" {
		return false
	}
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".") || strings.HasPrefix(path, "github.com/jackc/")
}

// guarded runs fn, a method call on err, under recover; for an untrusted err it runs in a goroutine bounded by the guard's
// deadline. A skipped, timed-out or panicking call answers the zero value.
func guarded[T any](g *guard, err error, fn func() T) (out T) {
	safe := func() (res T) {
		defer func() {
			if recover() != nil {
				var zero T
				res = zero
			}
		}()
		return fn()
	}
	if trusted(err) {
		return safe()
	}
	if leakedCalls.Load() >= leakCap {
		return out
	}
	now := time.Now()
	if g.deadline.IsZero() {
		g.deadline = now.Add(callDeadline)
	}
	remaining := g.deadline.Sub(now)
	if remaining <= 0 {
		return out
	}
	type call struct {
		phase atomic.Int32 // 0 running, 1 finished, 2 abandoned
		out   T
	}
	state := &call{}
	done := make(chan struct{})
	go func() {
		res := safe()
		state.out = res
		if state.phase.CompareAndSwap(0, 1) {
			close(done)
		} else {
			leakedCalls.Add(-1)
		}
	}()
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-done:
		return state.out
	case <-timer.C:
		if state.phase.CompareAndSwap(0, 2) {
			leakedCalls.Add(1)
			return out
		}
		<-done
		return state.out
	}
}
