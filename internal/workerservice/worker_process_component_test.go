package workerservice

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
)

func newRecordingWorkerPresence() *recordingWorkerPresence {
	return &recordingWorkerPresence{
		started: make(chan struct{}), draining: make(chan struct{}), removed: make(chan struct{}),
	}
}

func TestWorkerProcessStartRollbackUsesConfiguredShutdownBudget(t *testing.T) {
	t.Parallel()
	started := &deadlineShutdownComponent{deadline: make(chan time.Time, 1)}
	budget := time.Second
	component := workerProcessComponent{
		components: []lifecycle.Component{
			started,
			failingStartComponent{err: errors.New("start failed")},
		},
		budget: budget,
	}
	before := time.Now()
	if err := component.Start(context.Background()); err == nil {
		t.Fatal("Start() succeeded after a child start failure")
	}
	deadline := <-started.deadline
	if deadline.Before(before) || deadline.After(before.Add(budget+100*time.Millisecond)) {
		t.Fatalf("rollback deadline = %v, want within reviewed budget", deadline)
	}
}

func TestWorkerProcessComponentStopsChildrenConcurrently(t *testing.T) {
	t.Parallel()
	first := &blockingShutdownComponent{
		name: "first", entered: make(chan struct{}), release: make(chan struct{}),
	}
	second := &blockingShutdownComponent{
		name: "second", entered: make(chan struct{}), release: make(chan struct{}),
	}
	component := workerProcessComponent{
		components: []lifecycle.Component{first, second}, budget: time.Minute,
	}
	done := make(chan error, 1)
	go func() { done <- component.Shutdown(context.Background()) }()
	for _, entered := range []<-chan struct{}{first.entered, second.entered} {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("worker children did not enter shutdown concurrently")
		}
	}
	close(first.release)
	close(second.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestWorkerPresenceWaitsForChildrenBeforeRemoval(t *testing.T) {
	t.Parallel()
	child := &blockingShutdownComponent{
		name: "child", entered: make(chan struct{}), release: make(chan struct{}),
	}
	presence := newRecordingWorkerPresence()
	component := workerProcessComponent{
		components: []lifecycle.Component{child}, budget: time.Minute, presence: presence,
	}
	done := make(chan error, 1)
	go func() { done <- component.Shutdown(context.Background()) }()

	select {
	case <-presence.draining:
	case <-time.After(time.Second):
		t.Fatal("worker presence was not marked draining")
	}
	select {
	case <-child.entered:
	case <-time.After(time.Second):
		t.Fatal("worker child did not enter shutdown")
	}
	select {
	case <-presence.removed:
		t.Fatal("worker presence was removed while a worker child was running")
	default:
	}
	close(child.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-presence.removed:
	case <-time.After(time.Second):
		t.Fatal("worker presence was not removed after the worker child stopped")
	}
}

func TestWorkerPresenceSurvivesExpiredShutdownAttempt(t *testing.T) {
	t.Parallel()
	child := &blockingShutdownComponent{
		name: "child", entered: make(chan struct{}), release: make(chan struct{}),
	}
	presence := newRecordingWorkerPresence()
	component := workerProcessComponent{
		components: []lifecycle.Component{child}, budget: time.Minute, presence: presence,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- component.Shutdown(ctx) }()

	select {
	case <-presence.draining:
	case <-time.After(time.Second):
		t.Fatal("worker presence was not marked draining")
	}
	select {
	case <-child.entered:
	case <-time.After(time.Second):
		t.Fatal("worker child did not enter shutdown")
	}
	<-ctx.Done()
	select {
	case <-done:
		t.Fatal("worker shutdown returned while a worker child was running")
	default:
	}
	select {
	case <-presence.removed:
		t.Fatal("worker presence was removed after the shutdown attempt expired")
	default:
	}

	close(child.release)
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v, want deadline exceeded", err)
	}
	select {
	case <-presence.removed:
		t.Fatal("expired shutdown attempt deleted worker presence")
	default:
	}
}
