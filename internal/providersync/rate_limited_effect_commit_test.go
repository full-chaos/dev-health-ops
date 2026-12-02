package providersync

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// The effect commit steps of executeRoute (CompareCompleteRoute,
// PrepareRouteSnapshot + CommitPrepared, Commit) after a provider answers 429
// with a Retry-After longer than the time left: the client ends the retry with
// the context still alive (CHAOS-14546), so nothing but the route's own answer
// stands between that 429 and a commit.

const rateLimitedCommitRetryAfter = 25 * time.Second

type rateLimitedCommitDoer struct {
	mu       sync.Mutex
	requests int
}

func (doer *rateLimitedCommitDoer) Do(request *http.Request) (*http.Response, error) {
	doer.mu.Lock()
	doer.requests++
	doer.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusTooManyRequests, Status: http.StatusText(http.StatusTooManyRequests),
		Header:  http.Header{"Retry-After": {"25"}, "Content-Type": {"application/json"}},
		Body:    io.NopCloser(strings.NewReader(`{"message":"slow down"}`)),
		Request: request,
	}, nil
}

// rateLimitedCollectHandler makes one provider request. With hold set it
// keeps a rate_limited answer the way a route that holds its watermark does:
// the batch goes on with no watermark and the part marked incomplete.
type rateLimitedCollectHandler struct {
	batch      CompleteRouteBatch
	hold       bool
	requestErr error
	ctxErr     error
}

func (handler *rateLimitedCollectHandler) Collect(
	ctx context.Context,
	_ Claim,
	_ providerfoundation.Credential,
	client *providerfoundation.HTTPClient,
	_ time.Time,
) (CompleteRouteBatch, error) {
	response, err := client.Do(ctx, http.MethodGet, "/probe", nil)
	handler.requestErr, handler.ctxErr = err, ctx.Err()
	if err == nil {
		_ = response.Body.Close()
		return handler.batch, nil
	}
	if handler.hold && isRateLimited(err) {
		batch := handler.batch
		batch.Watermark = nil
		batch.Result = map[string]any{"records": 4, "incomplete": []string{"probe"}}
		return batch, nil
	}
	return CompleteRouteBatch{}, err
}

// commitStepRecorder records each commit step the executor reaches and
// whether its context was still alive at the call.
type commitStepRecorder struct {
	mu    sync.Mutex
	steps []string
}

func (recorder *commitStepRecorder) record(ctx context.Context, step string) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	state := "live"
	if ctx.Err() != nil {
		state = "dead"
	}
	recorder.steps = append(recorder.steps, step+":"+state)
}

func (recorder *commitStepRecorder) got() []string {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return append([]string(nil), recorder.steps...)
}

type recordingCommitComparator struct{ recorder *commitStepRecorder }

func (comparator recordingCommitComparator) CompareCompleteRoute(
	ctx context.Context, _ Claim, _ CompleteRouteBatch,
) (ShadowComparison, error) {
	comparator.recorder.record(ctx, "compare")
	return ShadowComparison{Match: true}, nil
}

type recordingCommitLedger struct {
	*memoryEffectLedger
	recorder *commitStepRecorder
}

func (ledger recordingCommitLedger) PrepareRouteSnapshot(
	ctx context.Context, claim Claim, batch CompleteRouteBatch,
	comparison ShadowComparison, normalizedAt time.Time,
) (EffectLedgerState, error) {
	ledger.recorder.record(ctx, "prepare_snapshot")
	return ledger.memoryEffectLedger.PrepareRouteSnapshot(ctx, claim, batch, comparison, normalizedAt)
}

func (ledger recordingCommitLedger) PrepareEffects(
	ctx context.Context, claim Claim, desired EffectLedgerState, now time.Time,
) (EffectLedgerState, error) {
	ledger.recorder.record(ctx, "prepare_effects")
	return ledger.memoryEffectLedger.PrepareEffects(ctx, claim, desired, now)
}

func (ledger recordingCommitLedger) CommitEffect(
	ctx context.Context, claim Claim, index int, digest string, now time.Time,
) error {
	ledger.recorder.record(ctx, "commit_effect")
	return ledger.memoryEffectLedger.CommitEffect(ctx, claim, index, digest, now)
}

type recordingCommitSink struct {
	*memoryEffectSink
	recorder *commitStepRecorder
}

func (sink recordingCommitSink) WriteEffect(ctx context.Context, claim Claim, batch EffectBatch) error {
	sink.recorder.record(ctx, "write_effect")
	return sink.memoryEffectSink.WriteEffect(ctx, claim, batch)
}

type rateLimitedCommitRun struct {
	result   CompleteRouteExecutionResult
	err      error
	handler  *rateLimitedCollectHandler
	ledger   *memoryEffectLedger
	sink     *memoryEffectSink
	recorder *commitStepRecorder
	doer     *rateLimitedCommitDoer
}

func runRateLimitedCommit(
	t *testing.T, ctx context.Context, descriptor CompleteRouteDescriptor, hold bool,
) rateLimitedCommitRun {
	t.Helper()
	now := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)
	claim, session := completeRouteSession(t, now, false)
	run := rateLimitedCommitRun{
		handler:  &rateLimitedCollectHandler{batch: completeRouteFixture(t, claim), hold: hold},
		ledger:   &memoryEffectLedger{},
		sink:     &memoryEffectSink{},
		recorder: &commitStepRecorder{},
		doer:     &rateLimitedCommitDoer{},
	}
	executor := completeRouteExecutor(
		now, run.handler,
		recordingCommitLedger{memoryEffectLedger: run.ledger, recorder: run.recorder},
		recordingCommitSink{memoryEffectSink: run.sink, recorder: run.recorder},
	)
	executor.Doer = fakehttp.Client(run.doer)
	executor.Retry = providerfoundation.RetryPolicy{MaxAttempts: 3, InitialWait: time.Minute, MaxWait: time.Minute}
	executor.Comparator = recordingCommitComparator{recorder: run.recorder}
	run.result, run.err = executor.Execute(ctx, session, descriptor)
	return run
}

func rateLimitedCommitDescriptors(t *testing.T) map[string]CompleteRouteDescriptor {
	t.Helper()
	prepared, ok := Descriptor("launchdarkly", "feature-flags")
	if !ok || !prepared.PreparedManifestRecovery {
		t.Fatalf("launchdarkly/feature-flags descriptor=%+v ok=%v, want a prepared-recovery route", prepared, ok)
	}
	recollect, _ := recollectRouteDescriptor(t)
	return map[string]CompleteRouteDescriptor{
		"prepared snapshot commit": prepared,
		"recollect commit":         recollect,
	}
}

func assertRateLimitedClass(t *testing.T, err error) {
	t.Helper()
	var providerErr *providerfoundation.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Class != providerfoundation.ErrorRateLimited ||
		providerErr.RetryAfter != rateLimitedCommitRetryAfter {
		t.Fatalf("error = %v, want the rate_limited class carrying RetryAfter %s", err, rateLimitedCommitRetryAfter)
	}
}

func assertNoCommitStepReached(t *testing.T, run rateLimitedCommitRun) {
	t.Helper()
	if steps := run.recorder.got(); len(steps) != 0 {
		t.Fatalf("commit steps reached after the early rate_limited return: %v, want none", steps)
	}
	if run.ledger.state.SchemaVersion != "" || run.ledger.preparedPrepares != 0 || len(run.sink.destinations) != 0 {
		t.Fatalf("ledger=%+v prepares=%d writes=%v, want no manifest, no completion and no write",
			run.ledger.state, run.ledger.preparedPrepares, run.sink.destinations)
	}
	if run.result.Watermark != nil || run.result.Effects != (EffectCommitResult{}) || run.result.Comparison != (ShadowComparison{}) {
		t.Fatalf("result watermark=%v effects=%+v comparison=%+v, want none", run.result.Watermark, run.result.Effects, run.result.Comparison)
	}
}

// TestRateLimitedEarlyReturnReachesNoEffectCommitStep: a route that returns
// the rate_limited error defers before compare, prepare and commit, on a
// context that is still alive, so no step can commit on it.
func TestRateLimitedEarlyReturnReachesNoEffectCommitStep(t *testing.T) {
	t.Parallel()
	for name, descriptor := range rateLimitedCommitDescriptors(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			run := runRateLimitedCommit(t, ctx, descriptor, false)
			if run.handler.ctxErr != nil {
				t.Fatalf("context at the route's return = %v, want alive (the early rate_limited return)", run.handler.ctxErr)
			}
			if run.doer.requests != 1 {
				t.Fatalf("provider requests = %d, want 1 (the wait past the deadline is not slept)", run.doer.requests)
			}
			assertRateLimitedClass(t, run.err)
			assertNoCommitStepReached(t, run)
		})
	}
}

// TestRateLimitedEarlyReturnOnExpiredContextReachesNoEffectCommitStep: a
// request on a context whose deadline has passed ends as a deadline error and
// no commit step is reached.
func TestRateLimitedEarlyReturnOnExpiredContextReachesNoEffectCommitStep(t *testing.T) {
	t.Parallel()
	for name, descriptor := range rateLimitedCommitDescriptors(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			run := runRateLimitedCommit(t, ctx, descriptor, true)
			if !errors.Is(run.err, context.DeadlineExceeded) {
				t.Fatalf("error = %v, want a deadline error", run.err)
			}
			assertNoCommitStepReached(t, run)
		})
	}
}

// TestRateLimitedLookupHeldByTheRouteCommitsOnALiveContextWithoutAWatermark:
// a route that keeps a rate_limited answer and holds its watermark reaches
// every commit step on a live context and commits exactly its batch, with no
// watermark.
func TestRateLimitedLookupHeldByTheRouteCommitsOnALiveContextWithoutAWatermark(t *testing.T) {
	t.Parallel()
	want := map[string][]string{
		"prepared snapshot commit": {
			"compare:live", "prepare_snapshot:live",
			"write_effect:live", "commit_effect:live", "write_effect:live", "commit_effect:live",
			"write_effect:live", "commit_effect:live", "write_effect:live", "commit_effect:live",
		},
		"recollect commit": {
			"compare:live", "prepare_effects:live",
			"write_effect:live", "commit_effect:live", "write_effect:live", "commit_effect:live",
			"write_effect:live", "commit_effect:live", "write_effect:live", "commit_effect:live",
		},
	}
	for name, descriptor := range rateLimitedCommitDescriptors(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			run := runRateLimitedCommit(t, ctx, descriptor, true)
			if run.err != nil {
				t.Fatal(run.err)
			}
			assertRateLimitedClass(t, run.handler.requestErr)
			if run.handler.ctxErr != nil {
				t.Fatalf("context at the route's return = %v, want alive", run.handler.ctxErr)
			}
			if got := run.recorder.got(); !reflect.DeepEqual(got, want[name]) {
				t.Fatalf("commit steps = %v, want %v", got, want[name])
			}
			if run.result.Watermark != nil {
				t.Fatalf("watermark = %v, want held (nil)", run.result.Watermark)
			}
			if !reflect.DeepEqual(run.result.Result["incomplete"], []string{"probe"}) {
				t.Fatalf("result = %v, want the held part named incomplete", run.result.Result)
			}
			wantWrites := []string{"feature_flag", "feature_flag_event", "feature_flag_link", "work_graph_edges"}
			if run.result.Effects.Written != len(wantWrites) || !reflect.DeepEqual(run.sink.destinations, wantWrites) {
				t.Fatalf("effects=%+v writes=%v, want exactly the batch's %v", run.result.Effects, run.sink.destinations, wantWrites)
			}
			for index, effect := range run.ledger.state.Effects {
				if effect.Status != GenerationBlockCommitted {
					t.Fatalf("ledger effect %d status = %s, want committed", index, effect.Status)
				}
			}
		})
	}
}

// gitLabVersionRateLimitedDoer answers GET /api/v4/version with 429 and a
// Retry-After past the deadline; every other request goes to inner.
type gitLabVersionRateLimitedDoer struct {
	inner  providerfoundation.HTTPDoer
	probes int
}

func (doer *gitLabVersionRateLimitedDoer) Do(request *http.Request) (*http.Response, error) {
	if request.URL.Path == "/api/v4/version" {
		doer.probes++
		return &http.Response{
			StatusCode: http.StatusTooManyRequests, Status: http.StatusText(http.StatusTooManyRequests),
			Header:  http.Header{"Retry-After": {"25"}, "Content-Type": {"application/json"}},
			Body:    http.NoBody,
			Request: request,
		}, nil
	}
	return doer.inner.Do(request)
}

// TestGitLabWorkItemsVersionProbeRateLimitedCommitsTheBatchOfACurrentGitLab:
// the one sweep row the live context turned from an error into a commit with a
// watermark (gitlab/work_items|req02|429) commits the same effects and
// watermark as a run whose version probe answered a GitLab from 16.7 on.
func TestGitLabWorkItemsVersionProbeRateLimitedCommitsTheBatchOfACurrentGitLab(t *testing.T) {
	statusMapping := loadRealStatusMapping(t)
	collect := func(ctx context.Context, doer providerfoundation.HTTPDoer) (CompleteRouteBatch, error) {
		claim := nativeTestClaim("gitlab", "work-items")
		return (GitLabWorkItemsRouteHandler{StatusMapping: statusMapping, PerPage: 2, MaxPages: 10, NestedMaxPages: 10}).Collect(
			ctx, claim, providerfoundation.Credential{Provider: "gitlab", ID: claim.CredentialID},
			sweepClient(t, "gitlab", "https://gitlab.example", doer, rateLimitedCommitRetryAfter), sweepG3Now())
	}
	current := gitLabWorkItemResponses()
	current["/api/v4/version"] = []string{`{"version":"17.2.1-ee","revision":"abc"}`}
	want, err := collect(context.Background(), &gitLabWorkItemsDoer{responses: current})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	limited := &gitLabVersionRateLimitedDoer{inner: &gitLabWorkItemsDoer{responses: gitLabWorkItemResponses()}}
	got, err := collect(ctx, limited)
	if err != nil {
		t.Fatalf("error = %v, want the probe's fallback and a batch", err)
	}
	if limited.probes != 1 {
		t.Fatalf("version probes = %d, want 1 rate-limited probe", limited.probes)
	}
	if ctx.Err() != nil {
		t.Fatalf("context = %v, want alive after the rate_limited probe", ctx.Err())
	}
	if got.Watermark == nil || want.Watermark == nil || !got.Watermark.Equal(*want.Watermark) {
		t.Fatalf("watermark = %v, want %v", got.Watermark, want.Watermark)
	}
	if !reflect.DeepEqual(got.Effects, want.Effects) {
		t.Fatalf("effects differ from a current GitLab's batch:\n got %+v\nwant %+v", got.Effects, want.Effects)
	}
}
