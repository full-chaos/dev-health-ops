package providerfoundation

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	valkeygo "github.com/valkey-io/valkey-go"
)

type BudgetKey struct {
	Provider, OrgID, Host, CostClass string
	Limit                            int
	TTL                              time.Duration
}

// SyncBudgetKey exactly mirrors Python BudgetGuard's advisory-lock key.
//
// PARTIALLY WIRED as of CHAOS-4175 family 3 (native dispatch_sync_run):
// SyncBudgetKey.String() IS now called, from
// internal/syncdispatchruntime/budget_limits.go's budgetKeyFor -- the SAME
// field order (provider, org_id, host, credential_fingerprint, dimension,
// route_family) verified against Python's own _budget_key, reused directly
// rather than re-deriving a third copy of the join. AdvisoryLockID() and
// PostgresBudgetLocker below remain UNWIRED, still deliberately: dispatch's
// own admission loop only ever has the STRING form of a budget key by the
// point it needs to lock (budget_enforce.go's sortedBudgetKeys, already
// sort.Strings'd), never a reconstructed []SyncBudgetKey, so reusing
// PostgresBudgetLocker.Lock would mean re-deriving structs just to re-sort
// them the same way it already does internally -- a worse fit than a
// second, string-keyed lock-acquire function
// (internal/syncdispatchruntime/budget_advisory_locks.go's
// acquireBudgetAdvisoryLocks) using the IDENTICAL SHA-256-truncated-to-63-bit
// algorithm PostgresBudgetLocker.AdvisoryLockID() implements here. Not a
// fork of a reuse candidate that needed behavioral adaptation -- a
// deliberately separate implementation for a shape PostgresBudgetLocker
// never fits, verified equivalent, not assumed.
type SyncBudgetKey struct {
	Provider, OrgID, Host, CredentialFingerprint, Dimension, RouteFamily string
}

func (k SyncBudgetKey) String() string {
	return strings.Join([]string{k.Provider, k.OrgID, k.Host, k.CredentialFingerprint, k.Dimension, k.RouteFamily}, ":")
}

func (k SyncBudgetKey) AdvisoryLockID() int64 {
	digest := sha256.Sum256([]byte(k.String()))
	return int64(binary.BigEndian.Uint64(digest[:8]) & ((uint64(1) << 63) - 1))
}

// PostgresBudgetLocker uses the same PostgreSQL advisory locks as the Python
// guard. It owns no parallel reservation table: the unit's authoritative
// DISPATCHING/RUNNING lease is the durable in-flight reservation seen by both
// runtimes.
type PostgresBudgetLocker struct{}

func (PostgresBudgetLocker) Lock(ctx context.Context, tx pgx.Tx, keys []SyncBudgetKey) error {
	if tx == nil {
		return ErrBudgetUnavailable
	}
	ordered := append([]SyncBudgetKey(nil), keys...)
	sort.Slice(ordered, func(left, right int) bool { return ordered[left].String() < ordered[right].String() })
	for _, key := range ordered {
		if key.Provider == "" || key.OrgID == "" || key.Dimension == "" || key.RouteFamily == "" {
			return ErrBudgetUnavailable
		}
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", key.AdvisoryLockID()); err != nil {
			return ErrBudgetUnavailable
		}
	}
	return nil
}

func (k BudgetKey) Validate() error {
	if k.Provider == "" || k.OrgID == "" || k.CostClass == "" || k.Limit < 1 || k.TTL <= 0 {
		return ErrBudgetUnavailable
	}
	return nil
}
func (k BudgetKey) String() string {
	return strings.Join([]string{"provider_budget", keyPart(k.Provider), keyPart(k.OrgID), keyPart(k.Host), keyPart(k.CostClass)}, ":")
}
func keyPart(value string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return "_"
}

type Reservation interface{ Release(context.Context) error }
type BudgetStore interface {
	Acquire(context.Context, BudgetKey) (Reservation, error)
}

// BudgetWaitObserver records real-execution latency on the provider
// cost-budget acquire and backoff-gate wait paths as worker_budget_wait_seconds.
// provider and costClass are exactly the bounded, credential-free pair
// BudgetKey.Validate already enforces (never an org, host, or credential). A
// nil Observer on ValkeyBudgetStore/ValkeyBackoffGate keeps both types working
// with no metrics, matching every other optional dependency in this package.
type BudgetWaitObserver interface {
	ObserveProviderBudgetWait(provider, costClass string, wait time.Duration) error
}

// ValkeyBudgetStore uses a single Lua admission/release protocol, so Go
// workers share a provider/org/host/cost limit across processes. The key
// vocabulary is deliberately stable and has no credentials or request data.
type ValkeyBudgetStore struct {
	Client valkeygo.Client
	// Observer records how long Acquire spent asking the shared Valkey store
	// for a reservation — round-trip and lock-contention latency, not a
	// client-side backoff sleep (this store never sleeps; a denial is
	// returned immediately as ErrBudgetContended). It is observed on both
	// the granted and the denied path, since both represent real time this
	// call spent waiting on the budget subsystem.
	Observer BudgetWaitObserver
}

const budgetAcquireLua = `local current=redis.call('GET',KEYS[1]); if not current then current=0 else current=tonumber(current) end; if current>=tonumber(ARGV[1]) then return 0 end; redis.call('INCR',KEYS[1]); redis.call('PEXPIRE',KEYS[1],ARGV[2]); return 1`
const budgetReleaseLua = `local current=redis.call('GET',KEYS[1]); if not current then return 0 end; current=tonumber(current); if current<=1 then redis.call('DEL',KEYS[1]); return 0 end; redis.call('DECR',KEYS[1]); return current-1`

func (s ValkeyBudgetStore) Acquire(ctx context.Context, key BudgetKey) (Reservation, error) {
	if s.Client == nil || key.Validate() != nil {
		return nil, ErrBudgetUnavailable
	}
	started := time.Now()
	response := valkeygo.NewLuaScriptNoSha(budgetAcquireLua).Exec(ctx, s.Client, []string{key.String()}, []string{strconv.Itoa(key.Limit), strconv.FormatInt(key.TTL.Milliseconds(), 10)})
	allowed, err := response.AsInt64()
	s.observeWait(key, started)
	if err != nil {
		return nil, ErrBudgetUnavailable
	}
	if allowed != 1 {
		return nil, ErrBudgetContended
	}
	return &valkeyReservation{client: s.Client, key: key.String()}, nil
}

func (s ValkeyBudgetStore) observeWait(key BudgetKey, started time.Time) {
	if s.Observer == nil {
		return
	}
	_ = s.Observer.ObserveProviderBudgetWait(key.Provider, key.CostClass, time.Since(started))
}

type valkeyReservation struct {
	client valkeygo.Client
	key    string
	once   sync.Once
	err    error
}

func (r *valkeyReservation) Release(ctx context.Context) error {
	r.once.Do(func() {
		r.err = valkeygo.NewLuaScriptNoSha(budgetReleaseLua).Exec(ctx, r.client, []string{r.key}, nil).Error()
	})
	if r.err != nil {
		return ErrBudgetUnavailable
	}
	return nil
}

// BackoffGate uses the exact existing Python key: rate_limit:<provider>:<org
// or _>:<host or _>. This is the coexistence contract with Celery workers.
type BackoffGate interface {
	Wait(context.Context) (time.Duration, error)
	Penalize(context.Context, time.Duration) error
}
type ValkeyBackoffGate struct {
	Client                valkeygo.Client
	Provider, OrgID, Host string
	MaxBackoff            time.Duration
	Now                   func() time.Time
	// CostClass is the same bounded class this gate's calling client is
	// budgeted under. It exists solely to label worker_budget_wait_seconds:
	// the gate's own Valkey key never includes it (see key(), which is
	// intentionally identical to the Python rate_limit:<provider>:<org or
	// _>:<host or _> contract).
	CostClass string
	// Observer records the real backoff duration this Wait call computed and
	// returned to its caller — the actual time the caller now knows it must
	// not send another request, not a call-latency measurement.
	Observer BudgetWaitObserver
}

// applied is returned via tostring, not as a bare Lua number. Redis/Valkey's
// Lua-to-RESP conversion truncates a returned Lua number to an integer reply
// (dropping the millisecond fraction this value legitimately carries as a
// Unix-seconds timestamp), and valkey-go's .AsFloat64() only parses
// string-typed replies — so a bare `return applied` both loses precision on
// the wire and fails client-side decoding ("message type int64 is not a
// string") against a real server. tostring keeps the full value and matches
// the bulk-string reply Penalize's caller already expects.
const backoffPenalizeLua = `local old=tonumber(redis.call('GET',KEYS[1]) or '0'); local proposed=tonumber(ARGV[1]); local applied=math.max(old,proposed); redis.call('SET',KEYS[1],applied,'EX',ARGV[2]); return tostring(applied)`

func (g ValkeyBackoffGate) key() string {
	return fmt.Sprintf("rate_limit:%s:%s:%s", keyPart(g.Provider), keyPart(g.OrgID), keyPart(g.Host))
}
func (g ValkeyBackoffGate) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}
func (g ValkeyBackoffGate) Wait(ctx context.Context) (time.Duration, error) {
	if g.Client == nil {
		return 0, ErrBudgetUnavailable
	}
	raw, err := g.Client.Do(ctx, g.Client.B().Get().Key(g.key()).Build()).AsFloat64()
	if valkeygo.IsValkeyNil(err) {
		g.observeWait(0)
		return 0, nil
	}
	if err != nil {
		return 0, ErrBudgetUnavailable
	}
	wait := time.Duration((raw - float64(g.now().UnixMilli())/1000) * float64(time.Second))
	if wait < 0 {
		wait = 0
	}
	g.observeWait(wait)
	return wait, nil
}

func (g ValkeyBackoffGate) observeWait(wait time.Duration) {
	if g.Observer == nil {
		return
	}
	_ = g.Observer.ObserveProviderBudgetWait(g.Provider, g.CostClass, wait)
}
func (g ValkeyBackoffGate) Penalize(ctx context.Context, delay time.Duration) error {
	if g.Client == nil {
		return ErrBudgetUnavailable
	}
	if g.MaxBackoff <= 0 {
		g.MaxBackoff = 5 * time.Minute
	}
	if delay < 0 {
		delay = 0
	}
	if delay > g.MaxBackoff {
		delay = g.MaxBackoff
	}
	expiration := int((2 * g.MaxBackoff).Seconds())
	_, err := valkeygo.NewLuaScriptNoSha(backoffPenalizeLua).Exec(ctx, g.Client, []string{g.key()}, []string{strconv.FormatFloat(float64(g.now().Add(delay).UnixMilli())/1000, 'f', 3, 64), strconv.Itoa(expiration)}).AsFloat64()
	if err != nil {
		return ErrBudgetUnavailable
	}
	return nil
}

type Metrics struct {
	mu                             sync.Mutex
	requests                       map[string]uint64
	budgetDenied                   map[string]uint64
	budgetReleaseErrors            map[string]uint64
	gatePenalizeErrors             map[string]uint64
	inventoryPageCap               map[string]uint64
	deepStop                       map[string]uint64
	perRunTruncation               map[string]uint64
	artifactSkipped                map[string]uint64
	artifactReads                  map[string]uint64
	openRunSkipped                 map[string]uint64
	nonReportMembersSkipped        map[string]uint64
	skippedArtifactCauseOverflow   map[string]uint64
	snapshotDiscarded              map[string]uint64
	resumeReanchor                 map[string]uint64
	unitTerminalWithRows           map[string]uint64
	incidentEntitlementRefused     map[string]uint64
	budgetUnderestimate            map[string]uint64
	allArtifactsUnreadable         map[string]uint64
	workItemTeamAttributionWritten map[string]uint64
	teamAttributionMembershipLayer map[string]uint64
	ownershipChecked               map[string]uint64
	projectsV2DegradedSnapshots    map[string]uint64
	unitClaimed                    map[string]uint64
	unitFailed                     map[string]uint64
	treeWalkNearCeiling            map[string]uint64
	cursorCutListDropped           map[string]uint64
	reportRetractionLimited        map[string]uint64
	cicdPartialSuccess             map[string]uint64
	duplicateTestCase              map[string]uint64
	duplicateTestSuite             map[string]uint64
	nonFiniteTestTime              map[string]uint64
	nonFiniteReleaseRefConfidence  map[string]uint64
	duplicateNaturalKey            map[string]uint64
	// syncRunRollupBumped intentionally does NOT live here -- see
	// syncRunRollupBumpedMetrics's doc comment (codex round 1, P1,
	// CHAOS-4586): it is a process-wide singleton, not a per-family field.
	jiraSearchPages                map[string]uint64
	chunkContinuation              map[string]uint64
	rateLimitEpisodeRestart        map[string]uint64
	unitDeferred                   map[string]uint64
	lookupUnavailable              map[string]uint64
	gitlabTestsWindowStartFallback map[string]uint64
	// jiraDevStatus counts CHAOS-4757's dev-status (GitHub-for-Jira panel)
	// fetches, by outcome -- see RecordJiraDevStatus.
	jiraDevStatus map[string]uint64
	// gitlabClosingMR counts CHAOS-8526's per-issue closed_by fetches, by outcome -- see RecordGitLabClosingMRFetch.
	gitlabClosingMR map[string]uint64
	// workItemDerivedLeftToDaily counts the work-items sync units that stored
	// raw rows and left every derived table to the daily job, by provider --
	// see RecordWorkItemDerivedTablesLeftToDailyJob.
	workItemDerivedLeftToDaily map[string]uint64
	// workItemsOutsideWindow counts the items a GitLab or Jira work-items unit
	// dropped because their updated time is outside its half-open window, by
	// provider (reason: outside_window).
	workItemsOutsideWindow map[string]uint64
	// githubIssueListStops counts the GitHub work-items issue lists that stopped
	// reading at the window end, by reason (always window_end).
	githubIssueListStops map[string]uint64
	// githubIssueListCaps counts the issue lists that ran out of their request cap (never truncated).
	githubIssueListCaps map[string]uint64
	// githubIssueListTies counts the same-second tie groups of more than one page of an issue list, by
	// reason (always same_second): the paging of such a group is by page number.
	githubIssueListTies map[string]uint64
	// preparedRetiredEffectsSkipped counts the effects of a prepared
	// work-items manifest that a recovering unit did not write because the
	// daily job now owns their table, by provider -- see
	// RecordPreparedRetiredWorkItemEffectsSkipped.
	preparedRetiredEffectsSkipped map[string]uint64
}

func NewMetrics() *Metrics {
	return &Metrics{
		requests:                       map[string]uint64{},
		budgetDenied:                   map[string]uint64{},
		budgetReleaseErrors:            map[string]uint64{},
		gatePenalizeErrors:             map[string]uint64{},
		inventoryPageCap:               map[string]uint64{},
		deepStop:                       map[string]uint64{},
		perRunTruncation:               map[string]uint64{},
		artifactSkipped:                map[string]uint64{},
		artifactReads:                  map[string]uint64{},
		openRunSkipped:                 map[string]uint64{},
		nonReportMembersSkipped:        map[string]uint64{},
		skippedArtifactCauseOverflow:   map[string]uint64{},
		snapshotDiscarded:              map[string]uint64{},
		resumeReanchor:                 map[string]uint64{},
		unitTerminalWithRows:           map[string]uint64{},
		incidentEntitlementRefused:     map[string]uint64{},
		budgetUnderestimate:            map[string]uint64{},
		allArtifactsUnreadable:         map[string]uint64{},
		workItemTeamAttributionWritten: map[string]uint64{},
		teamAttributionMembershipLayer: map[string]uint64{},
		ownershipChecked:               map[string]uint64{},
		projectsV2DegradedSnapshots:    map[string]uint64{},
		unitClaimed:                    map[string]uint64{},
		unitFailed:                     map[string]uint64{},
		treeWalkNearCeiling:            map[string]uint64{},
		cursorCutListDropped:           map[string]uint64{},
		reportRetractionLimited:        map[string]uint64{},
		cicdPartialSuccess:             map[string]uint64{},
		duplicateTestCase:              map[string]uint64{},
		duplicateTestSuite:             map[string]uint64{},
		nonFiniteTestTime:              map[string]uint64{},
		nonFiniteReleaseRefConfidence:  map[string]uint64{},
		duplicateNaturalKey:            map[string]uint64{},
		jiraSearchPages:                map[string]uint64{},
		chunkContinuation:              map[string]uint64{},
		rateLimitEpisodeRestart:        map[string]uint64{},
		gitlabTestsWindowStartFallback: map[string]uint64{},
		unitDeferred:                   map[string]uint64{},
		lookupUnavailable:              map[string]uint64{},
		jiraDevStatus:                  map[string]uint64{},
		gitlabClosingMR:                map[string]uint64{},
		workItemDerivedLeftToDaily:     map[string]uint64{},
		workItemsOutsideWindow:         map[string]uint64{},
		githubIssueListStops:           map[string]uint64{},
		githubIssueListCaps:            map[string]uint64{},
		githubIssueListTies:            map[string]uint64{},
		preparedRetiredEffectsSkipped:  map[string]uint64{},
	}
}

// metricDatasetVocabulary is the closed set of dataset labels, mirroring
// providersync's checked-in dataset capability registry. providerfoundation
// cannot import providersync (providersync imports it), so the list is
// duplicated here and a drift guard in providersync asserts every registered
// dataset is present -- a new dataset that silently reported as "other" would
// be a metric that quietly stops distinguishing the thing it exists to
// distinguish.
var metricDatasetVocabulary = map[string]struct{}{
	"repo-metadata": {}, "commits": {}, "commit-stats": {}, "files": {},
	"blame": {}, "prs": {}, "pr-reviews": {}, "pr-comments": {},
	"cicd": {}, "tests": {}, "deployments": {}, "security": {},
	"work-items": {}, "work-item-labels": {}, "work-item-projects": {},
	"work-item-history": {}, "work-item-comments": {},
	"incidents": {}, "feature-flags": {},
	"services": {}, "business-services": {}, "escalation-policies": {},
	"schedules": {}, "on-calls": {}, "users": {}, "teams": {},
	"incident-alerts": {}, "incident-log-entries": {}, "incident-notes": {},
}

// MetricDatasetLabel bounds the dataset label the same way metricProvider
// bounds the provider one: by ALLOWLIST, not by syntax. A syntactic bound
// still lets a faulty producer or a hostile tenant mint one series per
// distinct well-formed string, which is unbounded metric-map growth wearing a
// character-class disguise. Anything unregistered collapses to "other", so the
// series count is fixed by this file rather than by whatever reaches a claim.
func MetricDatasetLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricDatasetVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}
func metricProvider(value string) string {
	switch strings.ToLower(value) {
	case "github", "gitlab", "jira", "linear", "launchdarkly", "pagerduty":
		return strings.ToLower(value)
	default:
		return "other"
	}
}
func (m *Metrics) RecordRequest(provider string, class ErrorClass) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[metricProvider(provider)+":"+string(class)]++
}
func (m *Metrics) RecordBudgetDenied(provider string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.budgetDenied[metricProvider(provider)]++
}
func (m *Metrics) RecordBudgetReleaseError(provider string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.budgetReleaseErrors[metricProvider(provider)]++
}

// RecordGatePenalizeError counts a cooldown gate write that failed after a
// rate-limited auth step (path "auth") or response (path "response").
func (m *Metrics) RecordGatePenalizeError(provider, path string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if path != "auth" {
		path = "response"
	}
	m.gatePenalizeErrors[metricProvider(provider)+":"+path]++
}

// RecordInventoryPageCap counts one inventory phase that stopped at its
// cumulative page budget before the provider ran out of pages. Since
// CHAOS-4130 this is a SUCCESSFUL unit with lower-bound coverage rather than a
// cancellation, which means the log line it used to share with a failure is no
// longer enough on its own -- nothing else in the pipeline reports that a
// window was only partly walked.
func (m *Metrics) RecordInventoryPageCap(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inventoryPageCap[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// RecordDeepListingStop counts ONE deep listing (the GitHub tests/cicd late re-run relist: listing "runs" or "reports")
// that stopped at its page budget before its oldest runs (CHAOS-14520). This series is the only signal that it happened;
// it says nothing about the watermark, which finalization decides. An unknown listing collapses to "other".
func (m *Metrics) RecordDeepListingStop(provider, dataset, listing string) {
	if m == nil {
		return
	}
	if listing != "runs" && listing != "reports" {
		listing = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deepStop[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+":"+listing]++
}

// metricPerRunComponentVocabulary is the closed set of per-run truncation
// components, mirroring providersync's incomplete vocabulary. An unknown
// component collapses to "other" so a route cannot open an unbounded label
// dimension by inventing a component name (CHAOS-4142).
var metricPerRunComponentVocabulary = map[string]struct{}{
	"run_jobs": {}, "run_artifacts": {}, "run_reports": {},
}

// MetricPerRunComponentLabel bounds the per-run component label.
func MetricPerRunComponentLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricPerRunComponentVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// metricPerRunCauseVocabulary separates the two reasons a per-run truncation
// fires. They classify oppositely -- an item cap advances the watermark, a page
// budget withholds it -- so an operator must be able to tell them apart on the
// metric without reading route code (CHAOS-4142).
var metricPerRunCauseVocabulary = map[string]struct{}{
	"per_run_cap": {}, "per_run_page_budget": {},
	// aggregate_of_parts and aggregate_mismatch (CHAOS-13794): a report artifact dropped as the aggregate of its parts (advances),
	// and an aggregate whose outcomes disagree with its parts (kept, advances since CHAOS-14927).
	"aggregate_of_parts": {}, "aggregate_mismatch": {},
}

// MetricPerRunCauseLabel bounds the per-run cause label.
func MetricPerRunCauseLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricPerRunCauseVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordPerRunTruncation counts ONE workflow run committed with only the first
// cap-worth of its items, by bounded provider, dataset, and component.
//
// This is the per-run twin of RecordInventoryPageCap, and is deliberately a
// SEPARATE series rather than a new label on that one. An inventory page cap
// leaves part of the window unwalked and withholds the watermark; a per-run
// truncation walks the whole window and advances it. Folding them together
// would mix a coverage-stalling condition with a bounded, self-limiting one,
// so an alert could not tell "this source is going stale" from "this source
// has one enormous run in it" (CHAOS-4142).
func (m *Metrics) RecordPerRunTruncation(provider, dataset, component, cause string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.perRunTruncation[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricPerRunComponentLabel(component)+":"+MetricPerRunCauseLabel(cause)]++
}

// metricArtifactSkipReasonVocabulary is the closed set of reasons a single
// provider artifact was skipped while the rest of the inventory continued. An
// unknown reason collapses to "other" so a route cannot open an unbounded
// label dimension (CHAOS-4177).
var metricArtifactSkipReasonVocabulary = map[string]struct{}{
	"unreadable_archive":   {},
	"artifact_unavailable": {},
	// artifact_oversized (CHAOS-4315): a github tests/cicd artifact whose
	// download exceeded the route's size cap, skipped and counted like the
	// two reasons above instead of failing the unit closed.
	"artifact_oversized": {},
	// artifact_expired (CHAOS-13980): a report artifact GitHub lists as expired.
	"artifact_expired": {},
	// report_too_large: a gitlab test_report body over the route's size cap,
	// skipped and counted instead of failing the unit closed.
	"report_too_large": {},
	// report_member_dropped (CHAOS-14030): a gitlab job-artifact member over the compression-ratio guard or past the entry cap.
	"report_member_dropped": {},
}

// MetricArtifactSkipReasonLabel bounds the artifact skip reason label.
func MetricArtifactSkipReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricArtifactSkipReasonVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordArtifactSkipped counts ONE provider artifact that could not be read
// and was skipped, by bounded provider, dataset, and reason.
//
// This is deliberately a SEPARATE series from RecordPerRunTruncation rather
// than a new cause label on it. That series carries the per_run_cap cause,
// which is the one bounded, self-limiting condition allowed to ADVANCE the
// watermark: the walk saw the whole window and the boundary was positively
// observed. (Its other cause, per_run_page_budget, withholds for run_jobs and
// advances for run_artifacts, a fixed one-page listing -- the series is not
// uniformly advancing, which is precisely why its cause label matters.)
//
// A skipped artifact is different again: this series counts every skip
// regardless of whether that skip's cause advances or withholds the
// watermark (report_member's per-cause split lives in
// githubTestsWatermarkAdvancingPairs, providersync/github_tests_reports.go
// -- as of CHAOS-4394 all three whole-artifact causes advance; the doc
// comment there is the up-to-date statement of which pairs do). Folding this
// into a cause on the truncation series would still be wrong: that series is
// about RUNS truncated by a per-run cap, a different unit of measure than
// artifacts skipped, so an operator could no longer read either series
// cleanly (CHAOS-4177).
func (m *Metrics) RecordArtifactSkipped(provider, dataset, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.artifactSkipped[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricArtifactSkipReasonLabel(reason)]++
}

// RecordArtifactRead counts ONE provider artifact read attempt, by bounded
// provider and dataset. It is the denominator of dev_health_provider_artifact_skipped_total:
// every place that can record a skip records a read first (a skip is a read
// attempt that did not yield a report), so skipped <= reads per series and
// the ProviderArtifactSkipsSustained ratio is well defined. The label set is
// the closed {provider,dataset} one on purpose: no reason, no repository, no
// run (CHAOS-4240).
func (m *Metrics) RecordArtifactRead(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.artifactReads[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// metricOpenRunSkipReasonVocabulary is the closed set of reasons one open run's
// re-read by id failed and the run was skipped for the unit; an unknown reason
// collapses to "other".
var metricOpenRunSkipReasonVocabulary = map[string]struct{}{
	"gone": {}, "unprocessable": {}, "conflict": {}, "client_error": {},
	"invalid_payload": {}, "transient": {}, "jobs_not_found": {},
}

// MetricOpenRunSkipReasonLabel bounds the open-run skip reason label.
func MetricOpenRunSkipReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricOpenRunSkipReasonVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordOpenRunSkipped counts ONE stored open run whose re-read by id failed
// with a per-run error: the run is skipped for the unit and read again on a
// later unit. The run id is in the WARN line, never a label.
func (m *Metrics) RecordOpenRunSkipped(provider, dataset, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.openRunSkipped[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricOpenRunSkipReasonLabel(reason)]++
}

// RecordNonReportMembersSkipped counts archive members that are not test
// reports (CHAOS-13193), by bounded provider, dataset and extension class
// ("json" or "other"). Observability only: it is not an incomplete cause.
func (m *Metrics) RecordNonReportMembersSkipped(provider, dataset, class string, count int) {
	if m == nil || count <= 0 {
		return
	}
	if class != "json" {
		class = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nonReportMembersSkipped[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+":"+class] += uint64(count)
}

// metricSkippedArtifactCauseOverflowVocabulary bounds the cause label on
// RecordSkippedArtifactCauseOverflow to the five report_member causes
// SkippedArtifactCauseOverflow can name (see
// githubTestsChunkCursor.SkippedArtifactCauseOverflow in providersync) --
// metricArtifactSkipReasonVocabulary's three whole-artifact causes plus the
// two report-parse-time ones CHAOS-4592 added. Anything else, including the
// internal legacy sentinel, collapses to "other" rather than opening the
// label.
var metricSkippedArtifactCauseOverflowVocabulary = map[string]struct{}{
	"artifact_oversized": {}, "artifact_unavailable": {}, "unreadable_archive": {},
	"artifact_expired": {},
	"malformed":        {}, "unreadable": {}, "unsafe_doctype": {},
	// CHAOS-14030: report members the archive parse skips at the ratio guard and the entry cap.
	"compression_ratio": {}, "archive_entry_cap": {},
	// CHAOS-13794: the markers of a run's report artifacts skipped whole.
	"per_run_cap": {}, "aggregate_of_parts": {}, "aggregate_mismatch": {},
}

// MetricSkippedArtifactCauseOverflowLabel bounds the
// RecordSkippedArtifactCauseOverflow cause label the same way
// MetricArtifactSkipReasonLabel bounds its own.
func MetricSkippedArtifactCauseOverflowLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricSkippedArtifactCauseOverflowVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordSkippedArtifactCauseOverflow counts ONE completed unit whose bounded
// SkippedArtifacts sample dropped at least one marker for `cause` (codex
// review gate round 5, P3): SkippedArtifactCauseOverflow was durable and
// logged (skipped_sample_cause_overflow) since round 2, but had no bounded
// metric of its own -- an operator could only see it via
// RecordCicdPartialSuccess's single reason label, which names ONE dominant
// cause for the whole unit and cannot distinguish a unit with 9 malformed
// skips (sample overflowed) from one with a single malformed skip (sample
// has room). Called once per overflowed cause, not once per dropped record:
// this is "is the sample for this cause truncated", a presence signal for
// operator triage, not a count -- githubTestsChunkCursor.SkippedArtifactCauseCount
// (providersync) is the exact per-cause count when one is needed instead.
func (m *Metrics) RecordSkippedArtifactCauseOverflow(provider, dataset, cause string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.skippedArtifactCauseOverflow[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricSkippedArtifactCauseOverflowLabel(cause)]++
}

// metricCicdPartialSuccessReasonVocabulary bounds the reason label on
// RecordCicdPartialSuccess to the causes that can advance the
// watermark (see githubTestsWatermarkAdvancingPairs; per_run_page_budget is the
// run_artifacts one), plus "mixed" for a unit
// whose incomplete observations span more than one distinct cause. Anything
// else -- including an as-yet-unregistered cause -- collapses to "other"
// rather than opening the label.
var metricCicdPartialSuccessReasonVocabulary = map[string]struct{}{
	"artifact_oversized":   {},
	"artifact_expired":     {},
	"artifact_unavailable": {},
	"unreadable_archive":   {},
	// malformed/unreadable (CHAOS-4592): report-parse-time causes that now
	// advance the watermark alongside the three whole-artifact causes above --
	// see githubTestsWatermarkAdvancingPairs.
	"malformed":           {},
	"unreadable":          {},
	"unsafe_doctype":      {},
	"compression_ratio":   {},
	"archive_entry_cap":   {},
	"per_run_cap":         {},
	"aggregate_of_parts":  {},
	"aggregate_mismatch":  {},
	"per_run_page_budget": {},
	// late_rerun_runs and late_rerun_reports advance the watermark on these causes.
	"listing_saturated":     {},
	"page_budget_exhausted": {},
	"mixed":                 {},
}

// MetricCicdPartialSuccessReasonLabel bounds the RecordCicdPartialSuccess
// reason label the same way MetricArtifactSkipReasonLabel bounds its own.
func MetricCicdPartialSuccessReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricCicdPartialSuccessReasonVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordCicdPartialSuccess counts ONE completed cicd/tests unit that
// advanced its watermark despite carrying non-empty incomplete evidence
// (CHAOS-4394): a real partial success, not a stall, because every
// contributing cause is on githubTestsWatermarkAdvancingPairs and its
// artifacts are durably recorded (GitHubTestsSkippedArtifact) for a targeted
// backfill. This is a UNIT-level signal, distinct from RecordArtifactSkipped
// (which counts per-artifact) and RecordPerRunTruncation (which counts
// per-run).
//
// repo is deliberately NOT a label here, unlike the ticket's original ask --
// codex review round 1 caught that a synced repository, unlike provider or
// dataset, is not drawn from a fixed, small vocabulary this process can
// enumerate up front: a long-lived worker accumulates one series per
// repository ever added AND renamed over its lifetime, with nothing to ever
// evict a stale one, which is exactly the unbounded-map-growth failure
// MetricDatasetLabel/metricProvider/MetricArtifactSkipReasonLabel's ALLOWLIST
// bounding exists to prevent (see MetricDatasetLabel's doc comment). This
// matches the existing house rule for run id / artifact id -- provider-
// supplied and unbounded, so it belongs in the caller's structured log line,
// never in a durable metric label (see RecordPerRunTruncation and
// recordGitHubTestsSkippedArtifact). The caller logs repo alongside this
// call for per-repo triage; this counter answers "how much, by reason", not
// "which repo".
func (m *Metrics) RecordCicdPartialSuccess(reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cicdPartialSuccess[MetricCicdPartialSuccessReasonLabel(reason)]++
}

// RecordDuplicateTestCase counts within-suite test-case natural-key
// collisions the cicd/tests route disambiguated with an ordinal suffix
// instead of rejecting the whole batch (CHAOS-4392: two <testcase> elements
// with the identical name inside one suite/artifact hashed to the same
// case_id and WriteEffect's recordGitHubTestsKey rejected the batch with the
// bare ErrInvalidConfiguration River burned all 5 attempts on).
//
// repo is deliberately NOT a label here, matching RecordCicdPartialSuccess's
// house rule directly above (settled by a codex review on that ticket,
// CHAOS-4394): a synced repository is not drawn from a fixed, small
// vocabulary this process can enumerate up front, so it belongs in the
// caller's structured log line, not a durable metric label. This counter
// answers "how much, by provider/dataset", not "which repo" -- find the repo
// in the slog line the caller emits alongside this call.
func (m *Metrics) RecordDuplicateTestCase(provider, dataset string, count int) {
	if m == nil || count <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.duplicateTestCase[metricProvider(provider)+":"+MetricDatasetLabel(dataset)] += uint64(count)
}

// RecordDuplicateTestSuite counts sibling suite-OBJECT natural-key
// collisions the cicd/tests route disambiguated with an ordinal suffix
// instead of rejecting the whole batch (CHAOS-4508: two <testsuite> elements
// sharing the same name in one artifact/report hashed to the same suite_id,
// so their first same-named case also collided on case_id and
// recordGitHubTestsKey rejected the batch with ErrDuplicateNaturalKey).
//
// repo is deliberately NOT a label here, matching RecordDuplicateTestCase's
// house rule directly above -- find the repo in the caller's structured log
// line, not this counter's labels.
func (m *Metrics) RecordDuplicateTestSuite(provider, dataset string, count int) {
	if m == nil || count <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.duplicateTestSuite[metricProvider(provider)+":"+MetricDatasetLabel(dataset)] += uint64(count)
}

// RecordNonFiniteTestTime counts cicd/tests suite or case times (NaN, an infinity, or a value past float64 range) the
// route stored as NULL instead of failing the unit (CHAOS-13888). Counted for GitHub (JUnit time) and GitLab (native
// test_report). repo is deliberately NOT a label, like RecordDuplicateTestCase; the caller's log line names it.
func (m *Metrics) RecordNonFiniteTestTime(provider, dataset string, count int) {
	if m == nil || count <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nonFiniteTestTime[metricProvider(provider)+":"+MetricDatasetLabel(dataset)] += uint64(count)
}

// RecordNonFiniteReleaseRefConfidence counts deployments rows whose explicit release_ref_confidence was NaN, an infinity
// or past float64 range; the route stores its unreadable-value rule instead of failing the unit (CHAOS-13897). repo is
// deliberately NOT a label; the caller's log line names it.
func (m *Metrics) RecordNonFiniteReleaseRefConfidence(provider, dataset string, count int) {
	if m == nil || count <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nonFiniteReleaseRefConfidence[metricProvider(provider)+":"+MetricDatasetLabel(dataset)] += uint64(count)
}

// metricDuplicateNaturalKeyTableVocabulary is the closed set of cicd/tests
// ClickHouse destinations a recordGitHubTestsKey rejection can name (CHAOS-4557).
// Bounded because it becomes a Prometheus label; an unrecognized table
// collapses to "other" rather than opening the label's cardinality to
// whatever a future call site happens to pass.
var metricDuplicateNaturalKeyTableVocabulary = map[string]struct{}{
	"ci_pipeline_runs": {}, "ci_job_runs": {}, "ci_acceptance_checks": {},
	"test_suite_results": {}, "test_case_results": {}, "coverage_snapshots": {},
	"testops_run_report_completeness": {},
}

// MetricDuplicateNaturalKeyTableLabel bounds a duplicate_natural_key
// destination table name to the closed vocabulary above.
func MetricDuplicateNaturalKeyTableLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricDuplicateNaturalKeyTableVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordDuplicateNaturalKeyCollision counts one cicd/tests effect batch
// REJECTED outright by recordGitHubTestsKey with ErrDuplicateNaturalKey --
// distinct from RecordDuplicateTestCase/RecordDuplicateTestSuite above, which
// count collisions the producer successfully disambiguated before the batch
// ever reached WriteEffect. This counter is the operational signal for "a
// collision recordGitHubTestsKey still had to refuse the whole batch over"
// (CHAOS-4557), labeled by the destination table so an operator can tell
// test_case_results from ci_job_runs etc. without reading a log line that may
// no longer exist.
//
// repo is deliberately NOT a label here, matching RecordDuplicateTestCase's
// house rule -- find the repo in the persisted natural-key detail
// (DuplicateNaturalKeyDetailFrom) or the structured log line, not this
// counter's labels.
func (m *Metrics) RecordDuplicateNaturalKeyCollision(provider, dataset, table string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := metricProvider(provider) + ":" + MetricDatasetLabel(dataset) + ":" + MetricDuplicateNaturalKeyTableLabel(table)
	m.duplicateNaturalKey[key]++
}

// metricSnapshotDiscardReasonVocabulary is the closed set of reasons a prepared
// route snapshot may be discarded. Bounded because it becomes a Prometheus
// label; an unknown reason collapses to "other" rather than opening the
// dimension.
var metricSnapshotDiscardReasonVocabulary = map[string]struct{}{
	"manifest_mismatch": {}, "manifest_mismatch_unreplayable": {},
	"manifest_mismatch_partially_committed": {}, "manifest_mismatch_write_landed": {},
	"manifest_mismatch_readback_failed": {}, "manifest_mismatch_readback_unavailable": {},
}

// MetricSnapshotDiscardReasonLabel bounds a discard reason.
func MetricSnapshotDiscardReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricSnapshotDiscardReasonVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordPreparedSnapshotDiscarded counts one persisted prepared-route snapshot
// that could not be used and was thrown away.
//
// It exists because the alternative to discarding is a unit that retries the
// same unusable document forever -- stuck, and silent, because nothing else in
// the pipeline reports "recovery keeps refusing the same snapshot". A discard
// is the safe outcome, but it is not a free one: the route re-runs from the
// claim, so the provider is fetched again. A rate that is anything but a brief
// spike after a deploy means something is wrong with the manifest contract.
//
// Only `manifest_mismatch` is a discard: the expected, self-healing case of a
// document written before a destination was added, thrown away and replayed.
// Every other reason is a refusal on the same staleness -- the unit stops
// rather than replays, and needs a person: `manifest_mismatch_unreplayable`
// (a recovery-BLOCKED effect cannot be safely redone),
// `manifest_mismatch_partially_committed` (an effect committed),
// `manifest_mismatch_write_landed` (a writing effect's rows read back present),
// `manifest_mismatch_readback_failed` and
// `manifest_mismatch_readback_unavailable` (a writing effect could not be read
// back, which is never taken as absent).
func (m *Metrics) RecordPreparedSnapshotDiscarded(provider, dataset, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snapshotDiscarded[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricSnapshotDiscardReasonLabel(reason)]++
}

// metricResumePhaseVocabulary is the closed set of paginated phases whose
// resume cursor can find its listing moved: github runs/artifacts, gitlab
// pipelines/reports (CHAOS-14374). An unknown phase collapses to "other" so a
// route cannot open an unbounded label dimension (CHAOS-4177).
var metricResumePhaseVocabulary = map[string]struct{}{
	"runs": {}, "artifacts": {}, "pipelines": {}, "reports": {},
}

// MetricResumePhaseLabel bounds the resume phase label.
func MetricResumePhaseLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricResumePhaseVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordResumeReanchor counts ONE re-fetched page whose contents had moved
// past the index a resume cursor recorded against it, so the walk restarted at
// the top of that page.
//
// This is the deploy-verification signal for CHAOS-4177: the same event used
// to surface as a checkpoint conflict that cost the unit one of five attempts.
// After the fix, a deploy should show re-anchors here and no conflicts. A
// steadily rising count on one provider/dataset means pages are shifting
// faster than the walk consumes them, which is the argument for moving that
// route to a stable-identity cursor.
func (m *Metrics) RecordResumeReanchor(provider, dataset, phase string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.resumeReanchor[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricResumePhaseLabel(phase)]++
}

// RecordUnitTerminalWithRows counts a provider unit that was terminalized
// while it already held committed rows. That combination is the signature
// CHAOS-4130 ran on undetected for days: a unit destroyed mid-stream is
// throwing away cursor position for work it had already paid for, and no
// healthy route does it. Any non-zero rate here deserves an operator.
// metricIncidentEntitlementSeamVocabulary is the closed set of execution
// seams at which a canonical-incident entitlement re-check can refuse a unit:
// before provider fetch, and at the ClickHouse write boundary.
var metricIncidentEntitlementSeamVocabulary = map[string]struct{}{
	"collect": {}, "write": {},
}

// MetricIncidentEntitlementSeamLabel bounds the entitlement seam label.
func MetricIncidentEntitlementSeamLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricIncidentEntitlementSeamVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordIncidentEntitlementRefused counts ONE unit refused by the
// execution-time canonical-incident entitlement re-check, by bounded provider,
// dataset and seam. One series carries every gated provider (Jira incidents
// and the PagerDuty datasets) -- the provider label is what distinguishes
// them, so a second provider must never mint a second series (CHAOS-4219).
func (m *Metrics) RecordIncidentEntitlementRefused(provider, dataset, seam string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.incidentEntitlementRefused[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricIncidentEntitlementSeamLabel(seam)]++
}

// metricBudgetDimensionVocabulary is the closed set of budget dimensions a
// provider request is accounted to.
var metricBudgetDimensionVocabulary = map[string]struct{}{
	"rest_core": {}, "graphql_cost": {}, "search": {}, "contents_blob": {}, "secondary_abuse_risk": {},
}

// MetricBudgetDimensionLabel bounds the budget dimension label.
func MetricBudgetDimensionLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricBudgetDimensionVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordBudgetUnderestimate counts one finished provider unit whose requests in
// a request-count dimension exceeded the estimate it was admitted on, by
// bounded provider, dataset and dimension. A steady count on one dataset says
// its estimator undercounts and its admission lets too much through.
func (m *Metrics) RecordBudgetUnderestimate(provider, dataset, dimension string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.budgetUnderestimate[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricBudgetDimensionLabel(dimension)]++
}

func (m *Metrics) RecordUnitTerminalWithRows(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unitTerminalWithRows[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// RecordUnitClaimed counts one provider unit successfully claimed for
// execution, by bounded provider and dataset (CHAOS-4078). This is the
// planned-work half of the planned/failed pair the CHAOS-4125 incident found
// missing: pr-reviews/pr-comments/tests planned zero units for 36+ hours with
// no counter anywhere that would have shown a flat line instead of the
// "0 successes" durable-row-only signal an operator had to query for by
// hand. Every claim corresponds to exactly one persisted, previously-planned
// sync_run_units row; this does not double count retries as new plans.
func (m *Metrics) RecordUnitClaimed(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unitClaimed[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// RecordChunkContinuation counts one chunked-route continuation: a unit that
// committed as many chunks as its policy allows in one attempt and snoozed to
// resume from its durable checkpoint (CHAOS-4592), by bounded provider and
// dataset. This is the ONE shared seam every chunked route's continuation
// passes through (internal/jobs/providerunit/providerunit.go, at the
// DeferChunkContinuation call), so it counts github and gitlab tests/cicd
// alike without route-specific wiring.
//
// This is deliberately a durable, monotonic PROCESS counter, not the same
// number as river_job.metadata->>'snoozes' on any one job row: a job that
// dies and is re-dispatched starts a new row with its own snoozes count, but
// every one of its continuations still increments this counter, so an
// operator comparing "how many continuations has this unit's work needed
// overall" against a single job row's snooze count (which resets on
// re-dispatch) is answering two different questions on purpose -- see the
// CHAOS-4592 investigation note on river_job.attempt vs metadata.snoozes for
// why the two must not be conflated.
func (m *Metrics) RecordChunkContinuation(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.chunkContinuation[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// RecordRateLimitEpisodeRestart counts one rate-limit episode restarted because
// the unit's chunk checkpoint moved since its last rate-limit deferral
// (CHAOS-14252), by bounded provider and dataset.
func (m *Metrics) RecordRateLimitEpisodeRestart(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rateLimitEpisodeRestart[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// RecordGitLabTestsWindowStartFallback counts one GitLab tests/cicd walk whose
// window start fell back to our clock because the project read carried no
// usable Date header (CHAOS-14383), by bounded dataset.
func (m *Metrics) RecordGitLabTestsWindowStartFallback(dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gitlabTestsWindowStartFallback[metricProvider("gitlab")+":"+MetricDatasetLabel(dataset)]++
}

// metricUnitDeferralReasonVocabulary is the closed set of reasons a provider
// unit attempt ended in an attempt-neutral deferral (a River snooze). The five
// producers are internal/jobs/providerunit/providerunit.go's chunk-continuation,
// progress-refund, rate-limit, gateway-burst and budget-contention branches. Anything else
// collapses to "other" so a caller cannot open an unbounded label dimension
// (CHAOS-7434).
var metricUnitDeferralReasonVocabulary = map[string]struct{}{
	"budget_contention": {}, "rate_limited": {}, "chunk_continuation": {}, "progress_refund": {}, "gateway_burst": {},
}

// MetricUnitDeferralReasonLabel bounds the deferral reason label.
func MetricUnitDeferralReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricUnitDeferralReasonVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

var metricLookupUnavailableReasonVocabulary = map[string]struct{}{
	"forbidden": {}, "bad_request": {}, "other_4xx": {},
}

// MetricLookupUnavailableReasonLabel bounds the reason label by allowlist.
func MetricLookupUnavailableReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricLookupUnavailableReasonVocabulary[lowered]; !known {
		return "other_4xx"
	}
	return lowered
}

// RecordLookupUnavailable counts one core lookup whose 4xx answer was served as
// an empty source without being a documented absence: a permission 403
// (forbidden), a 400 or 422 (bad_request), or another 4xx (other_4xx).
func (m *Metrics) RecordLookupUnavailable(provider, dataset, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lookupUnavailable[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricLookupUnavailableReasonLabel(reason)]++
}

// RecordUnitDeferred counts one provider-unit attempt that ended in an
// attempt-neutral deferral, by bounded provider, dataset and reason
// (CHAOS-7434). A heavy `files` unit that cannot get the heavy request budget
// ends every attempt this way and snoozes 1-2 s; before this counter that loop
// was visible only as river_job.metadata->>'snoozes' on a job row. The cost
// class is a function of (provider, dataset) in providersync's capability
// table, so it is not a separate label.
func (m *Metrics) RecordUnitDeferred(provider, dataset, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unitDeferred[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricUnitDeferralReasonLabel(reason)]++
}

// metricUnitFailureReasonVocabulary is the closed set of durable
// sync_run_units failure categories (CHAOS-4078). This is exactly the set of
// literal category strings internal/jobs/providerunit/providerunit.go's four
// handler.Repository.Fail(...) call sites can pass -- the only production
// caller of PostgresRepository.Fail for provider-sync units --
// cross-referenced against every exported *Category constant in that
// package: deterministicTerminalCategory's five ErrIs branches plus its
// ErrorAuthentication/ErrorNotFound switch, exhaustedFailureCategory's two
// return values, and the route-reconciliation and rate-limit-episode-
// exhaustion call sites. An unrecognized category collapses to "other"
// rather than opening the label dimension to a hostile or buggy producer.
//
// Two callers still bypass PostgresRepository.Fail with direct SQL
// (internal/syncdispatchruntime/dispatch_denial.go's "dispatch_denied",
// internal/syncreconciler/unreclaimable_sweep.go's "feature_disabled" /
// "terminal_river_delivery" reconciliation sweep) and so never reach this
// counter regardless of vocabulary -- tracked as a follow-up, not silently
// included here as if they were covered.
var metricUnitFailureReasonVocabulary = map[string]struct{}{
	"provider_dataset_unavailable":    {},
	"pagination_incomplete":           {},
	"github_tests_artifact_oversized": {},
	"all_artifacts_unreadable":        {},
	"feature_disabled":                {},
	"auth":                            {},
	"not_found":                       {},
	"repository_identity_ambiguous":   {},
	"effect_recovery_ambiguous":       {},
	"route_reconciliation_required":   {},
	"rate_limit":                      {},
	"provider_unit_exhausted":         {},
	"github_files_inventory_failed":   {},
	// duplicate_natural_key (CHAOS-4557): deterministicTerminalCategory's
	// ErrDuplicateNaturalKey branch (providerunit.go) has existed since
	// CHAOS-4392, but this vocabulary was never cross-referenced against it,
	// so every duplicate_natural_key termination silently collapsed to
	// "other" on dev_health_provider_unit_failed_total -- discovered by
	// TestPostgresRepositoryFailWithDuplicateKeyDetailPersistsStructuredKey
	// while building the CHAOS-4557 structured-detail fix.
	"duplicate_natural_key": {},
	// previous_release_snapshot (CHAOS-8790): a prepared snapshot stored by
	// the previous release, replayed by this one.
	"previous_release_snapshot": {},
	// CHAOS-8797: first-attempt terminal categories.
	"response_too_large": {},
	"result_too_large":   {},
	"time_limit":         {},
	// CHAOS-8829: a GitHub tree walk a ceiling stopped, or a truncated directory.
	"tree_walk_limit": {},
	// A chunk checkpoint that disagrees with the persisted chunks.
	"checkpoint_conflict": {},
	// A chunk payload Postgres refuses (22P05).
	"checkpoint_data_error": {},
	// A provider call the dial-time egress guard refused (a stored URL that is not public).
	"egress_refused": {},
	// A work-items unit whose window is malformed.
	"unit_window_invalid": {},
}

// MetricUnitFailureReasonLabel bounds a unit failure category label.
func MetricUnitFailureReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricUnitFailureReasonVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordUnitFailed counts one provider unit that terminalized as FAILED, by
// bounded provider, dataset, and reason (CHAOS-4078). This is the counter
// CHAOS-4125's own forensics comment asked for: a dataset stuck at 100%
// failure with zero successes is exactly the "zero-success-per-dataset over
// N hours" shape CHAOS-4124 wants alertable, and prior to this the only way
// to see it was a hand-run SQL query against sync_run_units.error.
func (m *Metrics) RecordUnitFailed(provider, dataset, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unitFailed[metricProvider(provider)+":"+MetricDatasetLabel(dataset)+
		":"+MetricUnitFailureReasonLabel(reason)]++
}

// metricTreeWalkLimitVocabulary bounds the limit label of the near-ceiling
// counter (CHAOS-8829): the ceilings of a GitHub tree walk.
var metricTreeWalkLimitVocabulary = map[string]struct{}{
	"depth": {}, "dirs": {}, "entries": {}, "time": {},
}

// RecordTreeWalkNearCeiling counts ONE GitHub tree walk that passed half of a
// ceiling (CHAOS-8829), by the ceiling's bounded name. It fires once per walk
// and ceiling, so a repository growing toward a ceiling shows as a rising
// series long before a walk is stopped.
func (m *Metrics) RecordTreeWalkNearCeiling(limit string) {
	if m == nil {
		return
	}
	limit = strings.ToLower(strings.TrimSpace(limit))
	if _, known := metricTreeWalkLimitVocabulary[limit]; !known {
		limit = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.treeWalkNearCeiling[limit]++
}

// RecordCursorCutListDropped counts ONE chunk cursor emission that dropped a cut list to stay under the cursor byte budget
// (CHAOS-14315), by the dropped list: "active" or "carried". The cut lists only dedup reads of a peeled range, so a drop
// costs a repeated read, never a failed chunk.
func (m *Metrics) RecordCursorCutListDropped(list string) {
	if m == nil {
		return
	}
	if list != "active" && list != "carried" {
		list = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cursorCutListDropped[list]++
}

// RecordReportRetractionLimited counts ONE run whose dropped reports' retraction rows did not all fit the run's batch
// (CHAOS-14259, CHAOS-14555), by the fallback taken: "legacy_case_rows_skipped" writes the case rows without those at the pre-slot
// keys (an old reader after a rollback still sees a stale pre-slot copy of a case); "suite_rows_only" writes the suite rows
// without the case rows (an old reader after a rollback still sees the slot's stale cases); "one_row_per_slot" retires each
// dropped report's slot with minimal rows in chunks of their own (an old reader after a rollback still counts the slot's other
// stale suites and cases); "legacy_ids_capped" retires it with one minimal row listing the first suite's legacy ids only (the
// new readers still count a pre-slot copy of its other suites). All retire the slots in the same walk. An unknown reason
// collapses to "other".
func (m *Metrics) RecordReportRetractionLimited(provider, reason string) {
	if m == nil {
		return
	}
	switch reason {
	case "legacy_case_rows_skipped", "suite_rows_only", "one_row_per_slot", "legacy_ids_capped":
	default:
		reason = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reportRetractionLimited[metricProvider(provider)+":"+reason]++
}

// RecordAllArtifactsUnreadable counts ONE provider unit that failed because
// every cicd/tests artifact it observed was unreadable (CHAOS-4185). The
// condition terminalizes on its first attempt (deterministicTerminalCategory
// maps its sentinel to a durable category), so this fires exactly once per
// affected unit rather than once per retry.
func (m *Metrics) RecordAllArtifactsUnreadable(provider, dataset string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.allArtifactsUnreadable[metricProvider(provider)+":"+MetricDatasetLabel(dataset)]++
}

// metricSyncRunRollupBumpedOutcomeVocabulary is the closed set of outcome
// labels RecordSyncRunRollupBumped accepts: which terminal STAMP triggered
// the bump (CHAOS-4559). Every syncdispatchruntime denial/exhaustion path
// (CHAOS-4586) only ever writes a failed stamp, so outcome is always
// "failed" for those -- see metricSyncRunRollupBumpedPathVocabulary for the
// dimension that actually distinguishes them.
var metricSyncRunRollupBumpedOutcomeVocabulary = map[string]bool{
	"success": true,
	"failed":  true,
	// A terminal unit write whose COMMIT only a read-back confirmed: the bump
	// happened, its counts were not re-read (providersync).
	"ambiguous_commit": true,
}

// metricSyncRunRollupBumpedPathVocabulary is the closed set of path labels:
// which code path made the write. "provider_unit" is providersync's
// original per-unit success/failure commit (CHAOS-4559); the other six are
// syncdispatchruntime's denial/exhaustion paths (CHAOS-4586, "feature_disabled"
// added in codex round 10 once terminalizeFeatureDisabledRun was found to
// need the same lock-protected recompute every other path here already
// has) -- see syncdispatchruntime's rollupBumpPathVocabulary, which must
// list exactly those six. dev-health-reconciler's own two paths
// (unreclaimable_sweep/lease_repair) render under the SAME metric name from
// a separate counter in internal/syncreconciler -- see that package's
// rollupBumpCounts -- so they are deliberately NOT in this vocabulary; it
// bounds only what THIS binary (dev-health-worker) emits.
var metricSyncRunRollupBumpedPathVocabulary = map[string]bool{
	"provider_unit":              true,
	"denied":                     true,
	"unroutable":                 true,
	"invalid_claim":              true,
	"budget_exhausted":           true,
	"reference_discovery_failed": true,
	"feature_disabled":           true,
}

// syncRunRollupBumpedMetrics is a PROCESS-WIDE singleton, deliberately NOT a
// field on Metrics (codex round 1, P1, CHAOS-4586): every OTHER counter on
// Metrics is scoped to one constructed family (one instance per
// buildProviderSyncWorker call, one per buildSyncCoordinatorWorker call),
// and a dev-health-worker process can run BOTH families at once. If this
// counter lived on Metrics too, each family's instance would independently
// emit its own HELP/TYPE declaration for dev_health_sync_run_rollup_bumped_total
// -- a metric name may carry only ONE such declaration per scrape, and most
// Prometheus parsers (including
// Prometheus's own) hard-fail the WHOLE scrape on a second one, not just
// that series. A single process-wide instance, registered exactly once
// (see internal/workerservice's health-registry setup), is what
// internal/synccoverage's ScopeIntentMetrics/FoldedKeyResolutionMetrics
// already do for exactly this reason -- this follows that precedent rather
// than inventing a second pattern.
var syncRunRollupBumpedMetrics = newSyncRunRollupBumpedMetrics()

type syncRunRollupBumpedMetricsType struct {
	mu     sync.Mutex
	counts map[string]uint64
}

func newSyncRunRollupBumpedMetrics() *syncRunRollupBumpedMetricsType {
	return &syncRunRollupBumpedMetricsType{counts: map[string]uint64{}}
}

// SyncRunRollupBumpedMetricsSource returns the process-wide singleton as a
// health.MetricsSource-shaped value (WritePrometheus(io.Writer) error is
// satisfied structurally, so this package does not need to import
// internal/platform/health) -- register it ONCE per process, unconditionally,
// the same way internal/synccoverage.ScopeIntentMetricsSource() is registered
// regardless of which queues a worker selected.
func SyncRunRollupBumpedMetricsSource() *syncRunRollupBumpedMetricsType {
	return syncRunRollupBumpedMetrics
}

func (m *syncRunRollupBumpedMetricsType) record(outcome, path string) {
	if m == nil {
		return
	}
	loweredOutcome := strings.ToLower(strings.TrimSpace(outcome))
	if !metricSyncRunRollupBumpedOutcomeVocabulary[loweredOutcome] {
		loweredOutcome = "other"
	}
	loweredPath := strings.ToLower(strings.TrimSpace(path))
	if !metricSyncRunRollupBumpedPathVocabulary[loweredPath] {
		loweredPath = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counts[loweredOutcome+":"+loweredPath]++
}

// WritePrometheus implements health.MetricsSource.
func (m *syncRunRollupBumpedMetricsType) WritePrometheus(writer io.Writer) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	snapshot := make(map[string]uint64, len(m.counts))
	for key, value := range m.counts {
		snapshot[key] = value
	}
	m.mu.Unlock()
	return writeTwoLabelCounter(
		writer, "dev_health_sync_run_rollup_bumped_total",
		"sync_runs.completed_units/failed_units live recomputes on a per-unit terminal commit, by which outcome triggered it and which code path made the write (CHAOS-4559, CHAOS-4586). The same metric name is also emitted by dev-health-reconciler's own two paths (unreclaimable_sweep, lease_repair) from a separate counter -- see internal/syncreconciler.",
		"outcome", "path", snapshot,
	)
}

// RecordSyncRunRollupBumped counts one sync_runs.completed_units/failed_units
// live recompute (CHAOS-4559), by outcome (which terminal stamp) and path
// (which code path made the write, CHAOS-4586). Before this, those columns
// were written only at run finalization, so a run mid-dispatch read 0/0 no
// matter how many of its units had already finished; a flat line here on an
// org with sync activity is the same "measurement never happened" shape
// RecordUnitClaimed exists to catch for claims.
//
// A METHOD on Metrics (not a bare package function) so every existing
// call site (providersync's recordSyncRunRollupBump,
// syncdispatchruntime's flushRollupBumpTally, both typed against
// *providerfoundation.Metrics) keeps compiling unchanged -- but it
// delegates to the process-wide singleton above, so it is safe to call on
// ANY *Metrics instance, including one that is never itself registered
// with a health.Registry (see buildSyncCoordinatorWorker).
func (m *Metrics) RecordSyncRunRollupBumped(outcome, path string) {
	if m == nil {
		return
	}
	syncRunRollupBumpedMetrics.record(outcome, path)
}

// metricJiraSearchPageOutcomeVocabulary is the closed set of outcomes for one
// Jira /rest/api/3/search/jql cursor-paging walk (CHAOS-4585). Atlassian
// retired GET /rest/api/3/search (410 Gone) with no runtime signal beyond a
// generic "provider request failed" until CHAOS-4582 added Path/Body to
// ProviderError -- this counter is the CHAOS-4585 twin for the new endpoint's
// own failure modes, so a future regression (a cap hit, a malformed page) is
// visible on a dashboard rather than only in a log line an operator has to
// already be looking for.
var metricJiraSearchPageOutcomeVocabulary = map[string]struct{}{
	"succeeded": {}, "pagination_cap_exceeded": {}, "invalid_response": {}, "request_failed": {},
}

// MetricJiraSearchPageOutcomeLabel bounds the outcome label by allowlist, the
// same shape as MetricPerRunCauseLabel above.
func MetricJiraSearchPageOutcomeLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricJiraSearchPageOutcomeVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordJiraSearchPage counts one completed /rest/api/3/search/jql
// cursor-paging walk (one Collect-level search, which may itself have spanned
// several HTTP pages), by how it ended.
func (m *Metrics) RecordJiraSearchPage(outcome string) {
	if m == nil {
		return
	}
	label := MetricJiraSearchPageOutcomeLabel(outcome)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jiraSearchPages[label]++
}

// metricJiraDevStatusOutcomeVocabulary is the closed set of outcomes for one
// CHAOS-4757 dev-status (GitHub-for-Jira panel) fetch. "dev_status_unavailable"
// is the RULED clean no-op (chris via team-lead, 2026-09-01: a 400/404,
// meaning the org has no GitHub-for-Jira app configured for this issue) --
// distinct from "failed" (a genuine fetch error) so a dashboard can tell
// "nobody has this app installed" apart from "the endpoint is broken" at a
// glance. Named to match jiraDevStatusUnavailableCause (providersync)
// verbatim, per the ruling's exact wording.
//
// CHAOS-8526: the endpoint is asked once per SCM application type, so each type also has its own outcomes under the same
// metric, `<application type>_<outcome>` (github_synced, gitlab_empty, ...): "empty" is a 200 that carried no pull
// requests, so a wrong application-type value shows as a loud gitlab_empty / gitlab_dev_status_unavailable count instead
// of a silent zero beside a "synced" issue.
var metricJiraDevStatusOutcomeVocabulary = map[string]struct{}{
	"synced": {}, "dev_status_unavailable": {}, "failed": {}, "cap_skipped": {},
	"github_synced": {}, "github_empty": {}, "github_dev_status_unavailable": {}, "github_failed": {}, "github_cap_skipped": {},
	"gitlab_synced": {}, "gitlab_empty": {}, "gitlab_dev_status_unavailable": {}, "gitlab_failed": {}, "gitlab_cap_skipped": {},
}

// MetricJiraDevStatusOutcomeLabel bounds the outcome label by allowlist, the
// same shape as MetricJiraSearchPageOutcomeLabel.
func MetricJiraDevStatusOutcomeLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricJiraDevStatusOutcomeVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordJiraDevStatus counts one dev-status fetch attempt, by outcome:
// "synced" (rows extracted), "dev_status_unavailable" (400/404 no-op),
// "failed" (a genuine error), or "cap_skipped" (dev_status_max_requests
// reached before this issue was attempted).
func (m *Metrics) RecordJiraDevStatus(outcome string) {
	if m == nil {
		return
	}
	label := MetricJiraDevStatusOutcomeLabel(outcome)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jiraDevStatus[label]++
}

// metricGitLabClosingMROutcomeVocabulary: synced (answered), transient_failed (5xx, timeout, 429, network: the watermark
// is held and the next run asks again) and terminal_unavailable (404/403: the issue's closed_by is not readable with this
// credential; retrying cannot help, so the watermark advances and the issue is reported incomplete). Two more terminal
// reasons repeat on every run for the same issue and are handled the same way: terminal_page_cap (the answer exceeds the
// page cap) and terminal_undecodable (the answer does not decode).
var metricGitLabClosingMROutcomeVocabulary = map[string]struct{}{
	"synced": {}, "transient_failed": {}, "terminal_unavailable": {}, "terminal_page_cap": {}, "terminal_undecodable": {},
}

// RecordGitLabClosingMRFetch counts one issue's closed_by fetch (CHAOS-8526), by outcome.
func (m *Metrics) RecordGitLabClosingMRFetch(outcome string) {
	if m == nil {
		return
	}
	label := strings.ToLower(strings.TrimSpace(outcome))
	if _, known := metricGitLabClosingMROutcomeVocabulary[label]; !known {
		label = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gitlabClosingMR[label]++
}

// metricWorkItemProviderVocabulary is the closed set of providers that have a
// work-items sync unit.
var metricWorkItemProviderVocabulary = map[string]struct{}{
	"github": {}, "gitlab": {}, "jira": {}, "linear": {},
}

// RecordWorkItemDerivedTablesLeftToDailyJob counts one work-items sync unit
// that built its effects from raw rows only (CHAOS-8811). The derived tables
// of the days it touched are written by the daily job; a provider whose
// counter does not move while its units complete is still on a path that
// derives at sync time.
func (m *Metrics) RecordWorkItemDerivedTablesLeftToDailyJob(provider string) {
	if m == nil {
		return
	}
	label := strings.ToLower(strings.TrimSpace(provider))
	if _, known := metricWorkItemProviderVocabulary[label]; !known {
		label = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.workItemDerivedLeftToDaily[label]++
}

// RecordWorkItemOutsideWindow counts one item a work-items unit dropped because
// its updated time is outside the unit's half-open window [since, before): the
// fetch bound of the provider is wider than the window (GitLab's inclusive
// updated_before, Jira's date-only JQL bounds), and the adjacent window holds
// the item.
func (m *Metrics) RecordWorkItemOutsideWindow(provider string) {
	if m == nil {
		return
	}
	label := strings.ToLower(strings.TrimSpace(provider))
	if _, known := metricWorkItemProviderVocabulary[label]; !known {
		label = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.workItemsOutsideWindow[label]++
}

// RecordGitHubIssueListStopped counts one GitHub work-items issue list that
// stopped reading at the first issue updated at or after the window end. The
// list is ordered by update, oldest first, so every later issue is newer; the
// stop is the expected case of a bounded window.
func (m *Metrics) RecordGitHubIssueListStopped() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.githubIssueListStops["window_end"]++
}

// RecordGitHubIssueListCapExceeded counts one GitHub work-items issue list that
// ran out of its request cap before the end of the window. The unit fails
// closed (pagination cap), never with a truncated list.
func (m *Metrics) RecordGitHubIssueListCapExceeded() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.githubIssueListCaps["page_cap"]++
}

// RecordGitHubIssueListTiePaged counts one same-second group of more than one page of a GitHub work-items
// issue list. An expected path: it shows how often an edit during the read could shift an unseen issue.
func (m *Metrics) RecordGitHubIssueListTiePaged() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.githubIssueListTies["same_second"]++
}

// RecordPreparedRetiredWorkItemEffectsSkipped counts the effects of one
// prepared work-items manifest that a recovering unit completed without
// writing (CHAOS-8811). The manifest was stored by a binary whose sync unit
// still wrote the tables computed from stored work-item rows; the daily job
// is their one writer now, so the unit applies the raw effects of the
// manifest and skips these. The counter moves only for units that were in
// flight across that deploy: a rate that is anything but a brief spike after
// it means a producer still builds such effects.
func (m *Metrics) RecordPreparedRetiredWorkItemEffectsSkipped(provider string, effects int) {
	if m == nil || effects <= 0 {
		return
	}
	label := strings.ToLower(strings.TrimSpace(provider))
	if _, known := metricWorkItemProviderVocabulary[label]; !known {
		label = "other"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.preparedRetiredEffectsSkipped[label] += uint64(effects)
}

// metricWorkItemTeamAttributionSourceVocabulary is the closed set of
// CHAOS-4244 written-source labels for work_item_team_attributions. This is
// deliberately a COARSER vocabulary than the ClickHouse `source` enum
// (native_team/issue_project/project_ownership/repo_ownership/
// assignee_membership/linked_issue/author_membership/manual_fallback/
// unassigned): "author" and "assignee" are now separate stored sources
// (chris's 2026-08-24 precedence ruling gave the author its own rank 6,
// below linked_issue) rather than an evidence-prefix split of one shared
// rank, which is the dimension this series exists to make visible --
// chris's <=2% target and the reporter-membership rescue question both
// hinge on that split, not on the stored rank alone. native_team and
// manual_fallback collapse to "other" like every other bounded vocabulary
// in this file.
var metricWorkItemTeamAttributionSourceVocabulary = map[string]struct{}{
	"author": {}, "assignee": {}, "linked_issue": {}, "project": {},
	"repo": {}, "unassigned": {},
	// bot_author and ambiguous_membership are the two precision conditions
	// chris named for shipping author attribution (2026-08-23/24): a bot/App
	// author is excluded outright, and a reporter whose own membership
	// resolves to 2+ teams contributes nothing. Both are still "unassigned"
	// outcomes at the ClickHouse row level, but a distinct series label here
	// is what makes the residual READABLE -- the whole point of CHAOS-4150's
	// standing "make the misses loud" order.
	"bot_author": {}, "ambiguous_membership": {},
}

// MetricWorkItemTeamAttributionSourceLabel bounds the written-source label.
func MetricWorkItemTeamAttributionSourceLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricWorkItemTeamAttributionSourceVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordWorkItemTeamAttributionWritten counts ONE PRIMARY
// work_item_team_attributions row written, by bounded provider and written
// source (CHAOS-4244). source="unassigned" is the residual chris's <=2%
// target measures against -- this is the live series twin of the durable
// per-run tally in providersync's workItemDerivationObservations (which
// survives as the worker_job_runs record; this is the operator-facing
// scrape).
func (m *Metrics) RecordWorkItemTeamAttributionWritten(provider, source string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.workItemTeamAttributionWritten[metricProvider(provider)+":"+MetricWorkItemTeamAttributionSourceLabel(source)]++
}

// metricTeamAttributionMembershipLayerVocabulary bounds the layer label to a
// closed set, mirroring every other bounded vocabulary in this file.
var metricTeamAttributionMembershipLayerVocabulary = map[string]struct{}{
	"admin_override": {}, "provider_fallback": {},
}

// MetricTeamAttributionMembershipLayerLabel bounds the membership-layer
// telemetry label (chris/team-lead, 2026-08-26: "admin is an override, not
// a default -- it's the sync config mapping, but admin can override it in
// the panel"). An unrecognized value collapses to "other" rather than
// minting an unbounded series.
func MetricTeamAttributionMembershipLayerLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricTeamAttributionMembershipLayerVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordTeamAttributionMembershipLayer counts ONE winning
// assignee_membership/author_membership resolution by which layer resolved
// it -- admin_override (identities.team_ids ∪ teams.manual_members) or
// provider_fallback (team_memberships). Called from
// WriteGitHubWorkItemEffect, the actual metrics-capable write boundary --
// NOT from resolveMembership/resolve(), which stay pure. See
// githubWorkItemTeamAttributionRow.Priority's doc comment for why the
// signal has to be carried that far instead of derived closer to
// resolve().
func (m *Metrics) RecordTeamAttributionMembershipLayer(layer string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.teamAttributionMembershipLayer[MetricTeamAttributionMembershipLayerLabel(layer)]++
}

// metricTeamAttributionOwnershipCheckedVocabulary bounds CHAOS-4320's
// repo-ownership-gate outcome label to a closed set, mirroring every other
// bounded vocabulary in this file. "owned" is the resolved team actually
// owning the repo (the gate let the candidate through); "repo_not_owned" is
// the repo having an ownership row that excludes the resolved team;
// "ownership_unknown" is the repo having no ownership row at all (R74:
// gate skipped, membership passes through, still counted so the pass-
// through stays visible); "ownership_gate_not_applied_issue" is an issue,
// which has no repository field of its own: the gate is not applied.
var metricTeamAttributionOwnershipCheckedVocabulary = map[string]struct{}{
	"owned": {}, "repo_not_owned": {}, "ownership_unknown": {}, "ownership_gate_not_applied_issue": {},
}

// MetricTeamAttributionOwnershipCheckedLabel bounds the ownership-checked
// telemetry label. An unrecognized value collapses to "other" rather than
// minting an unbounded series.
func MetricTeamAttributionOwnershipCheckedLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	if _, known := metricTeamAttributionOwnershipCheckedVocabulary[lowered]; !known {
		return "other"
	}
	return lowered
}

// RecordTeamAttributionOwnershipChecked counts ONE CHAOS-4320
// repo-ownership-gate outcome for a winning assignee_membership/
// author_membership resolution, or for an "unassigned" outcome the gate
// itself produced. Called from WriteGitHubWorkItemEffect, the actual
// metrics-capable write boundary -- NOT from teamOwnsSubjectRepo/Resolve(),
// which stay pure (same discipline as RecordTeamAttributionMembershipLayer
// above).
func (m *Metrics) RecordTeamAttributionOwnershipChecked(reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ownershipChecked[MetricTeamAttributionOwnershipCheckedLabel(reason)]++
}

// MetricProjectsV2DegradedReasonLabel bounds the provider response classes
// emitted by the GitHub Projects V2 collector. The vocabulary is closed so a
// provider payload cannot mint unbounded Prometheus series.
func MetricProjectsV2DegradedReasonLabel(value string) string {
	lowered := strings.ToLower(strings.TrimSpace(value))
	switch lowered {
	case "null_organization", "null_project", "structural_degradation", "unidentified_item":
		return lowered
	default:
		return "other"
	}
}

// RecordProjectsV2DegradedSnapshot counts one GitHub Projects V2 response that
// could not establish an authoritative board snapshot. The collector keeps
// other rows but withholds the family watermark until a complete response.
func (m *Metrics) RecordProjectsV2DegradedSnapshot(reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.projectsV2DegradedSnapshots[MetricProjectsV2DegradedReasonLabel(reason)]++
}

// writeProviderDatasetCounter renders one provider:dataset keyed counter
// family in stable key order.
func writeProviderDatasetCounter(
	writer io.Writer, name, help string, values map[string]uint64,
) error {
	if _, err := fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := strings.SplitN(key, ":", 2)
		if _, err := fmt.Fprintf(
			writer, "%s{provider=%q,dataset=%q} %d\n", name, parts[0], parts[1], values[key],
		); err != nil {
			return err
		}
	}
	return nil
}

// writeProviderDatasetComponentCounter is the four-label twin of
// writeProviderDatasetCounter. Every key is built from bounded vocabularies,
// so SplitN into exactly four parts is total.
func writeProviderDatasetComponentCounter(
	writer io.Writer, name, help string, values map[string]uint64,
) error {
	if _, err := fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := strings.SplitN(key, ":", 4)
		if len(parts) != 4 {
			continue
		}
		if _, err := fmt.Fprintf(
			writer, "%s{provider=%q,dataset=%q,component=%q,cause=%q} %d\n",
			name, parts[0], parts[1], parts[2], parts[3], values[key],
		); err != nil {
			return err
		}
	}
	return nil
}

// writeProviderDatasetReasonCounter is the three-label twin of
// writeProviderDatasetCounter. Every key is built from bounded vocabularies,
// so SplitN into exactly three parts is total.
func writeProviderDatasetReasonCounter(
	writer io.Writer, name, help, third string, values map[string]uint64,
) error {
	if _, err := fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := strings.SplitN(key, ":", 3)
		if len(parts) != 3 {
			continue
		}
		if _, err := fmt.Fprintf(
			writer, "%s{provider=%q,dataset=%q,%s=%q} %d\n",
			name, parts[0], parts[1], third, parts[2], values[key],
		); err != nil {
			return err
		}
	}
	return nil
}

func (m *Metrics) WritePrometheus(writer io.Writer) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := io.WriteString(writer,
		"# HELP dev_health_provider_requests_total Provider HTTP requests by bounded provider and error class.\n"+
			"# TYPE dev_health_provider_requests_total counter\n"); err != nil {
		return err
	}
	requestKeys := make([]string, 0, len(m.requests))
	for key := range m.requests {
		requestKeys = append(requestKeys, key)
	}
	sort.Strings(requestKeys)
	for _, key := range requestKeys {
		value := m.requests[key]
		parts := strings.SplitN(key, ":", 2)
		if _, err := fmt.Fprintf(writer, "dev_health_provider_requests_total{provider=%q,class=%q} %d\n", parts[0], parts[1], value); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(writer,
		"# HELP dev_health_provider_budget_denied_total Provider cost-budget denials by bounded provider.\n"+
			"# TYPE dev_health_provider_budget_denied_total counter\n"); err != nil {
		return err
	}
	providers := make([]string, 0, len(m.budgetDenied))
	for provider := range m.budgetDenied {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	for _, provider := range providers {
		value := m.budgetDenied[provider]
		if _, err := fmt.Fprintf(writer, "dev_health_provider_budget_denied_total{provider=%q} %d\n", provider, value); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(writer,
		"# HELP dev_health_provider_budget_release_errors_total Provider cost-budget reservation release failures by bounded provider.\n"+
			"# TYPE dev_health_provider_budget_release_errors_total counter\n"); err != nil {
		return err
	}
	providers = providers[:0]
	for provider := range m.budgetReleaseErrors {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	for _, provider := range providers {
		value := m.budgetReleaseErrors[provider]
		if _, err := fmt.Fprintf(writer, "dev_health_provider_budget_release_errors_total{provider=%q} %d\n", provider, value); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(writer,
		"# HELP dev_health_gate_penalize_errors_total Cooldown gate writes that failed after a rate-limited provider auth step or response, by bounded provider and path.\n"+
			"# TYPE dev_health_gate_penalize_errors_total counter\n"); err != nil {
		return err
	}
	gateKeys := make([]string, 0, len(m.gatePenalizeErrors))
	for key := range m.gatePenalizeErrors {
		gateKeys = append(gateKeys, key)
	}
	sort.Strings(gateKeys)
	for _, key := range gateKeys {
		parts := strings.SplitN(key, ":", 2)
		if _, err := fmt.Fprintf(writer, "dev_health_gate_penalize_errors_total{provider=%q,path=%q} %d\n", parts[0], parts[1], m.gatePenalizeErrors[key]); err != nil {
			return err
		}
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_inventory_page_cap_total",
		"Provider inventory phases that stopped at their cumulative page budget, by bounded provider and dataset.",
		m.inventoryPageCap,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_deep_stop_total",
		"Deep listings (the late re-run relist of the runs or the reports) that stopped at their page budget, by bounded provider, dataset, and listing (CHAOS-14520).",
		"listing", m.deepStop,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetComponentCounter(
		writer, "dev_health_provider_per_run_truncation_total",
		"Workflow runs committed with only the first cap-worth of their items, by bounded provider, dataset, and component.",
		m.perRunTruncation,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_prepared_snapshot_discarded_total",
		"Prepared route snapshots discarded as unusable, by bounded provider, dataset, and reason.",
		"reason", m.snapshotDiscarded,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_artifact_reads_total",
		"Provider artifact read attempts, healthy or skipped, by bounded provider and dataset. The denominator of dev_health_provider_artifact_skipped_total; counts looks, not distinct artifacts (CHAOS-4240).",
		m.artifactReads,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_artifact_skipped_total",
		"Provider artifact skips while the rest of the inventory continued, by bounded provider, dataset, and reason. Counts skipped looks, not distinct artifacts; artifact_unavailable counts per failed look.",
		"reason", m.artifactSkipped,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_open_run_skipped_total",
		"Stored open runs whose re-read by id failed with a per-run error and were skipped for the unit, by bounded provider, dataset, and reason.",
		"reason", m.openRunSkipped,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_non_report_members_skipped_total",
		"Artifact members that are not test reports (not .xml or .info) and were skipped, by bounded provider, dataset, and extension class (json or other). Not an incomplete cause (CHAOS-13193).",
		"class", m.nonReportMembersSkipped,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_skipped_artifact_cause_overflow_total",
		"Completed units whose bounded per-artifact skip sample dropped at least one marker for the cause, by bounded provider, dataset, and cause (CHAOS-4592).",
		"cause", m.skippedArtifactCauseOverflow,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_cicd_duplicate_test_case_total",
		"Within-suite test-case natural-key collisions disambiguated with an ordinal suffix instead of failing the unit, by bounded provider and dataset. Not labeled by repo -- see RecordDuplicateTestCase's doc comment; find the repo in the structured log line the caller emits alongside this counter.",
		m.duplicateTestCase,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_cicd_duplicate_test_suite_total",
		"Sibling suite-object natural-key collisions disambiguated with an ordinal suffix instead of failing the unit, by bounded provider and dataset. Not labeled by repo -- see RecordDuplicateTestSuite's doc comment; find the repo in the structured log line the caller emits alongside this counter.",
		m.duplicateTestSuite,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_cicd_nonfinite_test_time_total",
		"Suite or case times (NaN, infinity, or past float64 range) stored as NULL instead of failing the unit, by bounded provider and dataset. Not labeled by repo -- find the repo in the structured log line the caller emits alongside this counter.",
		m.nonFiniteTestTime,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_cicd_nonfinite_release_ref_confidence_total",
		"Deployments release_ref_confidence values (NaN, infinity, or past float64 range) stored under the unreadable-value rule instead of failing the unit, by bounded provider and dataset. Not labeled by repo -- find the repo in the structured log line the caller emits alongside this counter.",
		m.nonFiniteReleaseRefConfidence,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_cicd_duplicate_natural_key_total",
		"cicd/tests effect batches recordGitHubTestsKey rejected outright with ErrDuplicateNaturalKey, by bounded provider, dataset, and destination table. Not labeled by repo -- see RecordDuplicateNaturalKeyCollision's doc comment; find the repo and full key in the persisted natural-key detail or the structured log line.",
		"table", m.duplicateNaturalKey,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_resume_reanchor_total",
		"Re-fetched provider pages whose contents moved past the resume cursor's index, by bounded provider, dataset, and phase.",
		"phase", m.resumeReanchor,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_unit_terminal_with_rows_total",
		"Provider units terminalized while holding committed rows, by bounded provider and dataset.",
		m.unitTerminalWithRows,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_incident_entitlement_refused_total",
		"Provider units refused by the execution-time canonical-incident entitlement re-check, by bounded provider, dataset, and seam.",
		"seam", m.incidentEntitlementRefused,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_budget_underestimate_total",
		"Finished provider units whose requests in a request-count dimension exceeded the estimate they were admitted on, by bounded provider, dataset, and dimension.",
		"dimension", m.budgetUnderestimate,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_all_artifacts_unreadable_total",
		"Provider units failed because every cicd/tests artifact observed was unreadable, by bounded provider and dataset.",
		m.allArtifactsUnreadable,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_unit_claimed_total",
		"Provider units successfully claimed for execution, by bounded provider and dataset (CHAOS-4078).",
		m.unitClaimed,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_chunk_continuation_total",
		"Chunked-route continuations (durable checkpoint snoozes), by bounded provider and dataset (CHAOS-4592).",
		m.chunkContinuation,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_rate_limit_episode_restart_total",
		"Rate-limit deferral episodes restarted because the unit's chunk checkpoint moved since its last rate-limit deferral, by bounded provider and dataset (CHAOS-14252).",
		m.rateLimitEpisodeRestart,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetCounter(
		writer, "dev_health_provider_gitlab_tests_window_start_fallback_total",
		"GitLab tests/cicd walks whose window start used our clock because the project read had no usable Date header, by bounded provider and dataset (CHAOS-14415).",
		m.gitlabTestsWindowStartFallback,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_lookup_unavailable_total",
		"Core lookups whose 4xx answer was served as an empty source without being a documented absence, by bounded provider, dataset, and reason (CHAOS-14552).",
		"reason", m.lookupUnavailable,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_unit_deferred_total",
		"Provider-unit attempts that ended in an attempt-neutral deferral (River snooze), by bounded provider, dataset, and reason (CHAOS-7434).",
		"reason", m.unitDeferred,
	); err != nil {
		return err
	}
	if err := writeProviderDatasetReasonCounter(
		writer, "dev_health_provider_unit_failed_total",
		"Provider units terminalized FAILED, by bounded provider, dataset, and reason (CHAOS-4078).",
		"reason", m.unitFailed,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_github_tree_walk_near_ceiling_total",
		"GitHub tree walks that passed half of a ceiling, by the ceiling (CHAOS-8829).",
		"limit", m.treeWalkNearCeiling,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_github_tests_cursor_cut_list_dropped_total",
		"Chunk cursor emissions that dropped a cut list to fit the cursor byte budget, by the dropped list (CHAOS-14315).",
		"list", m.cursorCutListDropped,
	); err != nil {
		return err
	}
	if err := writeProviderLabeledCounter(
		writer, "dev_health_provider_report_retraction_limited_total",
		"Runs whose dropped reports' retraction rows did not all fit the run's batch, by bounded provider and fallback: legacy case rows skipped, suite rows only, minimal rows per slot, or legacy ids capped (CHAOS-14259, CHAOS-14555).",
		"reason", m.reportRetractionLimited,
	); err != nil {
		return err
	}
	if err := writeProviderLabeledCounter(
		writer, "dev_health_work_item_team_attributions_written_total",
		"work_item_team_attributions rows written, by bounded provider and written source (CHAOS-4244).",
		"source", m.workItemTeamAttributionWritten,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_team_attribution_membership_layer_total",
		"assignee_membership/author_membership resolutions by which layer resolved them (CHAOS-4321).",
		"layer", m.teamAttributionMembershipLayer,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_team_attribution_ownership_checked_total",
		"CHAOS-4320 repo-ownership-gate outcomes for assignee_membership/author_membership resolutions, by bounded reason (owned/repo_not_owned/ownership_unknown).",
		"reason", m.ownershipChecked,
	); err != nil {
		return err
	}
	if _, err := io.WriteString(writer,
		"# HELP dev_health_providersync_projects_v2_degraded_snapshots_total GitHub Projects V2 responses that were structurally degraded, by reason.\n"+"# TYPE dev_health_providersync_projects_v2_degraded_snapshots_total counter\n"); err != nil {
		return err
	}
	reasons := make([]string, 0, len(m.projectsV2DegradedSnapshots))
	for reason := range m.projectsV2DegradedSnapshots {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	for _, reason := range reasons {
		if _, err := fmt.Fprintf(writer,
			"dev_health_providersync_projects_v2_degraded_snapshots_total{reason=%q} %d\n",
			reason, m.projectsV2DegradedSnapshots[reason]); err != nil {
			return err
		}
	}
	if err := writeLabeledCounter(
		writer, "dev_health_cicd_partial_success_total",
		"cicd/tests units that advanced their watermark despite non-empty incomplete evidence, by the report_member/per-run cause that made it partial (CHAOS-4394). Not labeled by repo -- see RecordCicdPartialSuccess's doc comment; find the repo in the structured log line the caller emits alongside this counter.",
		"reason", m.cicdPartialSuccess,
	); err != nil {
		return err
	}
	// dev_health_sync_run_rollup_bumped_total is deliberately NOT emitted
	// here -- see syncRunRollupBumpedMetrics's doc comment: it is a
	// process-wide singleton registered separately (once, unconditionally),
	// not a per-family fragment like everything else in this method.
	if err := writeLabeledCounter(
		writer, "dev_health_jira_search_pages_total",
		"Jira /rest/api/3/search/jql cursor-paging walks, by outcome (CHAOS-4585).",
		"outcome", m.jiraSearchPages,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_jira_dev_status_total",
		"Jira dev-status (GitHub-for-Jira panel) PRIMARY PR-issue link fetches, by outcome (CHAOS-4757). \"unavailable\" is the ruled clean no-op (no GitHub-for-Jira app configured for this issue), distinct from \"failed\" (a genuine fetch error).",
		"outcome", m.jiraDevStatus,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_gitlab_closing_mr_fetch_total",
		"GitLab per-issue closed_by (closing merge request) fetches, by outcome (CHAOS-8526). The terminal_* outcomes (404/403, page cap exceeded, undecodable answer) repeat on every run, so the watermark advances; \"transient_failed\" is a retryable failure (watermark held).",
		"outcome", m.gitlabClosingMR,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_work_item_derived_tables_left_to_daily_job_total",
		"Work-items sync units that stored raw rows and left every table computed from them (the three work-item metric tables, estimate coverage, team attribution, state durations, issue types, the two investment tables) to the daily job, by provider (CHAOS-8811).",
		"provider", m.workItemDerivedLeftToDaily,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_work_items_outside_window_dropped_total",
		"Work-items sync items dropped because their updated time is outside the unit's half-open window, by provider (reason outside_window).",
		"provider", m.workItemsOutsideWindow,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_github_work_items_issue_list_stopped_total",
		"GitHub work-items issue lists that stopped reading at the first issue updated at or after the window end (CHAOS-10112), by reason. The stop is the expected case of a bounded window.",
		"reason", m.githubIssueListStops,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_github_work_items_issue_list_cap_exceeded_total",
		"GitHub work-items issue lists that ran out of their request cap before the end of the window (CHAOS-10112), by reason. The unit fails closed; the list is never truncated.",
		"reason", m.githubIssueListCaps,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_github_work_items_issue_list_tie_paged_total",
		"GitHub work-items issue lists with a same-second tie group of more than one page (CHAOS-10112), by reason. The group is paged by page number; an edit during that read can shift one unseen issue into a page already read.",
		"reason", m.githubIssueListTies,
	); err != nil {
		return err
	}
	if err := writeLabeledCounter(
		writer, "dev_health_work_item_prepared_retired_effects_skipped_total",
		"Effects of a prepared work-items manifest that a recovering sync unit completed without writing, because the daily job is the one writer of their table, by provider (CHAOS-8811). Moves only for units in flight across the deploy that stopped the sync unit writing those tables.",
		"provider", m.preparedRetiredEffectsSkipped,
	); err != nil {
		return err
	}
	return nil
}

// writeProviderLabeledCounter is the two-label twin of
// writeProviderDatasetCounter, for series that pair provider with a bounded
// label OTHER than dataset (e.g. "source"). Every key is built from bounded
// vocabularies, so SplitN into exactly two parts is total.
// writeLabeledCounter emits a single-label counter series -- unlike
// writeProviderLabeledCounter, keys are the label value directly, with no
// "provider:" composite-key splitting (this metric is not provider-scoped;
// Python's dev_health_team_attribution_membership_layer_total mirrors this
// exactly, one label, no provider dimension).
func writeLabeledCounter(
	writer io.Writer, name, help, labelName string, values map[string]uint64,
) error {
	if _, err := fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if _, err := fmt.Fprintf(
			writer, "%s{%s=%q} %d\n", name, labelName, key, values[key],
		); err != nil {
			return err
		}
	}
	return nil
}

// writeTwoLabelCounter emits a counter series with two ARBITRARY label
// names (unlike writeProviderLabeledCounter, whose first label is always
// "provider") -- keys are "first:second" composite strings built from two
// bounded vocabularies, so SplitN into exactly two parts is total.
func writeTwoLabelCounter(
	writer io.Writer, name, help, firstLabel, secondLabel string, values map[string]uint64,
) error {
	if _, err := fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 {
			continue
		}
		if _, err := fmt.Fprintf(
			writer, "%s{%s=%q,%s=%q} %d\n",
			name, firstLabel, parts[0], secondLabel, parts[1], values[key],
		); err != nil {
			return err
		}
	}
	return nil
}

func writeProviderLabeledCounter(
	writer io.Writer, name, help, labelName string, values map[string]uint64,
) error {
	if _, err := fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name); err != nil {
		return err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 {
			continue
		}
		if _, err := fmt.Fprintf(
			writer, "%s{provider=%q,%s=%q} %d\n",
			name, parts[0], labelName, parts[1], values[key],
		); err != nil {
			return err
		}
	}
	return nil
}
