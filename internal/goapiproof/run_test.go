package goapiproof

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const runTestBuild = "b18e56fa79cfe20ce0f75df148144b832d92be36"

// fakeEdge stands in for query-api's own /graphql. It answers the way the
// real edge does: a registered document is served by plane go from the named
// build, while the comment-suffixed control document (and the pre-run probe,
// which carries the same comment) is refused 404 UNREGISTERED_DOCUMENT.
type fakeEdge struct {
	goBody   string
	goStatus int
	goPlane  string
	// controlBuild is the build the control refusal carries, and goBuild the
	// serving-build header the candidate answer carries. Empty defaults to
	// the named build (and goBuild to controlBuild).
	controlBuild string
	goBuild      string
	// goHeaders and controlHeaders let a test drive a HEADER on the candidate
	// answer and on the control answer (the probe's too).
	goHeaders      map[string]string
	controlHeaders map[string]string
	seen           []string
}

func (e *fakeEdge) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var parsed struct {
			Query string `json:"query"`
		}
		_ = json.Unmarshal(raw, &parsed)
		e.seen = append(e.seen, parsed.Query)

		w.Header().Set("Content-Type", "application/json")
		controlBuild := e.controlBuild
		if controlBuild == "" {
			controlBuild = runTestBuild
		}
		if strings.HasSuffix(parsed.Query, baselineComment) {
			for name, value := range e.controlHeaders {
				w.Header().Set(name, value)
			}
			w.Header().Set(planeHeader, "go")
			w.Header().Set(buildHeader, controlBuild)
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(unregisteredBody))
			return
		}
		plane := e.goPlane
		if plane == "" {
			plane = "go"
		}
		status := e.goStatus
		if status == 0 {
			status = http.StatusOK
		}
		build := e.goBuild
		if build == "" {
			build = controlBuild
		}
		for name, value := range e.goHeaders {
			w.Header().Set(name, value)
		}
		w.Header().Set(planeHeader, plane)
		w.Header().Set(buildHeader, build)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(e.goBody))
	}
}

func newRunner(t *testing.T, edge *fakeEdge, mode string) *Runner {
	t.Helper()
	server := httptest.NewServer(edge.handler())
	t.Cleanup(server.Close)

	store, err := NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore: %v", err)
	}
	ledger, err := DefaultGoServedLedger()
	if err != nil {
		t.Fatalf("DefaultGoServedLedger: %v", err)
	}

	return &Runner{
		Client:    NewLegClient(0),
		GoServed:  ledger,
		Documents: map[string]string{"featureFlags": "query FeatureFlags { featureFlags { key } }"},
		Registry: RegistryView{
			SchemaDigest:   "sha256:29d509cd",
			BuildIdentity:  runTestBuild,
			DocumentDigest: map[string]string{"featureFlags": "06ca28a0"},
		},
		Routing:   map[string]RoutingRow{"featureFlags": {Mode: mode, CandidateBuild: runTestBuild}},
		Artifacts: store,
		Config: Config{
			OrgID:   goEdgeOrg,
			Window:  DefaultWindow(),
			EdgeURL: server.URL,
			Auth:    AuthContext{PrincipalKind: "stored_account", Audience: "query-api", KeyID: "local-dev-20260906"},
			// The run checks every credential for its org claim before it
			// sends a request (BindOrg); the fake edge checks no signature.
			EdgeCredential:  StaticCredential("Authorization", "edge access token", orgToken(goEdgeOrg)).BindOrg(goEdgeOrg),
			ProofCredential: StaticCredential("Authorization", "envelope", "Bearer envelope"),
		},
	}
}

// The candidate document must be the REGISTERED text, byte for byte --
// anything else misses the digest and is refused by query-api -- and the
// control document must be that text plus the inert comment. The pre-run
// probe goes first.
func TestRunSendsTheRegisteredDocumentUnmodified(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	edge := &fakeEdge{goBody: body}
	runner := newRunner(t, edge, "canary")
	if _, _, err := runner.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	registered := runner.Documents["featureFlags"]
	if len(edge.seen) != 3 {
		t.Fatalf("expected the probe and two legs, saw %d", len(edge.seen))
	}
	if edge.seen[0] != goEdgeControlProbe {
		t.Fatalf("the pre-run probe must go first, got %q", edge.seen[0])
	}
	if edge.seen[1] != registered {
		t.Fatalf("candidate leg must send the registered document verbatim, got %q", edge.seen[1])
	}
	if edge.seen[2] != registered+baselineComment {
		t.Fatalf("control leg must send the registered document plus the inert comment, got %q", edge.seen[2])
	}
}

// A fallback is a real outcome and must be recorded AS a fallback -- never
// as a proof that Go served the request.
func TestRunRefusesWhenTheEdgeFellBackToPython(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	runner := newRunner(t, &fakeEdge{goBody: body, goPlane: "python"}, "canary")

	outcomes, summary, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("a run whose only operation fell back measured nothing: %v", err)
	}
	if summary.Executed != 0 || summary.Refused != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if outcomes[0].RefusalReason != RefusalWrongPlane || outcomes[0].TerminalState != "fallback" {
		t.Fatalf("expected a named fallback refusal, got %s/%s", outcomes[0].RefusalReason, outcomes[0].TerminalState)
	}
}

// mode=shadow with no measurement route must refuse BY NAME. The
// production switch admits canary|primary only, so a shadow operation
// sent to the product edge would not be a measurement of the proof route.
func TestRunRefusesShadowWithoutAMeasurementRoute(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	runner := newRunner(t, &fakeEdge{goBody: body}, "shadow")

	outcomes, _, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("expected ErrNothingMeasured, got %v", err)
	}
	if outcomes[0].RefusalReason != RefusalShadowUnmeasurable {
		t.Fatalf("expected %s, got %s", RefusalShadowUnmeasurable, outcomes[0].RefusalReason)
	}
	if len(outcomes[0].RefusalDetail) == 0 {
		t.Fatal("a refusal must carry a detail an operator can act on")
	}
}

func TestRunRefusesAnOperationThatIsNotRoutedToGo(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	for _, mode := range []string{"python", "disabled", ""} {
		t.Run("mode="+mode, func(t *testing.T) {
			runner := newRunner(t, &fakeEdge{goBody: body}, mode)
			outcomes, _, err := runner.Run(context.Background())
			if !errors.Is(err, ErrNothingMeasured) {
				t.Fatalf("expected ErrNothingMeasured, got %v", err)
			}
			if outcomes[0].RefusalReason != RefusalNotRouted {
				t.Fatalf("expected %s, got %s", RefusalNotRouted, outcomes[0].RefusalReason)
			}
		})
	}
}

// D15/R4 in one assertion: a run that executed nothing must FAIL, and the
// summary must say so with explicit zeros rather than printing nothing.
func TestRunFailsWhenNothingWasMeasured(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	runner := newRunner(t, &fakeEdge{goBody: body}, "python")

	_, summary, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("expected ErrNothingMeasured, got %v", err)
	}
	if summary.Executed != 0 {
		t.Fatalf("executed must be an explicit zero, got %d", summary.Executed)
	}
	if summary.ByRefusalReason[RefusalNotRouted] != 1 {
		t.Fatalf("the refusal must be counted by name: %+v", summary.ByRefusalReason)
	}
}

// An operation the running process registers but this checkout has no
// document text for is a digest-drift refusal, never a skip.
func TestRunRefusesAnOperationWithNoLocalDocument(t *testing.T) {
	body := `{"data":{}}`
	runner := newRunner(t, &fakeEdge{goBody: body}, "canary")
	runner.Registry.DocumentDigest["hotspots"] = "6ccfcc78"
	runner.Routing["hotspots"] = RoutingRow{Mode: "canary"}

	outcomes, summary, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("expected ErrNothingMeasured, got %v", err)
	}
	// BOTH refuse, for DIFFERENT named reasons, and the test pins each to
	// its own operation: hotspots has no local document, and featureFlags'
	// body here is `{"data":{}}`, which carries no resolved root field.
	// Asserting only a count would pass if both refused for the same reason.
	if summary.Attempted != 2 || summary.Refused != 2 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	byOperation := map[string]string{}
	for _, outcome := range outcomes {
		byOperation[outcome.Operation] = outcome.RefusalReason
	}
	if byOperation["hotspots"] != RefusalDocumentDigestDrift {
		t.Fatalf("hotspots: expected %s, got %s", RefusalDocumentDigestDrift, byOperation["hotspots"])
	}
	if byOperation["featureFlags"] != RefusalEmptyResponseRoot {
		t.Fatalf("featureFlags: expected %s, got %s", RefusalEmptyResponseRoot, byOperation["featureFlags"])
	}
}

func TestArtifactStoreIsContentAddressedAndIdempotent(t *testing.T) {
	store, err := NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore: %v", err)
	}
	first, err := store.Put([]byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	second, err := store.Put([]byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if first != second {
		t.Fatalf("identical bytes must yield one ref: %s != %s", first, second)
	}
	other, err := store.Put([]byte(`{"a":2}`))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if other == first {
		t.Fatal("different bytes must yield different refs")
	}
}

func TestNewArtifactStoreRefusesAnEmptyDirectory(t *testing.T) {
	if _, err := NewArtifactStore(""); err == nil {
		t.Fatal("a receipt with no stored response is not reviewable evidence")
	}
}

// planeStampingEdge answers the candidate leg with explicit plane, build and
// content-type headers, and lets a test suppress or alter any of them; the
// control leg is always query-api's correct refusal. It exists because the
// regression tests below are all about what happens when the candidate's
// evidence is WRONG or MISSING, which fakeEdge (which always stamps
// correctly) cannot express.
type planeStampingEdge struct {
	body            string
	candidatePlane  string
	candidateBuild  string
	candidateType   string
	candidateStatus int
}

func (e *planeStampingEdge) server(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var parsed struct {
			Query string `json:"query"`
		}
		_ = json.Unmarshal(raw, &parsed)
		if strings.HasSuffix(parsed.Query, baselineComment) {
			w.Header().Set(planeHeader, "go")
			w.Header().Set(buildHeader, runTestBuild)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(unregisteredBody))
			return
		}

		if e.candidatePlane != "" {
			w.Header().Set(planeHeader, e.candidatePlane)
		}
		if e.candidateBuild != "" {
			w.Header().Set(buildHeader, e.candidateBuild)
		}
		contentType := e.candidateType
		if contentType == "" {
			contentType = "application/json"
		}
		w.Header().Set("Content-Type", contentType)
		status := e.candidateStatus
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(e.body))
	}))
	t.Cleanup(server.Close)
	return server
}

func runnerAgainst(t *testing.T, edge *planeStampingEdge, mode string) *Runner {
	t.Helper()
	server := edge.server(t)
	runner := newRunner(t, &fakeEdge{goBody: edge.body}, mode)
	runner.Config.EdgeURL = server.URL
	runner.Client = NewLegClient(0)
	return runner
}

// A shadow operation is NOT exempt from the plane assertion. The exemption
// existed because /query/proof carried no plane header; the proof handler
// now stamps one, so a --proof-url pointed at anything returning a
// plausible 200 must refuse instead of producing a receipt.
func TestShadowCandidateWithNoPlaneEvidenceIsRefused(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	runner := newRunner(t, &fakeEdge{goBody: body}, "shadow")
	bogus := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(bogus.Close)
	runner.Config.GoProofURL = bogus.URL

	outcomes, _, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("a candidate with no plane evidence measured nothing, got %v", err)
	}
	if outcomes[0].RefusalReason != RefusalPlaneUnidentified {
		t.Fatalf("expected %s, got %s", RefusalPlaneUnidentified, outcomes[0].RefusalReason)
	}
}

// A GraphQL error envelope must not back a proof at all: an errored
// response never reaches a verdict, so the outcome is a named refusal AND
// executed=false AND admitted=false.
func TestAnErroredCandidateIsRefusedNotExecuted(t *testing.T) {
	errBody := `{"errors":[{"message":"boom","path":["featureFlags"],"extensions":{"code":"INTERNAL"}}]}`
	runner := runnerAgainst(t, &planeStampingEdge{
		body: errBody, candidatePlane: "go", candidateBuild: runTestBuild,
	}, "canary")

	outcomes, summary, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("an errored candidate measured nothing, got %v", err)
	}
	if outcomes[0].RefusalReason != RefusalErroredResponse {
		t.Fatalf("expected %s, got %s (%s)", RefusalErroredResponse, outcomes[0].RefusalReason, outcomes[0].RefusalDetail)
	}
	if outcomes[0].Executed || outcomes[0].Admitted {
		t.Fatalf("an errored candidate must be neither admitted nor executed: admitted=%v executed=%v", outcomes[0].Admitted, outcomes[0].Executed)
	}
	if summary.Admitted != 0 || summary.ByTerminalState[TerminalStateMismatch] != 0 {
		t.Fatalf("nothing may be admitted or proven: %+v", summary)
	}
}

// A candidate that returns no data at all cannot back a proof either --
// again a refusal, not a softened executed outcome.
func TestCandidateWithNoDataIsRefused(t *testing.T) {
	runner := runnerAgainst(t, &planeStampingEdge{
		body: `{"data":null}`, candidatePlane: "go", candidateBuild: runTestBuild,
	}, "canary")

	outcomes, _, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("a data-less candidate measured nothing, got %v", err)
	}
	if outcomes[0].RefusalReason != RefusalEmptyResponseRoot {
		t.Fatalf("expected %s, got %s (%s)", RefusalEmptyResponseRoot, outcomes[0].RefusalReason, outcomes[0].RefusalDetail)
	}
	if outcomes[0].Admitted {
		t.Fatalf("a data-less candidate must not be admitted")
	}
}

// The serving process's own build must equal the one the receipt will name.
func TestServingBuildMustMatchTheNamedBuild(t *testing.T) {
	runner := runnerAgainst(t, &planeStampingEdge{
		body:           `{"data":{"featureFlags":[{"key":"a"}]}}`,
		candidatePlane: "go", candidateBuild: "some-other-build",
	}, "canary")

	outcomes, _, err := runner.Run(context.Background())
	if !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("a build mismatch measured nothing, got %v", err)
	}
	if outcomes[0].RefusalReason != RefusalBuildMismatch {
		t.Fatalf("expected %s, got %s", RefusalBuildMismatch, outcomes[0].RefusalReason)
	}
}

// And the agreeing case still proves, so the check above is discriminating
// rather than refusing everything.
func TestServingBuildAgreementStillProves(t *testing.T) {
	runner := runnerAgainst(t, &planeStampingEdge{
		body:           `{"data":{"featureFlags":[{"key":"a"}]}}`,
		candidatePlane: "go", candidateBuild: runTestBuild,
	}, "canary")

	outcomes, _, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !outcomes[0].Executed || outcomes[0].ProvenUnder != ProvenUnderGoOnly {
		t.Fatalf("an agreeing build must not block a proof, got executed=%v proven_under=%q (%s)", outcomes[0].Executed, outcomes[0].ProvenUnder, outcomes[0].RefusalDetail)
	}
	if outcomes[0].Candidate.Build != runTestBuild {
		t.Fatalf("the serving build must be recorded, got %q", outcomes[0].Candidate.Build)
	}
}

// A second Run must not be able to emit the FIRST one's measurements.
// Deleting the reset survived every test, because no test ever called Run
// twice -- yet the whole point of sealing is that a receipt describes what
// THIS run measured.
func TestASecondRunCannotEmitTheFirstRunsReceipts(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	edge := &fakeEdge{goBody: body}
	runner := newRunner(t, edge, "canary")
	observedAt := time.Unix(1757000000, 0).UTC()

	if _, _, err := runner.Run(context.Background()); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	first, err := runner.ReceiptsFor(observedAt)
	if err != nil {
		t.Fatalf("ReceiptsFor after the first run: %v", err)
	}
	if len(first) != 1 {
		t.Fatalf("the first run must produce exactly one receipt to make this test meaningful, got %d", len(first))
	}

	// The second run measures the SAME operation and the candidate now
	// errors: it measures nothing, so it has no receipt to emit.
	edge.goBody = `{"errors":[{"message":"boom","extensions":{"code":"INTERNAL"}}]}`
	if _, _, err := runner.Run(context.Background()); !errors.Is(err, ErrNothingMeasured) {
		t.Fatalf("second Run: %v, want %v", err, ErrNothingMeasured)
	}

	second, err := runner.ReceiptsFor(observedAt)
	if err != nil {
		t.Fatalf("ReceiptsFor after the second run: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("the second run emitted %d receipt(s) for an operation it never measured -- the first run's sealed measurements are still there, which is exactly the forgery sealing exists to prevent: %+v", len(second), second)
	}

	refusals, err := runner.RefusalReceipts(observedAt, "proof route unreachable")
	if err != nil {
		t.Fatalf("RefusalReceipts after the second run: %v", err)
	}
	if len(refusals) != 0 {
		t.Fatalf("the refusal path carries the stale seal too: %d receipt(s)", len(refusals))
	}
}

// Prover side: a serving-build header of "unknown" must
// never bind a receipt.
//
// "unknown" is internal/platform/version's default for a build with no
// -ldflags and no VCS stamp -- FetchBuildIdentity already refuses it from
// /buildinfo's JSON body. This pins the HEADER route, which had no test
// at all: `proven` is keyed on candidate_build, so a row reading
// "unknown" can never be matched by any deployment yet LOOKS bound.
//
// The correct behaviour is a REFUSAL (the stamp does not name the
// expected build), not a downgrade to "no binding" -- a downgrade would
// still execute and still write a receipt.
func TestAServingBuildHeaderOfUnknownIsRefusedNotBound(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	for _, header := range []string{"unknown", "  unknown  "} {
		edge := &fakeEdge{goBody: body, goBuild: header}
		runner := newRunner(t, edge, "canary")

		outcomes, summary, err := runner.Run(context.Background())
		if err == nil {
			t.Fatalf("header %q: Run succeeded; a build stamp that does not name the expected build must be refused", header)
		}
		if summary.Executed != 0 {
			t.Fatalf("header %q: %d operation(s) executed on an unidentifiable serving build", header, summary.Executed)
		}
		for _, outcome := range outcomes {
			if outcome.RefusalReason == "" {
				t.Fatalf("header %q: refused with NO named reason", header)
			}
		}

		receipts, err := runner.ReceiptsFor(time.Unix(1757000000, 0).UTC())
		if err != nil {
			t.Fatalf("header %q: ReceiptsFor: %v", header, err)
		}
		if len(receipts) != 0 {
			t.Fatalf("header %q: %d receipt(s) written for an unidentifiable build: %+v", header, len(receipts), receipts)
		}
	}
}

// The refusal itself, at the one place it can actually fire: an
// operation that IS routed to Go but whose request needs an identifier
// the table cannot supply.
//
// Today `pr` is unrouted, so a real run reports it as not_routed -- the
// operative fact about it, and the honest one. This pins what happens on
// the day someone routes it: a NAMED refusal, never a request built with
// an invented id whose null answer would read as a proof.
func TestARoutedOperationNeedingAnInstanceIDIsRefusedByName(t *testing.T) {
	body := `{"data":{"pr":null}}`
	edge := &fakeEdge{goBody: body}
	runner := newRunner(t, edge, "canary")

	// Route `pr` to Go, which is the state this refusal exists for.
	runner.Documents = map[string]string{"pr": "query PrDetail($orgId: String!, $id: ID!) { pr(orgId: $orgId, id: $id) { id } }"}
	runner.Registry.DocumentDigest = map[string]string{"pr": "06ca28a0"}
	runner.Routing = map[string]RoutingRow{"pr": {Mode: "canary", CandidateBuild: runTestBuild}}

	outcomes, summary, err := runner.Run(context.Background())
	if err == nil {
		t.Fatal("a routed operation needing an instance identifier must be refused, not measured with an invented one")
	}
	if summary.Executed != 0 {
		t.Fatalf("%d operation(s) executed with an invented identifier", summary.Executed)
	}
	if len(outcomes) != 1 {
		t.Fatalf("expected one outcome, got %d", len(outcomes))
	}
	// Comparing against the constant under test is a tautology --
	// renaming RefusalNeedsInstanceID passed this assertion. The WIRE
	// string is what a reader of ByRefusalReason or review_evidence sees,
	// so that is what is pinned.
	if outcomes[0].RefusalReason != "operation_needs_an_instance_identifier" {
		t.Fatalf("refusal reason = %q, want %q -- the run must SAY why, not report a generic failure", outcomes[0].RefusalReason, "operation_needs_an_instance_identifier")
	}
	if RefusalNeedsInstanceID != "operation_needs_an_instance_identifier" {
		t.Fatalf("the constant moved to %q: refusal reasons are read from stored receipts, so renaming one silently reclassifies every row already written", RefusalNeedsInstanceID)
	}
	if !strings.Contains(outcomes[0].RefusalDetail, "$id") {
		t.Fatalf("the refusal must NAME the variable it cannot supply, got %q", outcomes[0].RefusalDetail)
	}

	// The point of refusing BEFORE the request is that no request
	// happens. Only the pre-run probe, which carries no variables, may have
	// gone out: without this, moving the refusal below both HTTP legs left
	// every assertion above green -- the run would have sent an invented
	// id to the edge and merely declined to record the result.
	if len(edge.seen) != 1 || edge.seen[0] != goEdgeControlProbe {
		t.Fatalf("the refusal fired but the edge saw %d request(s): %v -- an operation whose identifier cannot be built must never reach the wire", len(edge.seen), edge.seen)
	}

	// And no receipt is produced from it.
	receipts, err := runner.ReceiptsFor(time.Unix(1757000000, 0).UTC())
	if err != nil {
		t.Fatalf("ReceiptsFor: %v", err)
	}
	if len(receipts) != 0 {
		t.Fatalf("%d receipt(s) written for an operation that was never measured", len(receipts))
	}
}

// TestARoutedOperationWithASuppliedInstanceIDIsMeasured is the sibling of
// the refusal above: once the run supplies a REAL id through
// Config.InstanceIDs (the mechanism the `pr` table entry's own comment
// calls for -- "a flag, or a row read from the org's own data"), the
// operation reaches the wire instead of being refused by name, and the id
// it sends is the supplied one, never an invented empty string.
func TestARoutedOperationWithASuppliedInstanceIDIsMeasured(t *testing.T) {
	const realID = "9f5c2e6a-real-pr-id"
	goBody := `{"data":{"pr":{"createdAt":"2026-09-08T10:34:52Z"}}}`

	var mu sync.Mutex
	var sentIDs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var parsed struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		_ = json.Unmarshal(raw, &parsed)

		w.Header().Set(planeHeader, "go")
		w.Header().Set(buildHeader, runTestBuild)
		w.Header().Set("Content-Type", "application/json")
		if parsed.Query != goEdgeControlProbe {
			mu.Lock()
			sentIDs = append(sentIDs, fmt.Sprint(parsed.Variables["id"]))
			mu.Unlock()
		}
		if strings.HasSuffix(parsed.Query, baselineComment) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(unregisteredBody))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(goBody))
	}))
	t.Cleanup(server.Close)

	store, err := NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore: %v", err)
	}
	ledger, err := DefaultGoServedLedger()
	if err != nil {
		t.Fatalf("DefaultGoServedLedger: %v", err)
	}

	runner := &Runner{
		Client:    NewLegClient(0),
		GoServed:  ledger,
		Documents: map[string]string{"pr": "query PrDetail($orgId: String!, $id: ID!) { pr(orgId: $orgId, id: $id) { id } }"},
		Registry: RegistryView{
			SchemaDigest:   "sha256:29d509cd",
			BuildIdentity:  runTestBuild,
			DocumentDigest: map[string]string{"pr": "06ca28a0"},
		},
		Routing:   map[string]RoutingRow{"pr": {Mode: "canary", CandidateBuild: runTestBuild}},
		Artifacts: store,
		Config: Config{
			OrgID:           goEdgeOrg,
			Window:          DefaultWindow(),
			EdgeURL:         server.URL,
			Auth:            AuthContext{PrincipalKind: "stored_account", Audience: "query-api", KeyID: "local-dev-20260906"},
			EdgeCredential:  StaticCredential("Authorization", "edge access token", orgToken(goEdgeOrg)).BindOrg(goEdgeOrg),
			ProofCredential: StaticCredential("Authorization", "envelope", "Bearer envelope"),
			InstanceIDs:     map[string]string{"pr": realID},
		},
	}

	outcomes, summary, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(outcomes) != 1 {
		t.Fatalf("expected one outcome, got %d", len(outcomes))
	}
	if outcomes[0].RefusalReason == RefusalNeedsInstanceID {
		t.Fatalf("refused for a missing instance id even though Config.InstanceIDs supplied one: %s", outcomes[0].RefusalDetail)
	}
	if summary.Refused != 0 {
		t.Fatalf("expected the supplied id to reach the wire, got a refusal: %s / %s", outcomes[0].RefusalReason, outcomes[0].RefusalDetail)
	}
	if summary.Executed != 1 || !outcomes[0].Admitted {
		t.Fatalf("expected 1 executed and admitted outcome, got executed=%d admitted=%v", summary.Executed, outcomes[0].Admitted)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sentIDs) != 2 {
		t.Fatalf("expected 2 requests (candidate + control), got %d: %v", len(sentIDs), sentIDs)
	}
	for _, id := range sentIDs {
		if id != realID {
			t.Fatalf("expected the supplied id %q on the wire, got %q -- an invented or empty id must never reach the wire", realID, id)
		}
	}
}

// The receipt's build_binding column is read by every enablement reader
// (build_binding = 'per_request'), so a receipt must carry the binding the
// run MEASURED, on the success path and on the refusal path, which build
// their receipts from the same seal.
func TestTheReceiptCarriesTheBindingTheRunMeasured(t *testing.T) {
	edge := &fakeEdge{goBody: `{"data":{"featureFlags":[{"key":"a"}]}}`}
	runner := newRunner(t, edge, "canary")

	outcomes, _, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	measured := outcomes[0].EdgeBuildBinding
	if measured != EdgeBuildPresent {
		t.Fatalf("this test needs a %s measurement to discriminate, got %q", EdgeBuildPresent, measured)
	}

	receipts, err := runner.ReceiptsFor(time.Unix(1757000000, 0).UTC())
	if err != nil {
		t.Fatalf("ReceiptsFor: %v", err)
	}
	if len(receipts) != 1 {
		t.Fatalf("expected one receipt, got %d", len(receipts))
	}
	if receipts[0].BuildBinding != measured {
		t.Fatalf("the run measured binding=%q and the receipt says %q: the column is how every enablement reader decides whether this measurement can authorize anything (build_binding = 'per_request'), so a wrong value here is a wrong answer in the rule's own input",
			measured, receipts[0].BuildBinding)
	}

	// The refusal path builds receipts too, from the same seal.
	refusals, err := runner.RefusalReceipts(time.Unix(1757000000, 0).UTC(), "the serving build moved during the run")
	if err != nil {
		t.Fatalf("RefusalReceipts: %v", err)
	}
	if len(refusals) != 1 {
		t.Fatalf("expected one refusal receipt, got %d", len(refusals))
	}
	if refusals[0].BuildBinding != measured {
		t.Fatalf("the REFUSAL receipt says binding=%q, the run measured %q", refusals[0].BuildBinding, measured)
	}
}
