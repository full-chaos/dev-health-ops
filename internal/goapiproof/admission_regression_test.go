package goapiproof

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// cEdge answers the candidate leg with full control over status, body and
// build header; the control leg is always query-api's correct refusal.
type cEdge struct {
	candidateBody   string
	candidateStatus int
	candidateBuild  string
	stampBuild      bool
}

func (e *cEdge) run(t *testing.T, mode string, viaProofRoute bool) []Outcome {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var parsed struct {
			Query string `json:"query"`
		}
		_ = json.Unmarshal(raw, &parsed)
		w.Header().Set(planeHeader, "go")
		w.Header().Set("Content-Type", "application/json")

		if strings.HasSuffix(parsed.Query, baselineComment) {
			w.Header().Set(buildHeader, runTestBuild)
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(unregisteredBody))
			return
		}
		if e.stampBuild {
			w.Header().Set(buildHeader, e.candidateBuild)
		}
		status := e.candidateStatus
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(e.candidateBody))
	}))
	t.Cleanup(server.Close)

	runner := newRunner(t, &fakeEdge{goBody: e.candidateBody}, mode)
	runner.Client = NewLegClient(0)
	runner.Config.EdgeURL = server.URL
	if viaProofRoute {
		runner.Config.GoProofURL = server.URL
	}
	outcomes, _, _ := runner.Run(context.Background())
	return outcomes
}

// The proof route stamps the serving build on every response, so an ABSENT
// build header there means the response did not come from the proof route
// -- or came from a build that cannot say what it is. Either way it cannot
// back a receipt that names a build. (Confirmation pass C1: this produced
// route=proof terminal=match build="" with no refusal at all.)
func TestProofRouteRefusesAnUnboundServingBuild(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	out := (&cEdge{candidateBody: body, stampBuild: false}).run(t, "shadow", true)
	if out[0].RefusalReason != RefusalBuildUnbound {
		t.Fatalf("expected %s, got %s (terminal=%s admitted=%v)", RefusalBuildUnbound, out[0].RefusalReason, out[0].TerminalState, out[0].Admitted)
	}
	if out[0].Admitted {
		t.Fatal("an unbound serving build must not be admitted")
	}
}

// A failing status is the operation not working. (Confirmation pass C2:
// HTTP 500s carrying decodable data produced terminal=match executed=true.)
func TestNonSuccessStatusIsRefused(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	out := (&cEdge{
		candidateBody: body, candidateStatus: 500,
		stampBuild: true, candidateBuild: runTestBuild,
	}).run(t, "canary", false)
	if out[0].RefusalReason != RefusalNonSuccessStatus {
		t.Fatalf("expected %s, got %s (terminal=%s)", RefusalNonSuccessStatus, out[0].RefusalReason, out[0].TerminalState)
	}
	if out[0].Admitted || out[0].Executed {
		t.Fatalf("a non-2xx answer must be neither admitted nor executed: admitted=%v executed=%v", out[0].Admitted, out[0].Executed)
	}
	if out[0].TerminalState != "dependency_failed" {
		t.Fatalf("the recorded terminal state must stay meaningful, got %s", out[0].TerminalState)
	}
}

// A decoder stops at the end of the first JSON value, so bytes after it are
// never checked -- the check would not be over what was served.
// (Confirmation pass C3: a 67-byte candidate produced terminal=match.)
func TestTrailingBytesAreRefused(t *testing.T) {
	clean := `{"data":{"featureFlags":[{"key":"a"}]}}`
	out := (&cEdge{
		candidateBody: clean + `{"data":{"featureFlags":[]}}`,
		stampBuild:    true, candidateBuild: runTestBuild,
	}).run(t, "canary", false)
	if out[0].RefusalReason != RefusalTrailingBytes {
		t.Fatalf("expected %s, got %s (terminal=%s, candidate %d bytes)",
			RefusalTrailingBytes, out[0].RefusalReason, out[0].TerminalState,
			len(out[0].Candidate.Body))
	}
	if out[0].Admitted {
		t.Fatal("a body with trailing bytes must not be admitted")
	}
}

// An empty `data` object means nothing was resolved: the operation's own
// root field is absent. (Confirmation pass C4: `{"data":{}}` produced
// terminal=match executed=true.)
func TestEmptyDataObjectIsRefused(t *testing.T) {
	out := (&cEdge{
		candidateBody: `{"data":{}}`,
		stampBuild:    true, candidateBuild: runTestBuild,
	}).run(t, "canary", false)
	if out[0].RefusalReason != RefusalEmptyResponseRoot {
		t.Fatalf("expected %s, got %s (terminal=%s)", RefusalEmptyResponseRoot, out[0].RefusalReason, out[0].TerminalState)
	}
	if out[0].Admitted {
		t.Fatal("a response with no resolved root field must not be admitted")
	}
}

// The inverse control: an empty LIST is a legitimate result -- "this org has
// no feature flags" is a real answer -- and must still be admitted, or the
// instrument could never prove an operation over empty data.
func TestEmptyListRootIsStillAdmitted(t *testing.T) {
	out := (&cEdge{
		candidateBody: `{"data":{"featureFlags":[]}}`,
		stampBuild:    true, candidateBuild: runTestBuild,
	}).run(t, "canary", false)
	if !out[0].Admitted || out[0].ProvenUnder != ProvenUnderGoOnly {
		t.Fatalf("an empty list is a real result: admitted=%v proven_under=%q refusal=%s (%s)",
			out[0].Admitted, out[0].ProvenUnder, out[0].RefusalReason, out[0].RefusalDetail)
	}
}

// Round 2's F6. `decoder.More()` is implemented as
// `err == nil && c != ']' && c != '}'`, so a body ending in a stray `}` or
// `]` -- a serializer emitting one closing brace too many, the likeliest
// real shape -- reported FALSE and sailed through the check added to close
// C3. Reproduced before the fix: `{"data":{...}}}` gave TrailingBytes=false.
func TestTrailingClosingTokensAreDetected(t *testing.T) {
	for _, body := range []string{
		`{"data":{"featureFlags":[]}}}`,
		`{"data":{"featureFlags":[]}}]`,
		`{"data":{"featureFlags":[]}}{"x":1}`,
		`{"data":{"featureFlags":[]}} garbage`,
	} {
		snapshot, err := DecodeSnapshot([]byte(body))
		if err != nil {
			continue // an outright decode failure is also a refusal
		}
		if !snapshot.TrailingBytes {
			t.Errorf("%q has bytes after its JSON value but TrailingBytes=false", body)
		}
	}
	// The control: a clean body must NOT be flagged, or the check refuses
	// every measurement and proves nothing.
	clean, err := DecodeSnapshot([]byte(`{"data":{"featureFlags":[]}}`))
	if err != nil {
		t.Fatalf("DecodeSnapshot: %v", err)
	}
	if clean.TrailingBytes {
		t.Fatal("a clean body must not be flagged as carrying trailing bytes")
	}
}

// Round 2's F5. A scalar root, or an object carrying only __typename, is
// what a resolver producing nothing looks like on the wire -- gqlgen adds
// __typename to every selection set. Both were admitted before the fix.
func TestMeaninglessRootsAreRefused(t *testing.T) {
	for name, root := range map[string]any{
		"scalar":        "just-a-string",
		"typename only": map[string]any{"__typename": "FeatureFlagRegistryResult"},
	} {
		t.Run(name, func(t *testing.T) {
			in := admissionWithData("build-A", "build-A")
			in.CandidateSnap = Snapshot{DataPresent: true, Data: map[string]any{"featureFlags": root}}
			got := Admit(in)
			if got.Admitted {
				t.Fatalf("%s root must not be admitted", name)
			}
			if got.Reason != RefusalEmptyResponseRoot {
				t.Fatalf("expected %s, got %s", RefusalEmptyResponseRoot, got.Reason)
			}
		})
	}
}

// A null root proves nothing: with no other answer to compare, null is the
// operation failing to produce its own result, whatever the SDL allows.
func TestANullRootIsRefused(t *testing.T) {
	for _, operation := range []string{"capacityForecast", "throughputForecast", "featureFlags", "hotspots"} {
		t.Run(operation, func(t *testing.T) {
			spec, err := SpecFor(operation)
			if err != nil {
				t.Fatalf("SpecFor: %v", err)
			}
			in := admissionWithData("build-A", "build-A")
			in.ResponseRoot = spec.ResponseRoot
			in.Operation = operation
			in.CandidateSnap = Snapshot{DataPresent: true, Data: map[string]any{spec.ResponseRoot: nil}}
			got := Admit(in)
			if got.Admitted || got.Reason != RefusalEmptyResponseRoot {
				t.Fatalf("%s: a null root gave admitted=%v reason=%s, want a %s refusal", operation, got.Admitted, got.Reason, RefusalEmptyResponseRoot)
			}
		})
	}
}

// Receipt construction requires a MEASUREMENT, not a caller's assertion
// that one happened.
//
// This test has been rewritten three times, and the sequence is the point.
// It began by checking `Executed`; a probe set `Executed` by hand. r3 made
// it check an unexported `admitted`; r4 reassigned the exported verdict
// instead. r5 relabelled the build and the operation on a genuine run.
// Each version closed the field that had just been used.
//
// There is now nothing to hand these constructors: they read only the
// sealed records `Run` captured. A caller with no measurement gets no
// receipt because it has nothing to pass, not because a check refused it.
func TestReceiptsComeOnlyFromAMeasuredRun(t *testing.T) {
	runner := &Runner{
		Registry: RegistryView{SchemaDigest: "sha256:x", BuildIdentity: "b"},
		Config:   Config{OrgID: "70d529e0", Window: DefaultWindow()},
	}

	receipts, err := runner.ReceiptsFor(time.Now().UTC())
	if err != nil {
		t.Fatalf("ReceiptsFor: %v", err)
	}
	if len(receipts) != 0 {
		t.Fatalf("a runner that never ran produced %d receipt(s)", len(receipts))
	}

	refusals, err := runner.RefusalReceipts(time.Now().UTC(), "build moved")
	if err != nil {
		t.Fatalf("RefusalReceipts: %v", err)
	}
	if len(refusals) != 0 {
		t.Fatalf("a runner that never ran produced %d refusal receipt(s)", len(refusals))
	}
}

// r8 P1. The scalar-root refusal was a type switch listing the scalar
// types it knew: string, float64, bool, int, int64. The decoder produces
// json.Number, which is not in that list, so `{"data":{"featureFlags":0}}`
// fell through to the default and was ADMITTED -- proven against a real
// PostgreSQL, where the resulting receipt satisfied the enablement
// predicate.
//
// This is R57's own lesson inside R57's own file: a switch whose DEFAULT
// admits is a blacklist, and json.Number is the entry nobody wrote down.
// The switch is now inverted -- object and list are accepted, everything
// else is refused by default -- so the next unlisted type is refused on
// arrival rather than certified.
func TestANumericRootIsRefused(t *testing.T) {
	for name, data := range map[string]any{
		"json.Number, as the decoder produces": json.Number("0"),
		"a float":                              float64(1.5),
		"a string":                             "featureFlags",
		"a bool":                               true,
		"nil inside a non-nullable root":       nil,
	} {
		t.Run(name, func(t *testing.T) {
			in := admissionWithData("build-A", "build-A")
			in.CandidateSnap = Snapshot{DataPresent: true, Data: map[string]any{"featureFlags": data}}
			admission := Admit(in)
			if admission.Admitted {
				t.Fatalf("a %T root was admitted: no registered operation has a scalar root, and an admitted one becomes an enablement-eligible receipt", data)
			}
			if admission.Reason != RefusalEmptyResponseRoot {
				t.Fatalf("expected %s, got %s", RefusalEmptyResponseRoot, admission.Reason)
			}
		})
	}
}

// The control: the two shapes a real operation root actually takes are
// still admitted, so the inversion has not refused everything.
func TestObjectAndListRootsAreStillAdmitted(t *testing.T) {
	for name, data := range map[string]any{
		"an object": map[string]any{"key": "a"},
		"a list":    []any{map[string]any{"key": "a"}},
		"an EMPTY list -- 'no feature flags' is a real answer": []any{},
	} {
		t.Run(name, func(t *testing.T) {
			in := admissionWithData("build-A", "build-A")
			in.CandidateSnap = Snapshot{DataPresent: true, Data: map[string]any{"featureFlags": data}}
			admission := Admit(in)
			if !admission.Admitted {
				t.Fatalf("a %T root was refused (%s): %s", data, admission.Reason, admission.Detail)
			}
		})
	}
}

// r8 P3: the PROOF-route build-mismatch check had no killer. Removing it
// survived both the unit and the integration suites, because every
// existing proof-route fixture happened to agree with the named build.
//
// It is the strictest binding this package has -- /query/proof stamps the
// serving build on its own response, so a disagreement there is a
// measured fact, not an absence -- and it was the one with nothing
// holding it.
func TestTheProofRouteRefusesADisagreeingBuild(t *testing.T) {
	base := func(build string) AdmissionInput {
		in := admissionWithData(build, "build-A")
		in.Route = RouteProof
		return in
	}

	t.Run("a disagreeing build is refused by name", func(t *testing.T) {
		admission := Admit(base("build-B"))
		if admission.Admitted {
			t.Fatal("the proof route reported build-B and the receipt would name build-A: that is the mixed-replica case, measured")
		}
		if admission.Reason != RefusalBuildMismatch {
			t.Fatalf("expected %s, got %s", RefusalBuildMismatch, admission.Reason)
		}
		// The detail must carry BOTH builds, or an operator cannot tell
		// which way the disagreement ran.
		for _, want := range []string{"build-A", "build-B"} {
			if !strings.Contains(admission.Detail, want) {
				t.Fatalf("the refusal must name %s: %s", want, admission.Detail)
			}
		}
	})

	t.Run("an absent build is refused too", func(t *testing.T) {
		// The proof route stamps the header on every response, so its
		// absence means the response did not come from where we think.
		admission := Admit(base(""))
		if admission.Admitted {
			t.Fatal("the proof route must not admit a response carrying no build header")
		}
		if admission.Reason != RefusalBuildUnbound {
			t.Fatalf("expected %s, got %s", RefusalBuildUnbound, admission.Reason)
		}
	})

	t.Run("the agreeing build is admitted, per-request", func(t *testing.T) {
		admission := Admit(base("build-A"))
		if !admission.Admitted {
			t.Fatalf("an agreeing proof-route response must be admitted: %s %s", admission.Reason, admission.Detail)
		}
		if admission.EdgeBuildBinding != EdgeBuildPresent {
			t.Fatalf("the proof route binds per request, got %q", admission.EdgeBuildBinding)
		}
	})
}
