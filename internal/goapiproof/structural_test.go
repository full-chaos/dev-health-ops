package goapiproof

import "testing"

// The same shape, driven directly through Compare (no Runner, no
// registered spec) so the underlying mechanism is pinned independently of
// flowMatrix's own declared citations ever changing shape.
func TestCompareRefusesOnDisjointListIds(t *testing.T) {
	baseline := `{"data":{"nodes":[{"id":"uuid-1","value":1},{"id":"uuid-2","value":2}]}}`
	candidate := `{"data":{"nodes":[{"id":"name-a","value":1},{"id":"name-b","value":2}]}}`
	result := Compare(snapshotFromJSON(t, baseline), snapshotFromJSON(t, candidate), Options{})
	if result.StructuralRefusal != RefusalLegsDoNotOverlap {
		t.Fatalf("expected StructuralRefusal=%s, got %q (terminal=%s outside=%d)",
			RefusalLegsDoNotOverlap, result.StructuralRefusal, result.TerminalState, result.DifferencesOutsideBaselineDefect)
	}
	// A structural refusal computes NOTHING else: TerminalState stays the
	// zero value, never "match" and never a "mismatch".
	if result.TerminalState != "" || result.DifferencesOutsideBaselineDefect != 0 {
		t.Fatalf("a structural refusal must not also carry a verdict: %+v", result)
	}
}

// A list whose elements do not ALL carry "id" is never checked -- this is
// what keeps hotspots' rows and flowMatrix's {"value": N} shape from ever being touched by this rule.
func TestCompareDoesNotRefuseListsWithoutAnIdField(t *testing.T) {
	baseline := `{"data":{"rows":[{"filePath":"a.go","churn":1},{"filePath":"b.go","churn":2}]}}`
	candidate := `{"data":{"rows":[{"filePath":"z.go","churn":9},{"filePath":"y.go","churn":8}]}}`
	result := Compare(snapshotFromJSON(t, baseline), snapshotFromJSON(t, candidate), Options{})
	if result.StructuralRefusal != "" {
		t.Fatalf("a list with no \"id\" field must never trigger the overlap check, got %s (%s)", result.StructuralRefusal, result.StructuralDetail)
	}
	if result.TerminalState != TerminalStateMismatch {
		t.Fatalf("the ordinary comparator must still run and report the value differences, got %s", result.TerminalState)
	}
}

// Partial id overlap (at least one id shared) is an ordinary comparison,
// never a structural refusal -- only a COMPLETELY disjoint id set refuses.
func TestCompareDoesNotRefuseOnPartialIdOverlap(t *testing.T) {
	baseline := `{"data":{"nodes":[{"id":"a","value":1},{"id":"b","value":2}]}}`
	candidate := `{"data":{"nodes":[{"id":"a","value":1},{"id":"c","value":3}]}}`
	result := Compare(snapshotFromJSON(t, baseline), snapshotFromJSON(t, candidate), Options{})
	if result.StructuralRefusal != "" {
		t.Fatalf("a shared id (%q) must keep this an ordinary comparison, got %s (%s)", "a", result.StructuralRefusal, result.StructuralDetail)
	}
}

// CHAOS-5661 rule 2: an executed operation whose two legs are both empty
// result sets is not evidence of parity. Scoped to an operation that
// DECLARES a relaxation (see vacuousEmptyLegs's own doc comment for why
// it must not fire more broadly than that): workGraphEdges's own history
// is the precedent this generalises -- a declared defect over data that
// turns out to be vacuous must say so honestly rather than reading as a
// stale citation.
func TestCompareRefusesVacuousEmptyLegsWhenARelaxationIsDeclared(t *testing.T) {
	baseline := `{"data":{"flowMatrix":{"nodes":[],"edges":[]}}}`
	candidate := `{"data":{"flowMatrix":{"nodes":[],"edges":[]}}}`
	opts := Options{OrderInsensitiveLists: []OrderInsensitiveList{{
		Path: "data.flowMatrix.nodes", KeyFields: []string{"id"}, Reason: "test", Ticket: "CHAOS-0000",
	}}}
	result := Compare(snapshotFromJSON(t, baseline), snapshotFromJSON(t, candidate), opts)
	if result.StructuralRefusal != RefusalVacuousEmptyLegs {
		t.Fatalf("expected %s, got %q (terminal=%s)", RefusalVacuousEmptyLegs, result.StructuralRefusal, result.TerminalState)
	}
}

// The regression this rule must never cause: admission.go is explicit
// that an empty list is a legitimate result ("this org has no feature
// flags"), and an operation that declares NO relaxation must keep
// reporting a real match on two empty legs -- refusing it would make the
// instrument unable to prove any operation over empty data.
// TestEmptyListRootIsStillAdmitted and
// TestCompareEnvelopeKeyExceptionIsTopLevelOnly pin the same rule through
// the full Runner and through EnvelopeKeys respectively; this pins it
// directly against Options{}.
func TestCompareDoesNotRefuseEmptyLegsWithNoDeclaredRelaxation(t *testing.T) {
	baseline := `{"data":{"featureFlags":[]}}`
	candidate := `{"data":{"featureFlags":[]}}`
	result := Compare(snapshotFromJSON(t, baseline), snapshotFromJSON(t, candidate), Options{})
	if result.StructuralRefusal != "" {
		t.Fatalf("an operation with no declared relaxation must never refuse on vacuity, got %s (%s)", result.StructuralRefusal, result.StructuralDetail)
	}
	if !result.IsMatch() {
		t.Fatalf("two legitimately empty legs must still match, got %s", result.TerminalState)
	}
}

// throughputForecast/capacityForecast declare RootNullable and tolerate a
// null root as a real, TOLERATED empty result (operations.go). They also
// declare VolatileFields (throughputForecast additionally FloatTierB),
// but NOT BaselineDefects/OrderInsensitiveLists -- so two legs that both
// resolve to null must keep matching, never read as vacuous_empty_legs.
func TestCompareDoesNotRefuseANullableRootThatBothLegsReportAsNull(t *testing.T) {
	spec, err := SpecFor("throughputForecast")
	if err != nil {
		t.Fatalf("SpecFor(throughputForecast): %v", err)
	}
	if len(spec.Parity.OrderInsensitiveLists) != 0 {
		t.Fatalf("throughputForecast's declaration changed shape (%+v) -- this test assumes no OrderInsensitiveLists", spec.Parity)
	}
	baseline := `{"data":{"throughputForecast":null}}`
	candidate := `{"data":{"throughputForecast":null}}`
	result := Compare(snapshotFromJSON(t, baseline), snapshotFromJSON(t, candidate), spec.Parity)
	if result.StructuralRefusal != "" {
		t.Fatalf("a nullable root both legs report as null is a real, tolerated match, not vacuous_empty_legs: got %s (%s)", result.StructuralRefusal, result.StructuralDetail)
	}
	if !result.IsMatch() {
		t.Fatalf("expected match, got %s", result.TerminalState)
	}
}

// A gross response-body size disagreement is its own structural signal,
// independent of the decoded value: two bodies this far apart in size are
// not the same shape of answer.
func TestCompareRefusesOnBodySizeDisagreement(t *testing.T) {
	small := `{"data":{"x":` + jsonRepeat("1", 200) + `}}`
	large := `{"data":{"x":` + jsonRepeat("1", 2000) + `}}`
	result := Compare(snapshotFromJSON(t, small), snapshotFromJSON(t, large), Options{})
	if result.StructuralRefusal != RefusalLegsDoNotOverlap {
		t.Fatalf("expected %s, got %q", RefusalLegsDoNotOverlap, result.StructuralRefusal)
	}
}

// jsonRepeat builds a JSON array of n copies of one element, so its
// caller controls the encoded body's byte length precisely without
// tripping the id-overlap check (plain numbers, not "id"-carrying
// objects).
func jsonRepeat(element string, n int) string {
	out := "["
	for i := 0; i < n; i++ {
		if i > 0 {
			out += ","
		}
		out += element
	}
	return out + "]"
}
