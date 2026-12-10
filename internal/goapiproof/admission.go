package goapiproof

import "fmt"

// This file is the whole answer to a defect class that survived two review
// rounds and ten separate instances.
//
// There are five ways a pair of responses can produce a
// `deployed_executed`/`match` receipt while the claim that receipt makes was
// never established: a shadow candidate exempt from the plane check, a
// baseline whose plane was checked only when a header happened to be
// present, two identical GraphQL error envelopes, an unrecorded content
// type, an unbound build. Each was fixed. The confirmation pass then found
// FOUR MORE in the same seam: a missing build header on the proof route,
// two identical HTTP 500s, trailing bytes after the JSON value, an empty
// data object.
//
// The four were not bad luck. Every fix up to that point added one more
// entry to what had become a BLACKLIST -- a growing list of ways a response
// could be disqualified -- and a blacklist's default is ADMIT. So every
// shape nobody had thought of still produced a proof, and the seam kept
// yielding new instances precisely because it had just been edited.
//
// This inverts it. `Admit` below is the ONLY door to `executed=true`, and it
// admits nothing that does not satisfy every precondition by name. The
// default is REFUSED. A response shape nobody has imagined yet is refused
// on arrival rather than certified, which is the property that makes the
// next unknown shape a non-event instead of the eleventh instance.
//
// Consequence worth stating: refusals are now common and expected. A
// refusal is a working instrument reporting that it could not measure --
// the failure this design will not permit is the other one.

// Admission refusal reasons. Each names one precondition.
const (
	RefusalNonSuccessStatus  = "response_status_was_not_success"
	RefusalTrailingBytes     = "response_body_carried_bytes_after_the_json_value"
	RefusalErroredResponse   = "response_carried_graphql_errors"
	RefusalEmptyResponseRoot = "response_root_field_absent_or_empty"
	RefusalBuildUnbound      = "serving_build_not_bound_on_a_route_that_can_bind_it"
)

// Admission is Admit's verdict. Admitted is false unless every precondition
// held; Reason is one of the refusal constants and is never empty when
// Admitted is false.
type Admission struct {
	Admitted bool
	Reason   string
	Detail   string
	// EdgeBuildBinding records whether the MEASURED response carried the
	// serving build on itself: EdgeBuildPresent or EdgeBuildAbsent.
	//
	// It is recorded rather than merely checked because absence is a known
	// deployment gap (CHAOS-5479: the Python edge rebuilds the response
	// with only content, status and media_type and drops every header
	// query-api sets), and a receipt that did not say whether it had that
	// binding cannot be told apart later from one that did. Empty on a
	// refusal.
	//
	// Reported by the gate rather than derived by the caller on purpose
	// (CHAOS-5484): the receipt must record the binding that was actually
	// CHECKED, and a caller re-deriving it from the route would be free to
	// disagree with admitBuild about what happened. It is persisted as
	// go_api_proof_run.build_binding by alembic 0129.
	EdgeBuildBinding string
	// GoOnlyCitation is the go-served ledger's own citation for the
	// operation: the one citation a go-only receipt carries.
	GoOnlyCitation string
}

// Whether a measured response carried the serving build on itself.
//
// EdgeBuildAbsent is not a failure -- it is the normal state of the edge
// route until #2365 deletes the Python edge -- but it IS the reason the
// routing-row cross-check has to stay a refusal: with no per-request
// binding, nothing else distinguishes one replica from another during a
// rolling deploy.
const (
	EdgeBuildPresent = "per_request"
	EdgeBuildAbsent  = "absent"
)

func refused(reason, detail string) Admission {
	return Admission{Reason: reason, Detail: detail}
}

// AdmissionInput is everything Admit is allowed to consider. It is a struct
// rather than a parameter list so that adding a precondition input is a
// compile-time event at every call site, not a silently-defaulted argument.
type AdmissionInput struct {
	// Route is RouteEdge or RouteProof. It decides whether per-request
	// build binding is REQUIRED or merely unavailable.
	Route string
	// NamedBuild is the build the receipt will name (from /buildinfo).
	NamedBuild string
	// ResponseRoot is the GraphQL field this operation's registered
	// document selects at the top of `data`.
	ResponseRoot string
	// Operation names the operation under measurement. It selects the
	// go-served ledger entry; empty means no ledger entry can apply.
	Operation string
	// GoServed is the go-served ledger. Nil names no operation, so Admit
	// refuses every operation as not in the ledger.
	GoServed *GoServedLedger

	// Baseline is the control leg: the edge's answer to the control
	// document, the proof that the edge is query-api alone (goedge.go).
	// It is never a reference answer.
	Candidate, Baseline Observation
	CandidateSnap       Snapshot
}

// admitBuild requires per-request build binding on the route that CAN
// provide it, and records that the edge route cannot.
//
// The asymmetry is a property of the deployment, not a convenience: the
// proof route stamps the serving build on its own responses, while the
// Python edge rebuilds the response with only content, status and
// media_type and drops every header query-api sets. Requiring the header on
// the edge route would refuse every legitimate canary measurement; NOT
// requiring it on the proof route is how a MATCH with no build evidence
// at all was once produced.
func admitBuild(in AdmissionInput) Admission {
	switch in.Route {
	case RouteProof:
		switch {
		case in.Candidate.Build == "":
			return refused(RefusalBuildUnbound,
				fmt.Sprintf("the proof route stamps the serving build on every response and this one carried no %s header: without it the receipt would name a build nothing showed served the request", buildHeader))
		case in.Candidate.Build != in.NamedBuild:
			return refused(RefusalBuildMismatch,
				fmt.Sprintf("the process that served this request reports build %q, but the receipt would name %q", in.Candidate.Build, in.NamedBuild))
		}
	case RouteEdge:
		// When a build header DOES arrive it is required to agree. A
		// present-but-wrong value is evidence that the replica which
		// served this request is not the one the receipt would name --
		// exactly the mixed-replica case, caught here rather than
		// certified.
		//
		// And a header that arrived and agreed binds this response as
		// tightly as the proof route does, whatever the route is called
		// (CHAOS-5484), so the binding is read from the HEADER and never
		// derived from the route. Deriving it from the route would
		// understate a real per-request binding the day #2365 makes one
		// available here -- and, worse, would keep reading as unbound
		// forever.
		if in.Candidate.Build != "" {
			if in.Candidate.Build != in.NamedBuild {
				return refused(RefusalBuildMismatch,
					fmt.Sprintf("the process that served this request reports build %q, but the receipt would name %q", in.Candidate.Build, in.NamedBuild))
			}
			return Admission{Admitted: true, EdgeBuildBinding: EdgeBuildPresent}
		}
		// Absent. Admitted, because requiring it would refuse every
		// legitimate canary measurement until #2365 -- but RECORDED, so a
		// reader of the receipt can see this measurement was not bound to
		// a replica.
		return Admission{Admitted: true, EdgeBuildBinding: EdgeBuildAbsent}
	default:
		return refused(RefusalNotRouted, fmt.Sprintf("route %q is not a measurement route", in.Route))
	}
	return Admission{Admitted: true, EdgeBuildBinding: EdgeBuildPresent}
}

func admitResponseRoot(in AdmissionInput) Admission {
	if in.ResponseRoot == "" {
		return refused(RefusalEmptyResponseRoot,
			"this operation declares no ResponseRoot, so the presence of its own result cannot be checked")
	}
	if detail := emptyRootDetail("candidate", in.ResponseRoot, in.CandidateSnap); detail != "" {
		return refused(RefusalEmptyResponseRoot, detail)
	}
	return Admission{Admitted: true}
}

// emptyRootDetail returns why this snapshot does not carry a resolved
// result for root, or "" when it does.
func emptyRootDetail(leg, root string, snap Snapshot) string {
	if !snap.DataPresent || snap.Data == nil {
		return fmt.Sprintf("%s returned no data at all", leg)
	}
	data, ok := snap.Data.(map[string]any)
	if !ok {
		return fmt.Sprintf("%s returned a `data` that is not an object (%T)", leg, snap.Data)
	}
	value, present := data[root]
	if !present {
		return fmt.Sprintf("%s returned no %q field: the operation's own result is absent, so nothing was resolved", leg, root)
	}
	switch typed := value.(type) {
	case nil:
		return fmt.Sprintf("%s returned %q = null: with no other answer to compare, a null root proves nothing", leg, root)
	case map[string]any:
		if len(typed) == 0 {
			return fmt.Sprintf("%s returned %q as an empty object", leg, root)
		}
		// An object carrying only __typename resolved no actual fields.
		// gqlgen adds __typename to every selection set, so this shape is
		// what a resolver returning nothing looks like on the wire
		// (reproduced: it was admitted).
		if len(typed) == 1 {
			if _, only := typed["__typename"]; only {
				return fmt.Sprintf("%s returned %q carrying only __typename: no field of the operation's own result resolved", leg, root)
			}
		}
		// A non-empty object with real fields: admissible.
		return ""
	case []any:
		// An empty LIST is a legitimate result -- "this org has no feature
		// flags" is a real answer, and refusing it would make the
		// instrument unable to prove any operation over empty data. An
		// empty OBJECT is different: it means the resolver produced no
		// fields at all.
		return ""
	default:
		// EVERYTHING ELSE IS REFUSED. This case used to enumerate the
		// scalar types it knew -- string, float64, bool, int, int64 --
		// and json.Number was not among them, so `{"data":{"root":0}}`
		// fell through to an admitting default. Testing proved it end to end:
		// the run wrote a receipt that real PostgreSQL accepted for
		// enablement.
		//
		// That is this design's own lesson inside its own file. A switch whose
		// default admits is a blacklist, and the decoder produces
		// json.Number precisely because decodeWithNumbers asks it to --
		// so the one type this code was guaranteed to meet was the one
		// type the list omitted.
		//
		// Every registered operation's root is an object or a list.
		// Anything else is refused on arrival, named by its Go type, and
		// a type nobody has imagined yet is refused too.
		return fmt.Sprintf("%s returned %q as a %T: no registered operation has a scalar root, and only an object or a list can be one", leg, root, typed)
	}
}
