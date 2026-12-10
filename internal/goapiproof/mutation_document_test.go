package goapiproof

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// CHAOS-6803: a proof sends the document to the edge twice (the measured
// request and its control), so a registered mutation would apply its write on
// each. It is refused before any request of the run's own leaves the runner,
// in every serving mode.
func TestRunRefusesADocumentThatIsNotAQueryBeforeSendingAnything(t *testing.T) {
	body := `{"data":{"featureFlags":[]}}`
	for _, tc := range []struct{ name, document, detail string }{
		{"mutation", "mutation Touch { featureFlags { key } }", `kind is "mutation"`},
		{"subscription", "subscription Watch { featureFlags { key } }", "cannot be stated"},
		{"unparseable", "query Broken {", "cannot be stated"},
		{"two operations", "query A { featureFlags { key } } mutation M { featureFlags { key } }", "cannot be stated"},
	} {
		for _, mode := range []string{"canary", "primary", "shadow"} {
			t.Run(tc.name+"/mode="+mode, func(t *testing.T) {
				edge := &fakeEdge{goBody: body}
				runner := newRunner(t, edge, mode)
				runner.Documents["featureFlags"] = tc.document
				runner.Config.GoProofURL = "http://proof.invalid"

				outcomes, _, err := runner.Run(context.Background())
				if !errors.Is(err, ErrNothingMeasured) {
					t.Fatalf("expected ErrNothingMeasured, got %v", err)
				}
				if outcomes[0].RefusalReason != RefusalNotAQueryDocument {
					t.Fatalf("expected %s, got %s (%s)", RefusalNotAQueryDocument, outcomes[0].RefusalReason, outcomes[0].RefusalDetail)
				}
				if outcomes[0].TerminalState != TerminalStateUnsupported {
					t.Fatalf("terminal state %q, want %q: this document cannot be proven, it is not a failed proof", outcomes[0].TerminalState, TerminalStateUnsupported)
				}
				if !strings.Contains(outcomes[0].RefusalDetail, tc.detail) {
					t.Fatalf("refusal detail %q does not say %q", outcomes[0].RefusalDetail, tc.detail)
				}
				// Only the pre-run probe, which carries no document of the run's.
				if len(edge.seen) != 1 || edge.seen[0] != goEdgeControlProbe {
					t.Fatalf("a refused document must send nothing, but the edge saw %v", edge.seen)
				}
			})
		}
	}
}

func TestRunStillProvesAQueryDocument(t *testing.T) {
	body := `{"data":{"featureFlags":[{"key":"a"}]}}`
	edge := &fakeEdge{goBody: body}
	runner := newRunner(t, edge, "canary")
	outcomes, _, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("a query document must still be measured: %v", err)
	}
	if outcomes[0].RefusalReason == RefusalNotAQueryDocument || len(edge.seen) == 0 {
		t.Fatalf("a query document was refused as not-a-query or never sent: %+v", outcomes[0])
	}
}
