package daily

import (
	"context"
	"errors"
	"slices"
	"testing"
)

// excludeTestopsTestGenerationShape is the generation of a `metrics daily-start --exclude-family testops_test` run: the manual
// daily prefix, the marker xt- and 16 hex digits (CHAOS-13902).
const excludeTestopsTestGenerationShape = "manual-daily:xt-00000000000000a1"

// A run started with --exclude-family testops_test computes every family but testops_test, in either phase; testops_risk stays.
// A finalize redrive appends to the stored generation, so a redriven run keeps the scope.
func TestAPartitionOfAnExcludeTestopsTestRunComputesEveryFamilyButTestopsTest(t *testing.T) {
	every := []string{"cicd", "compounding_risk", "testops_pipeline", "testops_risk", "testops_test"}
	but := []string{"cicd", "compounding_risk", "testops_pipeline", "testops_risk"}
	for _, tc := range []struct {
		generation string
		want       []string
	}{
		{"manual-daily:00000000000000a1", every},
		{excludeTestopsTestGenerationShape, but},
		{excludeTestopsTestGenerationShape + "#finalize-redrive:range-nonce-13902", but},
	} {
		var computed []string
		store := terminalPartitionStore()
		store.run.Generation = tc.generation
		handler := terminalPartitionHandler(t, store)
		pre := map[string]NativeFamilyExecutor{}
		for _, name := range []string{"cicd", "testops_pipeline", "testops_test", "testops_risk"} {
			pre[name] = recordingNativeFamily{name: name, computed: &computed}
		}
		if err := handler.SetNativeFamilies(pre); err != nil {
			t.Fatal(err)
		}
		if err := handler.SetPostBridgeNativeFamilies(map[string]NativeFamilyExecutor{
			"compounding_risk": recordingNativeFamily{name: "compounding_risk", computed: &computed},
		}); err != nil {
			t.Fatal(err)
		}
		if err := handler.Work(context.Background(), executionAtAttempt(1, 5)); err != nil {
			t.Fatalf("%s: Work = %v", tc.generation, err)
		}
		slices.Sort(computed)
		if !slices.Equal(computed, tc.want) || store.partitionCompletions != 1 {
			t.Errorf("%s: computed %v (completions %d), want %v and one completion", tc.generation, computed, store.partitionCompletions, tc.want)
		}
	}
}

// The zero-row check of a run that excludes testops_test does not judge testops_test (the run wrote none of its rows); it still
// judges every family the run computed.
func TestTheZeroRowCheckOfAnExcludeTestopsTestRunDoesNotJudgeTestopsTest(t *testing.T) {
	for _, flagged := range [][]string{{"testops_test"}, {"cicd", "testops_test"}} {
		store := terminalPartitionStore()
		store.run.Generation = excludeTestopsTestGenerationShape
		handler := terminalPartitionHandler(t, store)
		handler.SetSourceDataChecker(familiesSourceDataChecker{families: flagged})
		observer := &windowZeroRowsObserver{}
		handler.SetZeroRowsObserver(observer)
		err := handler.Work(context.Background(), executionAtAttempt(1, 5))
		if !slices.Contains(flagged, "cicd") {
			if err != nil || store.partitionCompletions != 1 || store.permanentFailures != 0 || len(observer.families) != 0 {
				t.Errorf("flagged %v: Work = %v, completions %d, permanent %d, observed %v; want a completed partition",
					flagged, err, store.partitionCompletions, store.permanentFailures, observer.families)
			}
			continue
		}
		if !errors.Is(err, ErrZeroRowsWithSourceData) || !slices.Equal(observer.families, []string{"cicd"}) {
			t.Errorf("flagged %v: Work = %v, observed %v; want the zero-row failure of cicd only", flagged, err, observer.families)
		}
	}
}

// Unlike a testops window run, a run that excludes testops_test owns its finalize: the retraction runs (it skips the table of
// testops_test itself) and so do the finalize families, with the generation that scopes the retraction.
func TestTheFinalizeOfAnExcludeTestopsTestRunRetractsAndRunsItsFamilies(t *testing.T) {
	defer restoreRecognisedFinalizeFamilies(pythonRecognisedFinalizeFamilies)
	pythonRecognisedFinalizeFamilies = []string{"ic_finalize"}
	var order []string
	store := staleKeyRetractionStore()
	store.finalizeClaim.Run.Generation = excludeTestopsTestGenerationShape
	store.run.Generation = excludeTestopsTestGenerationShape
	retractor := &recordingRetractor{order: &order}
	handler := staleKeyRetractionFinalize(t, store, retractor, &order)
	if err := handler.Work(context.Background(), finalizeExecution()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{"retraction", "family"}) {
		t.Errorf("the finalize ran %v, want [retraction family]", order)
	}
	if len(retractor.runs) != 1 || retractor.runs[0].Generation != excludeTestopsTestGenerationShape {
		t.Errorf("the retraction got %+v, want one run with the generation %s", retractor.runs, excludeTestopsTestGenerationShape)
	}
}
