package postgres

import (
	"slices"
	"testing"
)

func TestMintTriggerFunctionSignatureIsAValidRequiredFunction(t *testing.T) {
	if !validFunctionSignature(MintSyncManualTriggerFunction) {
		t.Fatalf("%q is refused by validFunctionSignature", MintSyncManualTriggerFunction)
	}
	for _, signature := range []string{"name(text[])", "name(text, text[], uuid)"} {
		if !validFunctionSignature(signature) {
			t.Errorf("%q is refused", signature)
		}
	}
	for _, signature := range []string{"name(text[][])", "name([])", "name(text[]x)", "name(text)[]"} {
		if validFunctionSignature(signature) {
			t.Errorf("%q is accepted", signature)
		}
	}
}

// The two roles whose code mints a trigger (go-api's sync and backfill routes, the scheduler's webhook and initial
// backfill) require EXECUTE on the function; no other runtime role may hold it.
func TestOnlyTheAPIAndCoordinatorPosturesRequireTheMintTriggerFunction(t *testing.T) {
	for name, posture := range map[string]RolePosture{
		"api":                    APIPostureFor(false, false),
		"api, sessions, roles":   APIPostureFor(true, true),
		"api, reduced org grant": ReducedOrgAuthPosture(APIPostureFor(true, true)),
		"coordinator":            coordinatorPosture(),
	} {
		if !slices.Contains(posture.RequiredFunctions, MintSyncManualTriggerFunction) {
			t.Errorf("%s posture does not require %s", name, MintSyncManualTriggerFunction)
		}
	}
	for name, posture := range map[string]RolePosture{
		"domain":    domainPosture(),
		"queue":     queuePosture(),
		"query-api": QueryAPIPosture(),
	} {
		if slices.Contains(posture.RequiredFunctions, MintSyncManualTriggerFunction) {
			t.Errorf("%s posture requires %s", name, MintSyncManualTriggerFunction)
		}
	}
}
