package postgres

import (
	"reflect"
	"slices"
	"testing"
)

// The primary manifest (the one the River migration grants) does not move, and each manifest readiness accepted before
// is accepted again with EXECUTE on the manual-trigger function and nothing else added.
func TestAcceptMintTriggerFunctionGrantAddsOneFunctionManifestPerAcceptedManifest(t *testing.T) {
	for name, base := range map[string]RolePosture{
		"api":                      APIPostureFor(false, false),
		"api with the reduced org": AcceptReducedOrgAuthGrant(APIPostureFor(true, true)),
		"coordinator":              coordinatorPosture(),
	} {
		before := clonePostureForCompare(base)
		accepted := AcceptMintTriggerFunctionGrant(base)
		if !reflect.DeepEqual(base, before) {
			t.Errorf("%s: AcceptMintTriggerFunctionGrant changed its argument", name)
		}
		primary := accepted
		primary.AlsoAccepted = base.AlsoAccepted
		if !reflect.DeepEqual(primary, base) {
			t.Errorf("%s: the primary manifest moved; the River migration would grant something new", name)
		}
		manifests := append([]RolePosture{base}, base.AlsoAccepted...)
		if want := len(base.AlsoAccepted) + len(manifests); len(accepted.AlsoAccepted) != want {
			t.Fatalf("%s: AlsoAccepted holds %d manifests, want %d", name, len(accepted.AlsoAccepted), want)
		}
		if len(base.AlsoAccepted) > 0 && !reflect.DeepEqual(accepted.AlsoAccepted[:len(base.AlsoAccepted)], base.AlsoAccepted) {
			t.Errorf("%s: a manifest accepted before is no longer accepted as it was", name)
		}
		for i, manifest := range manifests {
			got := accepted.AlsoAccepted[len(base.AlsoAccepted)+i]
			want := manifest
			want.AlsoAccepted = nil
			want.RequiredFunctions = append(slices.Clone(manifest.RequiredFunctions), MintSyncManualTriggerFunction)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: manifest %d with the function is not the manifest plus EXECUTE on %s", name, i, MintSyncManualTriggerFunction)
			}
		}
	}
}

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

func clonePostureForCompare(posture RolePosture) RolePosture {
	out := posture
	out.RequiredTables = slices.Clone(posture.RequiredTables)
	out.ColumnScoped = slices.Clone(posture.ColumnScoped)
	out.RequiredFunctions = slices.Clone(posture.RequiredFunctions)
	out.AlsoAccepted = nil
	for _, other := range posture.AlsoAccepted {
		out.AlsoAccepted = append(out.AlsoAccepted, clonePostureForCompare(other))
	}
	return out
}
