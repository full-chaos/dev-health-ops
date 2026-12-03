package postgres

import "slices"

// MintSyncManualTriggerFunction is the regprocedure signature of the SECURITY DEFINER function that becomes the one
// write path of sync_manual_triggers (CHAOS-10161): the api and coordinator roles get EXECUTE on it, and later lose
// their direct INSERT on the table.
const MintSyncManualTriggerFunction = "mint_sync_manual_trigger(text, uuid, uuid, text, text, timestamp with time zone, text, " +
	"timestamp with time zone, timestamp with time zone, text[], text[], text, text)"

// AcceptMintTriggerFunctionGrant is base with, for base and for each manifest base already accepts, a copy that also
// holds EXECUTE on MintSyncManualTriggerFunction, as further manifests readiness accepts. The River migration grants
// base only, so no grant moves: a binary with this posture stays ready when a later migration hook creates the function
// and grants EXECUTE before its pod is replaced (the posture cache refreshes within its TTL, inside a roll).
func AcceptMintTriggerFunctionGrant(base RolePosture) RolePosture {
	manifests := append([]RolePosture{base}, base.AlsoAccepted...)
	out := base
	out.AlsoAccepted = slices.Clone(base.AlsoAccepted)
	for _, manifest := range manifests {
		out.AlsoAccepted = append(out.AlsoAccepted, withMintTriggerFunction(manifest))
	}
	return out
}

func withMintTriggerFunction(manifest RolePosture) RolePosture {
	manifest.AlsoAccepted = nil
	manifest.RequiredFunctions = append(slices.Clone(manifest.RequiredFunctions), MintSyncManualTriggerFunction)
	return manifest
}
