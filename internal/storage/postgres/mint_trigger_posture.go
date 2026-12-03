package postgres

// MintSyncManualTriggerFunction is the regprocedure signature of the SECURITY DEFINER function that is the one write
// path of sync_manual_triggers (pgmigrate 0173, CHAOS-10161). The api and coordinator postures require EXECUTE on it.
const MintSyncManualTriggerFunction = "mint_sync_manual_trigger(text, uuid, uuid, text, text, timestamp with time zone, text, " +
	"timestamp with time zone, timestamp with time zone, text[], text[], text, text)"
