package postgres

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

// apiGrantInputs renders the part of an api posture that internal/rivermigrate postureGrants turns into the River
// migration's grants (rivermigrate.go postureGrants: each RequiredTables entry's name and 3 flags, each ColumnScoped
// entry, the RequiredSequences, the RequiredFunctions), one line each, in order.
func apiGrantInputs(posture RolePosture) string {
	var lines []string
	for _, table := range posture.RequiredTables {
		lines = append(lines, fmt.Sprintf("table %s insert=%t update=%t delete=%t", table.TableName, table.AllowInsert, table.AllowUpdate, table.AllowDelete))
	}
	for _, column := range posture.ColumnScoped {
		lines = append(lines, fmt.Sprintf("column %s.%s %s", column.TableName, column.ColumnName, column.Privilege))
	}
	for _, sequence := range posture.RequiredSequences {
		lines = append(lines, "sequence "+sequence)
	}
	for _, function := range posture.RequiredFunctions {
		lines = append(lines, "function "+function)
	}
	return strings.Join(lines, "\n") + "\n"
}

// mainAPIGrantInputs are the sha256 digests of apiGrantInputs(APIPostureFor(sessions, platformRolesOwned)) on ops main
// ae1e234d (before CHAOS-14131), frozen: the River migration's api grants of this build are byte-equal to main's.
// CHAOS-10014 adds one line under every switch, "table sync_run_cancel_requests insert=true update=false delete=false"
// (the admin cancel hand-off); the rest is byte-equal to the earlier digests.
// CHAOS-11730 adds one line under every switch, "table org_deletion_records insert=true update=false delete=false"
// (the org deletion record); the rest is byte-equal to the CHAOS-10014 digests.
// CHAOS-10161 adds one last line under every switch, "function " + MintSyncManualTriggerFunction (EXECUTE on the
// manual-trigger definer function); the rest is byte-equal to the CHAOS-11730 digests.
// CHAOS-14911 adds one line under every switch, "table organization_tier_intents insert=true update=true delete=false"
// (the tier intent queue of AUTH_ORG_WRITES_OWNED); the rest is byte-equal to the CHAOS-10161 digests.
var mainAPIGrantInputs = map[[2]bool]string{
	{false, false}: "67b95321a6ff2d5f715febd3961e4f3185acb0ab599806ecd73def0fb87b7784",
	{true, false}:  "1241324a6a301290af80f27d8655606c92f9d887c66fb8eecc507e9b8a24163f",
	{false, true}:  "821804a9cf250ba90aad900f5109dd9d143a9a929246864bc3c0d8f6254a7d9c",
	{true, true}:   "e4a174c2436365de26c5f5e6d2611e6c483dc5c6318653bc68a692e82a9eeee5",
}

// mainSSOProvidersGrant is main's sso_providers line of apiGrantInputs, under every switch.
const mainSSOProvidersGrant = "table sso_providers insert=false update=true delete=true"

// CHAOS-14131 step 1 changes no grant: the inputs the River migration reads from go-api's posture are byte-equal to
// main's frozen digests, under every switch, and its sso_providers grant is main's SELECT + UPDATE + DELETE. The
// retired UPDATE lives only in RetiredTableUpdates, which the migration does not read.
func TestAPIPostureGrantInputsAreByteEqualToMain(t *testing.T) {
	for switches, want := range mainAPIGrantInputs {
		rendered := apiGrantInputs(APIPostureFor(switches[0], switches[1]))
		sum := sha256.Sum256([]byte(rendered))
		if got := hex.EncodeToString(sum[:]); got != want {
			t.Errorf("%v: grant inputs sha256 %s, main %s:\n%s", switches, got, want, rendered)
		}
		if !strings.Contains(rendered, "\n"+mainSSOProvidersGrant+"\n") && !strings.HasPrefix(rendered, mainSSOProvidersGrant+"\n") {
			t.Errorf("%v: no %q line", switches, mainSSOProvidersGrant)
		}
	}
}
