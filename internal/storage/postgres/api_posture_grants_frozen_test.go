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
var mainAPIGrantInputs = map[[2]bool]string{
	{false, false}: "f7cb22d0a38700fa10cbca9d1bb0c4a075d911d1c5d6a9213de9ed8f33d81bac",
	{true, false}:  "9e7a6f450b8426550562bc2b61918147b3f37595ded76324e40c5ff46860b0ea",
	{false, true}:  "039e91600846f5183f7e5c26dde5fe07fe1f53b3ad8650311d756478286fdc3d",
	{true, true}:   "4da395392a103bf732e82bc8114db03a93540c09266065c03358939338481232",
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
