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
// entry, the RequiredSequences), one line each, in order.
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
	return strings.Join(lines, "\n") + "\n"
}

// mainAPIGrantInputs are the sha256 digests of apiGrantInputs(APIPostureFor(sessions, platformRolesOwned)) on ops main
// ae1e234d (before CHAOS-14131), frozen: the River migration's api grants of this build are byte-equal to main's.
// CHAOS-10014 adds one line under every switch, "table sync_run_cancel_requests insert=true update=false delete=false"
// (the admin cancel hand-off); the rest is byte-equal to the earlier digests.
var mainAPIGrantInputs = map[[2]bool]string{
	{false, false}: "1590468d4f553d3b5a5bc178f84d6b2234cc0e6bfb4456b75a4ff1b4371fcb88",
	{true, false}:  "d081e77d22719811d546bf3c4e33e611e27e380b5e86227254cb04905b683559",
	{false, true}:  "ebd8ad84abf4a68a5a0aae9a3f49b204e2e0a67b7fd3900f418dfa80bd09f08c",
	{true, true}:   "deb6bf56690da1785fd45900bf4c1b7a659d635909b494621f2262c6e201b13d",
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
