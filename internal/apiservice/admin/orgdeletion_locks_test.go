package admin

import (
	"strings"
	"testing"
)

// CHAOS-10867: under the reduced api grant (AUTH_PROXY_ORG_PROVISIONING with AUTH_USERS_OWNED) the role holds no UPDATE on
// org_invites and memberships, and every row-lock strength (FOR UPDATE, NO KEY UPDATE, SHARE, KEY SHARE) needs UPDATE on a column
// of the locked table. The reduced purge locks the organization row only; the switches off keep today's three locks.
func TestOrgDeletionReducedLocksTouchOnlyTheOrganizationRow(t *testing.T) {
	if len(orgDeletionReducedLockSQL) != 1 || orgDeletionReducedLockSQL[0] != "SELECT 1 FROM organizations WHERE id = $1 FOR NO KEY UPDATE" {
		t.Errorf("reduced purge locks = %q, want the organization FOR NO KEY UPDATE lock only", orgDeletionReducedLockSQL)
	}
	if len(orgDeletionLockSQL) != 3 || !strings.Contains(orgDeletionLockSQL[0], "FROM organizations") ||
		!strings.Contains(orgDeletionLockSQL[1], "FROM org_invites") || !strings.Contains(orgDeletionLockSQL[2], "FROM memberships") {
		t.Errorf("purge locks = %q, want organization, invites, memberships (today's path)", orgDeletionLockSQL)
	}
	if strings.Contains(orgDeletionMembershipCountSQL, "FOR ") || !strings.HasPrefix(orgDeletionMembershipCountSQL, "SELECT count(*) FROM memberships") {
		t.Errorf("the membership count %q is not a plain SELECT count", orgDeletionMembershipCountSQL)
	}
}
