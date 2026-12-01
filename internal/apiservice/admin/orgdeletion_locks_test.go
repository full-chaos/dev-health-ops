package admin

import (
	"strings"
	"testing"
)

// CHAOS-10867: with AUTH_PROXY_ORG_PROVISIONING and AUTH_USERS_OWNED on, the api role holds no UPDATE on org_invites and
// memberships, and FOR UPDATE and FOR NO KEY UPDATE need it (PostgreSQL asks UPDATE on the locked table). The purge locks those
// rows FOR SHARE, which needs SELECT and still waits for any writer; organizations keeps its column UPDATE and its lock.
func TestOrgDeletionLocksTakeNoUpdateLockOnTheAuthChildTables(t *testing.T) {
	var children, others int
	for _, sql := range orgDeletionLockSQL {
		switch {
		case strings.Contains(sql, "FROM org_invites") || strings.Contains(sql, "FROM memberships"):
			children++
			if strings.Contains(sql, "UPDATE") || !strings.HasSuffix(sql, " FOR SHARE") || !strings.Contains(sql, "ORDER BY id") {
				t.Errorf("%q: want an ORDER BY id FOR SHARE lock", sql)
			}
		case strings.Contains(sql, "FROM organizations"):
			others++
			if !strings.HasSuffix(sql, " FOR NO KEY UPDATE") {
				t.Errorf("%q: the organization lock is FOR NO KEY UPDATE", sql)
			}
		default:
			t.Errorf("%q: an unknown purge lock", sql)
		}
	}
	if children != 2 || others != 1 || len(orgDeletionLockSQL) != 3 {
		t.Errorf("purge locks = %d child, %d organization, want 2 and 1 (in the auth lock order: organization, invites, memberships)", children, others)
	}
	if !strings.Contains(orgDeletionLockSQL[0], "organizations") || !strings.Contains(orgDeletionLockSQL[1], "org_invites") || !strings.Contains(orgDeletionLockSQL[2], "memberships") {
		t.Errorf("purge lock order = %q, want organization, invites, memberships", orgDeletionLockSQL)
	}
}
