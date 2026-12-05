package authschema

import (
	"slices"
	"testing"
)

func TestImpersonationWriteColumns(t *testing.T) {
	end, start, read := ImpersonationEndColumns(), ImpersonationStartColumns(), ImpersonationLegacyReadColumns()
	if want := []string{"ended_at"}; !slices.Equal(end, want) {
		t.Fatalf("ImpersonationEndColumns = %v, want %v", end, want)
	}
	if want := []string{"id", "admin_user_id", "target_user_id", "target_org_id", "target_role", "created_at", "expires_at"}; !slices.Equal(start, want) {
		t.Fatalf("ImpersonationStartColumns = %v, want %v", start, want)
	}
	if want := []string{"target_user_id", "target_org_id"}; !slices.Equal(read, want) {
		t.Fatalf("ImpersonationLegacyReadColumns = %v, want %v", read, want)
	}
	for _, tc := range []struct {
		privilege, column string
		want              bool
	}{
		{"UPDATE", "ended_at", true},
		{"INSERT", "id", true},
		{"SELECT", "target_org_id", true},
		{"UPDATE", "expires_at", false},
		{"INSERT", "ip_address", false},
		{"SELECT", "ip_address", false},
		{"DELETE", "id", false},
	} {
		if got := isImpersonationWriteColumn(impersonationTable, tc.privilege, tc.column); got != tc.want {
			t.Errorf("%s %s = %v, want %v", tc.privilege, tc.column, got, tc.want)
		}
	}
	if isImpersonationWriteColumn("users", "UPDATE", "ended_at") {
		t.Fatal("isImpersonationWriteColumn does not follow the table")
	}
}

// A security end needs the row's id: the public read pass grants it, not the
// delegated Start's grant.
func TestImpersonationEndFindsItsRowByAReadColumn(t *testing.T) {
	for _, grant := range PublicReadColumns() {
		if grant.Table == impersonationTable {
			if !slices.Contains(grant.Columns, "id") {
				t.Fatalf("PublicReadColumns %s = %v, want id", impersonationTable, grant.Columns)
			}
			return
		}
	}
	t.Fatal("no PublicReadColumns row for the table")
}
