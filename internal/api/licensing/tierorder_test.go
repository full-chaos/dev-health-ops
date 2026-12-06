package licensing

import (
	"slices"
	"testing"
)

// The admin PATCH's known tier set; auth/org/admin.go:22 holds the twin list, which must change with it.
func TestTierOrderIsCommunityTeamEnterprise(t *testing.T) {
	if want := []string{"community", "team", "enterprise"}; !slices.Equal(TierOrder, want) {
		t.Fatalf("TierOrder = %v, want %v", TierOrder, want)
	}
}
