package server

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/goapiproof"
)

// It uses only names older than the registration tables, so the same file run at an older commit proves the served
// registry did not change.
func TestServedRegistryIsTheCheckedInCatalog(t *testing.T) {
	path := filepath.Join("..", "..", "..", filepath.FromSlash(goapiproof.DefaultCatalogPath))
	catalogCurrent, _, catalogLegacy, err := goapiproof.LoadOperationCatalogWithKindsAndLegacy(path)
	if err != nil {
		t.Fatalf("load the checked-in catalog: %v", err)
	}
	if served := servedRegistryDigests(t); len(served) == 0 || !reflect.DeepEqual(served, catalogCurrent) {
		t.Errorf("the served registry differs from the checked-in catalog:\n  served:  %v\n  catalog: %v", served, catalogCurrent)
	}
	if !reflect.DeepEqual(legacyDigestsByOperation, catalogLegacy) {
		t.Errorf("legacyDigestsByOperation differs from the checked-in catalog:\n  legacy:  %v\n  catalog: %v", legacyDigestsByOperation, catalogLegacy)
	}
}
