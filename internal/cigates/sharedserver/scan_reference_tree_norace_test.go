//go:build !race

package sharedserver_test

import (
	"path/filepath"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The race legs skip this cell: there the reference scan of the tree alone takes minutes.
func TestScanMatchesTheReferenceOnTheTree(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	requireReferenceResult(t, filepath.Join(root, "internal"))
}
