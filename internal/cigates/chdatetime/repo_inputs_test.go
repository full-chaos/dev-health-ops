package chdatetime_test

import (
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
)

// Names of the shared repo-input helpers in this package.
func trackRepo(root string) error {
	return cacheinputs.TrackRepo(root)
}

func moduleRootHere(t *testing.T) string {
	t.Helper()
	return cacheinputs.ModuleRootHere(t)
}

func testLogOpens(t *testing.T, args ...string) map[string]bool {
	t.Helper()
	return cacheinputs.OpenedByTestRun(t, args...)
}
