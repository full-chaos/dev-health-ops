package scripts_test

import (
	"testing"
)

// Verbatim copies of helpers that live in a sibling package; this package needs them and cannot import another package's _test files.

// repoRoot is rootOf: every script run that finds the repository through it records the repository as test inputs
// (CHAOS-11747).
func repoRoot(t *testing.T) string {
	t.Helper()
	return rootOf(t)
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}
