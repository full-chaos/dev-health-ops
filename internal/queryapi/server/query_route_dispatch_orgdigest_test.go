package server

import "testing"

func TestOrgLogDigestHidesIDAndIsStable(t *testing.T) {
	t.Parallel()

	const id = "org-synthetic-1"
	got := orgLogDigest(id)
	if len(got) != 12 || got == id {
		t.Fatalf("digest = %q; want 12 hex chars that are not the id", got)
	}
	if got != orgLogDigest(id) || got == orgLogDigest("org-synthetic-2") {
		t.Fatal("digest must be stable and differ per org")
	}
}
