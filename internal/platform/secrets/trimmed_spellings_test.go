package secrets

import (
	"slices"
	"testing"
)

func TestTrimmedSpellingsAddsTheRightTrimmedValue(t *testing.T) {
	got := TrimmedSpellings("syn-token\n", "syn-plain", " \t", "")
	if want := []string{"syn-token\n", "syn-token", "syn-plain"}; !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}
