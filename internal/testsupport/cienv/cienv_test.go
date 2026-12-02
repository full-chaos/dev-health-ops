package cienv

import (
	"strings"
	"testing"
)

// Not parallel: t.Setenv.
func TestScrubbedDropsEveryNameKeepsTheRestAndExtraWins(t *testing.T) {
	for _, name := range Names {
		t.Setenv(name, "leak")
	}
	t.Setenv("CIENV_KEEP_ME", "1")
	got := map[string]string{}
	for _, kv := range Scrubbed("GO_QUALITY_SELECTION_FILE=pinned") {
		name, value, _ := strings.Cut(kv, "=")
		got[name] = value
	}
	for _, name := range Names {
		if v, ok := got[name]; ok && !(name == "GO_QUALITY_SELECTION_FILE" && v == "pinned") {
			t.Errorf("%s is still in the environment: %q", name, v)
		}
	}
	if got["CIENV_KEEP_ME"] != "1" {
		t.Error("an unrelated variable was dropped")
	}
	if got["GO_QUALITY_SELECTION_FILE"] != "pinned" {
		t.Errorf("extra did not come through: %q", got["GO_QUALITY_SELECTION_FILE"])
	}
}
