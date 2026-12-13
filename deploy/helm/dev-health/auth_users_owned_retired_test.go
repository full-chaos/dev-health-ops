package devhealth_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Phase 4 alone means users owned. authService.usersOwnedStage is retired: the chart refuses the key present with any
// value, with or without the schema check, and an absent key renders at every phase.

const usersOwnedStageRefusal = "authService.usersOwnedStage is retired: remove the key"

func TestUsersOwnedStageKeyIsRefusedWithAnyValue(t *testing.T) {
	t.Parallel()

	for _, c := range []struct {
		name string
		sets []string
	}{
		{"owned", []string{"--set", "authService.usersOwnedStage=owned"}},
		{"empty string", []string{"--set", "authService.usersOwnedStage="}},
		{"other string", []string{"--set", "authService.usersOwnedStage=goApi"}},
		{"false", []string{"--set", "authService.usersOwnedStage=false"}},
		{"zero", []string{"--set", "authService.usersOwnedStage=0"}},
		{"empty list", []string{"--set-json", "authService.usersOwnedStage=[]"}},
		{"empty map", []string{"--set-json", "authService.usersOwnedStage={}"}},
		{"null", []string{"--set-json", "authService.usersOwnedStage=null"}},
	} {
		for _, skip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s skip schema %v", c.name, skip), func(t *testing.T) {
				t.Parallel()

				args := phaseArgs(4, c.sets...)
				if skip {
					args = append(args, "--skip-schema-validation")
				}
				_, out, err := renderAuth(t, args...)
				if err == nil {
					t.Fatalf("the key with value %q rendered", c.name)
				}
				if !strings.Contains(out, usersOwnedStageRefusal) {
					t.Fatalf("the refusal does not say the key is retired: %.600s", out)
				}
			})
		}
	}
}

func TestUsersOwnedStageKeyIsRefusedAsNullInAValuesFile(t *testing.T) {
	t.Parallel()

	for _, v := range []string{"null", "~", ""} {
		for _, skip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%q skip schema %v", v, skip), func(t *testing.T) {
				t.Parallel()

				path := filepath.Join(t.TempDir(), "values.yaml")
				if err := os.WriteFile(path, []byte("authService:\n  usersOwnedStage: "+v+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				args := phaseArgs(4, "-f", path)
				if skip {
					args = append(args, "--skip-schema-validation")
				}
				_, out, err := renderAuth(t, args...)
				if err == nil || !strings.Contains(out, usersOwnedStageRefusal) {
					t.Fatalf("the key as %q in a values file rendered or gave another refusal: err=%v %.600s", v, err, out)
				}
			})
		}
	}
}

func TestUsersOwnedStageKeyIsRefusedBelowPhase4(t *testing.T) {
	t.Parallel()

	for phase := 0; phase <= 3; phase++ {
		t.Run(fmt.Sprintf("phase %d", phase), func(t *testing.T) {
			t.Parallel()

			_, out, err := renderAuth(t, phaseArgs(phase, "--set", "authService.usersOwnedStage=owned", "--skip-schema-validation")...)
			if err == nil || !strings.Contains(out, usersOwnedStageRefusal) {
				t.Fatalf("phase %d with the key rendered or gave another refusal: err=%v %.600s", phase, err, out)
			}
		})
	}
}

func TestUsersOwnedStageKeyAbsentRendersAtEveryPhase(t *testing.T) {
	t.Parallel()

	for phase := 0; phase <= 4; phase++ {
		t.Run(fmt.Sprintf("phase %d", phase), func(t *testing.T) {
			t.Parallel()

			renderAuthText(t, phaseArgs(phase))
		})
	}
}
