package devhealth_test

import (
	"fmt"
	"strings"
	"testing"
)

// CHAOS-13360 (child of CHAOS-13351): authService.usersOwnedStage is retired. Phase 4 alone means users owned, so
// the key accepts owned as a no-op at every phase, reads unset and empty as owned, and refuses any other value.

func prodShapeArgs(extra ...string) []string {
	sets := []string{
		"--set", "goApi.enabled=true",
		"--set", "authService.platformRolesOwned=true",
		"--set", "authService.ssoProvidersOwned=true",
	}
	return phaseArgs(4, append(sets, extra...)...)
}

func TestUsersOwnedStageOwnedIsANoOpAtEveryPhase(t *testing.T) {
	t.Parallel()

	for phase := 0; phase <= 4; phase++ {
		t.Run(fmt.Sprintf("phase %d", phase), func(t *testing.T) {
			t.Parallel()

			unset := renderAuthText(t, phaseArgs(phase, "--set", "authService.usersOwnedStage="))
			owned := renderAuthText(t, phaseArgs(phase, "--set", "authService.usersOwnedStage=owned"))
			if unset != owned {
				t.Fatalf("phase %d: the render with the key unset differs from the render with owned", phase)
			}
		})
	}
}

func TestUsersOwnedStageRefusesEveryOtherValue(t *testing.T) {
	t.Parallel()

	for _, bad := range []string{"goApi", "notowned"} {
		t.Run(bad, func(t *testing.T) {
			t.Parallel()

			_, out, err := renderAuth(t, phaseArgs(4, "--set", "authService.usersOwnedStage="+bad)...)
			if err == nil {
				t.Fatalf("stage %q rendered", bad)
			}
			if !strings.Contains(out, "usersOwnedStage") || !strings.Contains(out, "owned") {
				t.Fatalf("stage %q: the refusal does not name usersOwnedStage and owned: %.600s", bad, out)
			}
		})
	}
}

func TestProdShapeRendersTheSameWithTheKeyOwnedOrRemoved(t *testing.T) {
	t.Parallel()

	owned := renderAuthText(t, prodShapeArgs("--set", "authService.usersOwnedStage=owned"))
	removed := renderAuthText(t, prodShapeArgs("--set", "authService.usersOwnedStage=null"))
	if owned != removed {
		t.Fatal("the prod-shape render with usersOwnedStage owned differs from the render with the key removed")
	}
}
