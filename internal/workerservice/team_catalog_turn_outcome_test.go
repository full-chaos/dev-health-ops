package workerservice

import (
	"errors"
	"fmt"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
)

// A lost turn and a turn that could not be taken stay nonfatal (nil) but are counted as their own outcomes, not as
// native_failed_nonfatal; any other collector error keeps native_failed_nonfatal.
func TestTeamAutoImportCountsTurnLostAndTurnNotAcquired(t *testing.T) {
	for _, cell := range []struct {
		name string
		err  error
		want jobruntime.TeamCatalogOutcome
	}{
		{"lost", fmt.Errorf("team catalog turn (github): %w", providersync.ErrTeamCatalogTurnLost), jobruntime.TeamCatalogOutcomeTurnLost},
		{"not acquired", fmt.Errorf("team catalog turn (github): %w: %w", providersync.ErrTeamCatalogTurnNotAcquired, errors.New("lease wait timed out")), jobruntime.TeamCatalogOutcomeTurnNotAcquired},
		{"control: other error", errors.New("github team catalog walk failed"), jobruntime.TeamCatalogOutcomeNativeFailedNonfatal},
	} {
		t.Run(cell.name, func(t *testing.T) {
			err, observer := runTeamCatalogSnoozeCase(t, cell.err, 0, true)
			if err != nil {
				t.Fatalf("err = %v, want nil (nonfatal)", err)
			}
			wantTeamCatalogOutcome(t, observer, cell.want)
		})
	}
}
