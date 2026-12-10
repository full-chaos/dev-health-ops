package retiredcredentialnames

import "github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"

// Names of the shared repo-input helpers in this package.
var (
	trackRepoHere  = cacheinputs.TrackRepoHere
	moduleRootHere = cacheinputs.ModuleRootHere
	testLogOpens   = cacheinputs.OpenedByTestRun
)
