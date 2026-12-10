// Command venueplan plans the venue-oracles legs (internal/cigates/venueplan). Standard library only, so a CI leg
// compiles it alone instead of cmd/cigate and its ClickHouse, Postgres and docs dependencies.
package main

import (
	"os"

	"github.com/full-chaos/dev-health-ops/internal/cigates/venueplan"
)

func main() {
	os.Exit(venueplan.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
