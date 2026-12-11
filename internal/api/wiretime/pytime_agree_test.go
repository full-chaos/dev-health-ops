package wiretime

import (
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/pytime"
)

// TestWireTimeAgreesWithPytime holds both spellings equal to the bytes pytime wrote until pytime's writers go.
func TestWireTimeAgreesWithPytime(t *testing.T) {
	zone := time.FixedZone("minus0300", -3*3600)
	for _, at := range []time.Time{
		time.Date(2026, 12, 11, 15, 9, 11, 0, time.UTC),
		time.Date(2026, 12, 11, 15, 9, 11, 7_000, time.UTC),
		time.Date(2026, 12, 11, 12, 9, 11, 123_456_789, zone),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC),
	} {
		if got, want := UTCZ(at), pytime.Pydantic(pytime.UTC(at)); got != want {
			t.Errorf("%v: UTCZ %q, pytime.Pydantic %q", at, got, want)
		}
		if got, want := UTCPlus0000(at), pytime.ISOFormat(at); got != want {
			t.Errorf("%v: UTCPlus0000 %q, pytime.ISOFormat %q", at, got, want)
		}
		if got, want := UTCNaive(at), pytime.Pydantic(pytime.DateTime{Time: at.UTC()}); got != want {
			t.Errorf("%v: UTCNaive %q, pytime.Pydantic naive %q", at, got, want)
		}
	}
}
