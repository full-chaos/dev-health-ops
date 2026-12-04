package testopsrisk

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

// CHAOS-13814: a request with no repository or team scope must send the same two
// statements as before the scope existed. The digests are of the statement text at
// 84d6c394e2, taken before the scope clause was written. The daily digest moved once, for CHAOS-14387: the release-confidence
// subquery also reads four factors of factors_json and counts the rows whose factor is unknown (no scope clause changed); it moved again for
// CHAOS-14847: it also reads the three report-run keys of factors_json and sums them (no scope clause changed).
func TestStatementsWithNoScopeKeepTheirBaseText(t *testing.T) {
	for name, tc := range map[string]struct{ text, want string }{
		"daily":    {dailyQuery, "dd42abeb974bb9232c01e83c27bc7ac2143d08840044e13c8149647a460c0a40"},
		"quadrant": {quadrantQuery, "b9e78238cc58064c8aa5fabbdbd928d4cc95566c11eda743f4c1cbac0f9cde7e"},
	} {
		sum := sha256.Sum256([]byte(tc.text))
		if got := hex.EncodeToString(sum[:]); got != tc.want {
			t.Errorf("%s statement digest = %s, want %s", name, got, tc.want)
		}
	}
}
