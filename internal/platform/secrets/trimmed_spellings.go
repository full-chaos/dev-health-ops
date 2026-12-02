package secrets

import (
	"strings"
	"unicode"
)

// TrimmedSpellings is each non-blank value and, when it differs, the value with its terminal
// whitespace trimmed (an echo of a credential often drops the final line feed). Pass them as
// values to NewBoundaryWith. The credential used for auth is unchanged.
func TrimmedSpellings(values ...string) []string {
	var out []string
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			continue
		}
		out = append(out, value)
		if trimmed := strings.TrimRightFunc(value, unicode.IsSpace); trimmed != value {
			out = append(out, trimmed)
		}
	}
	return out
}
