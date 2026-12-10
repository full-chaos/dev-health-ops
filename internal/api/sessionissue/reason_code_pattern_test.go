package sessionissue

import (
	"net/http"
	"strings"
	"testing"
)

func TestRefusalInReadsReasonCodesByTheWireSchemaPattern(t *testing.T) {
	doc := func(code string) []byte {
		return []byte(`{"schema_version":"error.v1","status":403,"reason_code":"` + code + `"}`)
	}
	for name, tc := range map[string]struct {
		code   string
		refuse bool
	}{
		"a digit":       {"sso_domain_v2_not_found", true},
		"three chars":   {"abc", true},
		"64 chars":      {"a" + strings.Repeat("b", 63), true},
		"plain":         {"not_entitled", true},
		"one char":      {"a", false},
		"two chars":     {"ab", false},
		"65 chars":      {"a" + strings.Repeat("b", 64), false},
		"leading digit": {"2fa_required", false},
		"uppercase":     {"Not_entitled", false},
		"dash":          {"not-entitled", false},
		"leading under": {"_not_entitled", false},
	} {
		t.Run(name, func(t *testing.T) {
			got := refusalIn(http.StatusForbidden, doc(tc.code))
			if !tc.refuse {
				if got != nil {
					t.Fatalf("refusalIn(%q) = %+v, want nil (not an error.v1 reason code)", tc.code, got)
				}
				return
			}
			if got == nil || got.Status != http.StatusForbidden || got.Reason != tc.code {
				t.Fatalf("refusalIn(%q) = %+v, want the refusal with that reason", tc.code, got)
			}
		})
	}
}
