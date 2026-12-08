package authconfig

import "testing"

func TestSSOProvidersOwnedFromLookup(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, " FALSE ": false, "true": true, " True ": true, "1": false, "yes": false, "on": false, "maybe": false} {
		got := SSOProvidersOwnedFromLookup(func(name string) (string, bool) {
			if name != "AUTH_SSO_PROVIDERS_OWNED" {
				return "", false
			}
			return value, value != ""
		})
		if got != want {
			t.Errorf("%q: %v; want %v", value, got, want)
		}
	}
}
