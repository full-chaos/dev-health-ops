package authconfig

import (
	"strings"
	"testing"
)

func samlEnv(raw string, settings bool) map[string]string {
	env := baseEnv()
	if settings {
		env[EnvAppBaseURL] = "https://app.example.test"
		env[EnvSettingsEncryptionKey] = strings.Repeat("sso-fernet-test-key-", 2)
	}
	if raw != "-" {
		env[EnvSSOSAML] = raw
	}
	return env
}

func TestSAMLSwitchDecidesWithTheSettings(t *testing.T) {
	cases := []struct {
		raw      string
		settings bool
		state    SAMLSwitch
		enabled  bool
	}{
		{"-", true, SAMLSwitchUnset, true},
		{"", true, SAMLSwitchUnset, true},
		{" ", true, SAMLSwitchUnset, true},
		{"-", false, SAMLSwitchUnset, false},
		{"true", true, SAMLSwitchOn, true},
		{"true", false, SAMLSwitchOn, false},
		{"false", true, SAMLSwitchOff, false},
		{" false ", true, SAMLSwitchOff, false},
	}
	for _, tc := range cases {
		cfg, err := Load(Spec{LookupEnv: lookupFrom(samlEnv(tc.raw, tc.settings))})
		if err != nil {
			t.Fatalf("%q settings=%v: %v", tc.raw, tc.settings, err)
		}
		if cfg.SSO.SAML != tc.state {
			t.Errorf("%q settings=%v: switch = %q, want %q", tc.raw, tc.settings, cfg.SSO.SAML, tc.state)
		}
		if got := cfg.SSO.SAMLEnabled(); got != tc.enabled {
			t.Errorf("%q settings=%v: SAMLEnabled = %v, want %v", tc.raw, tc.settings, got, tc.enabled)
		}
	}
}

// A value that is not "true" or "false" refuses the start, as strictBool does for the other switches.
func TestSAMLSwitchRefusesAnyOtherValue(t *testing.T) {
	for _, raw := range []string{"yes", "TRUE", "1", "off"} {
		_, err := Load(Spec{LookupEnv: lookupFrom(samlEnv(raw, true))})
		if err == nil {
			t.Fatalf("%q was accepted", raw)
		}
		if want := EnvSSOSAML + ` must be "true" or "false"`; !strings.Contains(err.Error(), want) {
			t.Errorf("%q: error %q does not name the switch", raw, err)
		}
		if strings.Contains(err.Error(), raw) {
			t.Errorf("%q: the error quotes the value: %q", raw, err)
		}
	}
}
