package authconfig

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// Settings of the federated sign-in routes (OIDC, OAuth and SAML). Each
// protocol mounts only when all of its values are present.
const (
	// EnvSSOStateKey is the key the OIDC/OAuth state is derived from. Secret:
	// environment or _FILE only.
	EnvSSOStateKey = "AUTH_SSO_STATE_KEY"
	// EnvAppBaseURL is go-api's public base URL (APP_BASE_URL): the IdP
	// registrations carry it, so the callback and ACS URLs are built from it.
	EnvAppBaseURL = "APP_BASE_URL"
	// EnvSettingsEncryptionKey and EnvSettingsEncryptionSalt are go-api's
	// provider-secret key and salt (SETTINGS_ENCRYPTION_KEY/_SALT). The key is
	// a secret: environment or _FILE only.
	EnvSettingsEncryptionKey  = "SETTINGS_ENCRYPTION_KEY"
	EnvSettingsEncryptionSalt = "SETTINGS_ENCRYPTION_SALT"
	// EnvSSOJIT lets a federated sign-in join a known account to the provider's
	// organization and create a new account. A provider row must allow it too
	// (auto_provision_users).
	EnvSSOJIT = "AUTH_SSO_JIT"
	// EnvSSOSAML is the SAML sign-in switch: "true" mounts the SAML routes when
	// their settings are present, "false" never mounts them. Unset or empty
	// leaves the settings alone to decide (an image may start before the chart
	// that renders the switch).
	EnvSSOSAML = "AUTH_SSO_SAML"
)

// SAMLSwitch is the state of AUTH_SSO_SAML.
type SAMLSwitch string

// The states of AUTH_SSO_SAML. Unset is the zero value.
const (
	SAMLSwitchUnset SAMLSwitch = ""
	SAMLSwitchOn    SAMLSwitch = "true"
	SAMLSwitchOff   SAMLSwitch = "false"
)

var errBaseURL = errors.New(EnvAppBaseURL + " must be an absolute http(s) URL")

// SSO holds the federated sign-in settings.
type SSO struct {
	StateKey       secrets.Value
	AppBaseURL     string
	EncryptionKey  secrets.Value
	EncryptionSalt string
	// JIT is AUTH_SSO_JIT.
	JIT bool
	// SAML is AUTH_SSO_SAML.
	SAML SAMLSwitch
}

// OIDCEnabled is set when the OIDC and OAuth routes have all three values.
func (s SSO) OIDCEnabled() bool {
	return s.StateKey.Configured() && s.AppBaseURL != "" && s.EncryptionKey.Configured()
}

// SAMLEnabled is set when the SAML switch is not off and the SAML routes have
// the base URL and the key.
func (s SSO) SAMLEnabled() bool {
	return s.SAML != SAMLSwitchOff && s.AppBaseURL != "" && s.EncryptionKey.Configured()
}

func samlSwitch(lookup secrets.LookupEnv) (SAMLSwitch, error) {
	switch strings.TrimSpace(valueOf(lookup, EnvSSOSAML)) {
	case "":
		return SAMLSwitchUnset, nil
	case "true":
		return SAMLSwitchOn, nil
	case "false":
		return SAMLSwitchOff, nil
	}
	return "", fmt.Errorf("%s must be \"true\" or \"false\"", EnvSSOSAML)
}

func ssoSettings(lookup secrets.LookupEnv) (SSO, error) {
	state, _, err := secrets.ResolveSecret(EnvSSOStateKey, lookup)
	if err != nil {
		return SSO{}, err
	}
	key, _, err := secrets.ResolveSecret(EnvSettingsEncryptionKey, lookup)
	if err != nil {
		return SSO{}, err
	}
	jit, err := strictBool(lookup, EnvSSOJIT)
	if err != nil {
		return SSO{}, err
	}
	saml, err := samlSwitch(lookup)
	if err != nil {
		return SSO{}, err
	}
	out := SSO{JIT: jit, SAML: saml, StateKey: state, EncryptionKey: key, EncryptionSalt: strings.TrimSpace(valueOf(lookup, EnvSettingsEncryptionSalt))}
	if base := strings.TrimRight(strings.TrimSpace(valueOf(lookup, EnvAppBaseURL)), "/"); base != "" {
		parsed, parseErr := url.Parse(base)
		if parseErr != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
			return SSO{}, errBaseURL
		}
		out.AppBaseURL = base
	}
	return out, nil
}
