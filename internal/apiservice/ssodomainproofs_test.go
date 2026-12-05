package apiservice

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func parseSSODomainProofsFor(t *testing.T, values map[string]string) (bool, string) {
	t.Helper()
	lookup := usersOwnedLookup(values)
	proxy, err := ParseAuthProxyConfig(lookup)
	if err != nil {
		t.Fatalf("proxy config: %v", err)
	}
	logs := &bytes.Buffer{}
	return ParseSSODomainProofs(lookup, proxy, slog.New(slog.NewTextHandler(logs, nil))), logs.String()
}

// AUTH_SSO_DOMAIN_PROOFS for go-api: unset, empty or false is off and silent; true with the sessions proxy is on; any other
// value is a WARN and off (product rule 3: no start is refused for a config fault).
func TestSSODomainProofsSwitchParse(t *testing.T) {
	for _, values := range []map[string]string{nil, {SSODomainProofsEnv: ""}, {SSODomainProofsEnv: "false"}} {
		if on, logs := parseSSODomainProofsFor(t, values); on || logs != "" {
			t.Errorf("%v: on=%v logs=%q, want off and silent", values, on, logs)
		}
	}
	for _, value := range []string{"maybe", "yes", "1", "on"} {
		on, logs := parseSSODomainProofsFor(t, map[string]string{SSODomainProofsEnv: value, "AUTH_PROXY_URL": "http://auth-service:8095", "AUTH_PROXY_SESSIONS": "true"})
		if on || !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, SSODomainProofsEnv) {
			t.Errorf("%q: on=%v logs=%q, want off and a WARN naming %s", value, on, logs, SSODomainProofsEnv)
		}
	}
	on, logs := parseSSODomainProofsFor(t, map[string]string{SSODomainProofsEnv: "true", "AUTH_PROXY_URL": "http://auth-service:8095", "AUTH_PROXY_SESSIONS": "true"})
	if !on || logs != "" {
		t.Fatalf("true with the sessions proxy: on=%v logs=%q, want on and silent", on, logs)
	}
}

// On without AUTH_PROXY_SESSIONS (go-api reaches auth-service with the workload token that aggregate builds): one WARN
// naming AUTH_PROXY_SESSIONS, and off.
func TestSSODomainProofsSwitchWithoutSessionsProxyWarnsAndStaysOff(t *testing.T) {
	on, logs := parseSSODomainProofsFor(t, map[string]string{SSODomainProofsEnv: "true"})
	if on || !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "AUTH_PROXY_SESSIONS") || strings.Count(logs, "level=WARN") != 1 {
		t.Fatalf("no sessions proxy: on=%v logs=%q, want off and one WARN naming AUTH_PROXY_SESSIONS", on, logs)
	}
}
