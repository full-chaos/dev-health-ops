package apiservice

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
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

// With AUTH_SSO_DOMAIN_PROOFS unset, empty or false (the default) go-api builds no client and registers none of the four SSO
// domain proof routes; true (with the sessions proxy) registers all four, so the cell can see them.
func TestSSODomainRoutesAreUnregisteredWithTheSwitchUnsetOrFalse(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://u:p@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	domainRoutes := func(value *string) int {
		values := map[string]string{"AUTH_PROXY_URL": "http://auth-service:8095", "AUTH_PROXY_SESSIONS": "true"}
		if value != nil {
			values[SSODomainProofsEnv] = *value
		}
		lookup := usersOwnedLookup(values)
		proxy, err := ParseAuthProxyConfig(lookup)
		if err != nil {
			t.Fatalf("proxy config: %v", err)
		}
		client := ssoDomainsClient(proxy, ParseSSODomainProofs(lookup, proxy, quietLogger()), nil, quietLogger())
		count := 0
		for _, route := range Routes(Deps{Pool: pool, Guard: policy.NewGuard(nil, quietLogger()), ClickHouse: nilConn{}, SSODomains: client}, quietLogger()) {
			if strings.HasPrefix(route.Pattern, "/api/v1/auth/sso/domains") {
				count++
			}
		}
		return count
	}
	empty, off := "", "false"
	for name, value := range map[string]*string{"unset": nil, "empty": &empty, "false": &off} {
		if got := domainRoutes(value); got != 0 {
			t.Errorf("%s: %d SSO domain proof routes registered, want 0", name, got)
		}
	}
	on := "true"
	if got := domainRoutes(&on); got != 4 {
		t.Fatalf("true: %d SSO domain proof routes registered, want 4 (the cell cannot see the routes)", got)
	}
}

// A value that is neither true nor false ticks devhealth_api_sso_domain_proof_switch_ignored_total{value_class="invalid"} once on
// the operator /metrics, and its WARN carries value_class and value_len, never the value; unset, empty, false and true tick
// nothing (product rule 3: WARN + counter, never a start refusal).
func TestSSODomainProofsGarbageValueTicksTheIgnoredCounterAndNeverLogsTheValue(t *testing.T) {
	const series = `devhealth_api_sso_domain_proof_switch_ignored_total{value_class="invalid"}`
	const garbage = "garbage-synthetic-14958"
	proxied := func(value string) map[string]string {
		return map[string]string{SSODomainProofsEnv: value, "AUTH_PROXY_URL": "http://auth-service:8095", "AUTH_PROXY_SESSIONS": "true"}
	}
	for _, values := range []map[string]string{nil, proxied(""), proxied("false"), proxied("true")} {
		before := seriesValue(proxyMetrics(t), series)
		parseSSODomainProofsFor(t, values)
		if delta := seriesValue(proxyMetrics(t), series) - before; delta != 0 {
			t.Errorf("%v: counter delta %v, want 0", values, delta)
		}
	}
	before := seriesValue(proxyMetrics(t), series)
	on, logs := parseSSODomainProofsFor(t, proxied(garbage))
	if delta := seriesValue(proxyMetrics(t), series) - before; on || delta != 1 {
		t.Fatalf("garbage value: on=%v counter delta %v, want off and 1", on, delta)
	}
	if !strings.Contains(logs, "value_class=invalid") || !strings.Contains(logs, "value_len=23") || strings.Contains(logs, garbage) {
		t.Fatalf("garbage value WARN %q, want value_class=invalid and value_len=23 and never the value", logs)
	}
}
