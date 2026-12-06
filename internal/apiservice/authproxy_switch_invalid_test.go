package apiservice

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
)

// Product rule 3 (D6465): a value of a go-api auth switch that is not a bool never refuses the start. It reads as the
// side that owns the data in prod today: an AUTH_PROXY_* flag reads as on (the routes stay with auth-service), and
// AUTH_ORG_WRITES_OWNED reads as off (go-api writes the organization row), as auth-service reads it.

const garbageSwitchValue = "yes"

const proxyURL = "http://auth-service:8095"

func TestAGarbageOrgWritesSwitchIsOffWithNoStartRefusal(t *testing.T) {
	for _, value := range []string{"yes", "on", "garbage", "2", "1", "t"} {
		cfg, err := ParseAuthProxyConfig(lookupFrom(map[string]string{EnvOrgWritesOwned: value}))
		if err != nil {
			t.Errorf("%q: start refused: %v", value, err)
			continue
		}
		if cfg.OrgWritesOwned {
			t.Errorf("%q: the switch is on, want off (go-api writes the organization row in prod)", value)
		}
	}
}

// go-api and auth-service read AUTH_ORG_WRITES_OWNED to the same value for every input, and neither refuses the start.
func TestGoAPIAndAuthServiceReadTheOrgWritesSwitchAlike(t *testing.T) {
	inputs := []*string{nil}
	for _, value := range []string{"", " ", "true", "TRUE", " True ", "tRuE", "false", "FALSE", "fAlSe", "1", "0", "t", "f", "yes", "on", "garbage"} {
		inputs = append(inputs, &value)
	}
	for _, input := range inputs {
		env := map[string]string{}
		name := "unset"
		if input != nil {
			env[EnvOrgWritesOwned] = *input
			name = *input
		}
		authOn := authconfig.OrgWritesOwnedFromLookup(lookupFrom(env))
		var warned bytes.Buffer
		authconfig.WarnInvalidOwnedSwitches(lookupFrom(env), slog.New(slog.NewTextHandler(&warned, nil)), false, authconfig.EnvOrgWritesOwned)
		cfg, err := ParseAuthProxyConfig(lookupFrom(env))
		if err != nil {
			t.Errorf("%q: go-api refuses the start (%v); auth-service reads on=%v invalid=%v", name, err, authOn, warned.Len() != 0)
			continue
		}
		if cfg.OrgWritesOwned != authOn {
			t.Errorf("%q: go-api reads on=%v, auth-service on=%v", name, cfg.OrgWritesOwned, authOn)
		}
	}
}

func TestAGarbageOrgProvisioningFlagStaysOnWithNoStartRefusal(t *testing.T) {
	for _, value := range []string{garbageSwitchValue, "2"} {
		cfg, err := ParseAuthProxyConfig(lookupFrom(map[string]string{EnvAuthProxyURL: proxyURL, EnvAuthProxyOrgProvisioning: value}))
		if err != nil {
			t.Errorf("%q: start refused: %v", value, err)
			continue
		}
		if !cfg.OrgProvisioningOn() {
			t.Errorf("%q: the switch is off, want on (auth-service writes memberships in prod)", value)
		}
	}
}

func TestAGarbageAggregateFlagStaysOnWithNoStartRefusal(t *testing.T) {
	for _, aggregate := range AuthAggregates {
		t.Run(string(aggregate), func(t *testing.T) {
			env := allOn(proxyURL)
			env[AuthProxyFlagEnv(aggregate)] = garbageSwitchValue
			cfg, err := ParseAuthProxyConfig(lookupFrom(env))
			if err != nil {
				t.Fatalf("start refused: %v", err)
			}
			if !cfg.Enabled(aggregate) {
				t.Errorf("%s is off, want on (auth-service serves it in prod)", AuthProxyFlagEnv(aggregate))
			}
		})
	}
}

// A garbage flag reads as on, so without AUTH_PROXY_URL the start stops on the missing URL (a missing required config),
// and the error names the flag that was read as on, never its value.
func TestAGarbageProxyFlagWithoutTheURLNamesTheFlagAndTheURL(t *testing.T) {
	names := []string{EnvAuthProxyOrgProvisioning, EnvAuthProxyServiceAccountKeys, EnvAuthProxyImpersonation}
	for _, aggregate := range AuthAggregates {
		names = append(names, AuthProxyFlagEnv(aggregate))
	}
	for _, name := range names {
		_, err := ParseAuthProxyConfig(lookupFrom(map[string]string{name: garbageSwitchValue}))
		if err == nil {
			t.Errorf("%s: accepted without %s", name, EnvAuthProxyURL)
			continue
		}
		if !strings.Contains(err.Error(), EnvAuthProxyURL) || !strings.Contains(err.Error(), name+" read as on") || strings.Contains(err.Error(), garbageSwitchValue) {
			t.Errorf("%s: err %q, want %s and %q named, never the value", name, err, EnvAuthProxyURL, name+" read as on")
		}
	}
}

func TestAGarbageServiceAccountKeysFlagStaysOnWithNoStartRefusal(t *testing.T) {
	cfg, err := ParseAuthProxyConfig(lookupFrom(map[string]string{EnvAuthProxyURL: proxyURL, EnvAuthProxyServiceAccountKeys: garbageSwitchValue}))
	if err != nil {
		t.Fatalf("start refused: %v", err)
	}
	if !cfg.ServiceAccountKeysOn() {
		t.Error("the switch is off, want on (auth-service holds the service account keys in prod)")
	}
}

func TestAGarbageImpersonationFlagStaysOnWithNoStartRefusal(t *testing.T) {
	env := map[string]string{EnvAuthProxyURL: proxyURL, AuthProxyFlagEnv(AuthSessions): "true", EnvAuthProxyImpersonation: garbageSwitchValue}
	cfg, err := ParseAuthProxyConfig(lookupFrom(env))
	if err != nil {
		t.Fatalf("start refused: %v", err)
	}
	if !cfg.ImpersonationOn() {
		t.Error("the switch is off, want on (auth-service starts the impersonation session in prod)")
	}
}

// A garbage AUTH_PROXY_SOCIAL never sends the social sign-in to go-api's own path and its copy of the users: the request
// reaches auth-service.
func TestAGarbageSocialFlagStillForwardsSocialLoginToAuthService(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"from":"auth-service"}`)
	})
	env := allOn(stub.URL)
	env[AuthProxyFlagEnv(AuthSocial)] = garbageSwitchValue
	cfg, err := ParseAuthProxyConfig(lookupFrom(env))
	if err != nil {
		t.Fatalf("start refused: %v", err)
	}
	call := proxyCall{http.MethodPost, "/api/v1/auth/social-login", `{"provider": "github", "access_token": "gho_x"}`, false, AuthSocial}
	recorder := httptest.NewRecorder()
	proxyFixture(t, cfg).ServeHTTP(recorder, call.request(t))
	if recorder.Code != http.StatusCreated || recorder.Body.String() != `{"from":"auth-service"}` {
		t.Fatalf("social-login = %d %s, want the auth-service answer", recorder.Code, recorder.Body.String())
	}
	if seen := stub.last(t); seen.method != http.MethodPost || seen.path != "/api/v1/auth/social-login" {
		t.Fatalf("auth-service saw %s %s, want POST /api/v1/auth/social-login", seen.method, seen.path)
	}
}

func switchIgnoredSeries(name string) string {
	return AuthProxySwitchIgnoredMetric + `{name="` + name + `"}`
}

// authSwitchNames are the go-api switches ParseAuthProxyConfig reads, with the side a value that is not a bool reads as.
func authSwitchNames() map[string]bool {
	names := map[string]bool{EnvAuthProxyOrgProvisioning: true, EnvAuthProxyServiceAccountKeys: true, EnvAuthProxyImpersonation: true, EnvOrgWritesOwned: false}
	for _, aggregate := range AuthAggregates {
		names[AuthProxyFlagEnv(aggregate)] = true
	}
	return names
}

// Each garbage switch writes one WARN (name, value_class invalid, value_len, the side it reads as; never the value) and
// ticks devhealth_api_auth_proxy_switch_ignored_total{name} once on the operator /metrics.
func TestEachGarbageAuthSwitchWarnsOnceAndTicksOnce(t *testing.T) {
	const garbage = "garbage-synthetic"
	for name, readsOn := range authSwitchNames() {
		env := allOn(proxyURL)
		env[name] = garbage
		cfg := mustProxyConfig(t, env)
		before := seriesValue(proxyMetrics(t), switchIgnoredSeries(name))
		var out bytes.Buffer
		cfg.WarnInvalidSwitches(context.Background(), slog.New(slog.NewJSONHandler(&out, nil)))
		if delta := seriesValue(proxyMetrics(t), switchIgnoredSeries(name)) - before; delta != 1 {
			t.Errorf("%s: counter delta %v, want 1", name, delta)
		}
		side := "read as off"
		if readsOn {
			side = "read as on"
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 1 || !strings.Contains(lines[0], `"level":"WARN"`) || !strings.Contains(lines[0], `"name":"`+name+`"`) ||
			!strings.Contains(lines[0], `"value_class":"invalid"`) || !strings.Contains(lines[0], `"value_len":17`) ||
			!strings.Contains(lines[0], side) || strings.Contains(out.String(), garbage) {
			t.Errorf("%s: log %q, want one WARN with the name, value_class invalid, value_len 17 and %q, never the value", name, out.String(), side)
		}
	}
}

// A valid value of any switch writes and ticks nothing.
func TestValidAuthSwitchValuesWarnAndTickNothing(t *testing.T) {
	proxyValues := []string{"", " ", "true", "false", "1", "0", "t", "f", "TRUE", "False"}
	orgWritesValues := []string{"", " ", "true", "TRUE", " True ", "tRuE", "false", "FALSE"}
	for name, readsOn := range authSwitchNames() {
		values := proxyValues
		if !readsOn {
			values = orgWritesValues
		}
		for _, value := range values {
			env := map[string]string{EnvAuthProxyURL: proxyURL, AuthProxyFlagEnv(AuthSessions): "true"}
			env[name] = value
			cfg, err := ParseAuthProxyConfig(lookupFrom(env))
			if err != nil {
				t.Errorf("%s=%q: %v", name, value, err)
				continue
			}
			before := seriesValue(proxyMetrics(t), switchIgnoredSeries(name))
			var out bytes.Buffer
			cfg.WarnInvalidSwitches(context.Background(), slog.New(slog.NewJSONHandler(&out, nil)))
			if delta := seriesValue(proxyMetrics(t), switchIgnoredSeries(name)) - before; delta != 0 || out.Len() != 0 {
				t.Errorf("%s=%q: counter delta %v, log %q; want 0 and nothing", name, value, delta, out.String())
			}
		}
	}
}

// The AUTH_PROXY_* flags keep strconv.ParseBool's value set: the River grant step, query-api and the dho CLI read
// AUTH_PROXY_SESSIONS and AUTH_PROXY_ORG_PROVISIONING the same way, so no value is on in one process and off in another.
func TestProxyFlagsKeepTheParseBoolSetOfTheirOtherReaders(t *testing.T) {
	for _, value := range []string{"1", "t", "T", "TRUE", "True"} {
		cfg := mustProxyConfig(t, map[string]string{EnvAuthProxyURL: proxyURL, AuthProxyFlagEnv(AuthSessions): value, EnvAuthProxyOrgProvisioning: value})
		if !cfg.Enabled(AuthSessions) || !cfg.OrgProvisioningOn() || len(cfg.invalid) != 0 {
			t.Errorf("%q: sessions %v, org provisioning %v, invalid %v; want on, on, none", value, cfg.Enabled(AuthSessions), cfg.OrgProvisioningOn(), cfg.invalid)
		}
	}
	for _, value := range []string{"0", "f", "F", "FALSE", "False"} {
		cfg := mustProxyConfig(t, map[string]string{EnvAuthProxyURL: proxyURL, AuthProxyFlagEnv(AuthSessions): value, EnvAuthProxyOrgProvisioning: value})
		if cfg.Enabled(AuthSessions) || cfg.OrgProvisioningOn() || len(cfg.invalid) != 0 {
			t.Errorf("%q: sessions %v, org provisioning %v, invalid %v; want off, off, none", value, cfg.Enabled(AuthSessions), cfg.OrgProvisioningOn(), cfg.invalid)
		}
	}
}
