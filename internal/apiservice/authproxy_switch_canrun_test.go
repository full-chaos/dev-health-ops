package apiservice

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

// Product rule 3: an invalid AUTH_PROXY_* value reads as on only where go-api can run with it on. Without a usable
// AUTH_PROXY_URL, or for an aggregate that issues refresh credentials while AUTH_PROXY_SESSIONS is off, on would refuse
// the start, so the value reads as off. Every invalid switch is reported (one WARN, one tick) before any start refusal.

func proxyFlagNames() []string {
	names := []string{EnvAuthProxyOrgProvisioning, EnvAuthProxyImpersonation, EnvAuthProxyServiceAccountKeys}
	for _, aggregate := range AuthAggregates {
		names = append(names, AuthProxyFlagEnv(aggregate))
	}
	return names
}

// proxyFlagOn reads the parsed side of one AUTH_PROXY_* flag, without the URL test of Enabled and the On helpers.
func proxyFlagOn(cfg AuthProxyConfig, name string) bool {
	switch name {
	case EnvAuthProxyOrgProvisioning:
		return cfg.OrgProvisioning
	case EnvAuthProxyImpersonation:
		return cfg.Impersonation
	case EnvAuthProxyServiceAccountKeys:
		return cfg.ServiceAccountKeys
	}
	for _, aggregate := range AuthAggregates {
		if AuthProxyFlagEnv(aggregate) == name {
			return cfg.On[aggregate]
		}
	}
	return false
}

// warnedOnce reports whether WarnInvalidSwitches on cfg writes exactly one WARN for name, with the given side, and ticks
// its counter once; the WARN never holds the value.
func warnedOnce(t *testing.T, cfg AuthProxyConfig, name, side, value string) {
	t.Helper()
	before := seriesValue(proxyMetrics(t), switchIgnoredSeries(name))
	var out bytes.Buffer
	cfg.WarnInvalidSwitches(context.Background(), slog.New(slog.NewJSONHandler(&out, nil)))
	if delta := seriesValue(proxyMetrics(t), switchIgnoredSeries(name)) - before; delta != 1 {
		t.Errorf("%s: counter delta %v, want 1", name, delta)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], `"name":"`+name+`"`) || !strings.Contains(lines[0], side) || strings.Contains(out.String(), value) {
		t.Errorf("%s: log %q, want one WARN naming it with %q, never the value", name, out.String(), side)
	}
}

func TestAGarbageProxyFlagWithoutTheURLReadsOffWithOneWarnAndATick(t *testing.T) {
	for _, name := range proxyFlagNames() {
		cfg, err := ParseAuthProxyConfig(lookupFrom(map[string]string{name: garbageSwitchValue}))
		if err != nil {
			t.Errorf("%s: start refused: %v", name, err)
			continue
		}
		if proxyFlagOn(cfg, name) {
			t.Errorf("%s: reads on without %s, want off", name, EnvAuthProxyURL)
		}
		warnedOnce(t, cfg, name, "read as off", garbageSwitchValue)
	}
}

func TestAGarbageMintingAggregateWithoutSessionsReadsOffWithOneWarnAndATick(t *testing.T) {
	for _, aggregate := range AuthAggregates[1:] {
		for _, sessions := range []string{"", "false"} {
			name := AuthProxyFlagEnv(aggregate)
			env := map[string]string{EnvAuthProxyURL: proxyURL, name: garbageSwitchValue}
			if sessions != "" {
				env[AuthProxyFlagEnv(AuthSessions)] = sessions
			}
			cfg, err := ParseAuthProxyConfig(lookupFrom(env))
			if err != nil {
				t.Errorf("%s with sessions %q: start refused: %v", name, sessions, err)
				continue
			}
			if cfg.Enabled(aggregate) {
				t.Errorf("%s with sessions %q: reads on, want off", name, sessions)
			}
			warnedOnce(t, cfg, name, "read as off", garbageSwitchValue)
		}
	}
}

// A refusal for a real missing or wrong config stays; the invalid switch is still reported from the error path.
func TestAGarbageSwitchIsReportedOnTheParseErrorPath(t *testing.T) {
	for label, c := range map[string]struct {
		env  map[string]string
		name string
	}{
		"valid flag without the url":  {map[string]string{EnvAuthProxyOrgProvisioning: "true", AuthProxyFlagEnv(AuthSocial): garbageSwitchValue}, AuthProxyFlagEnv(AuthSocial)},
		"url that is not an origin":   {map[string]string{EnvAuthProxyURL: "http://auth-service:8095/x", EnvOrgWritesOwned: garbageSwitchValue}, EnvOrgWritesOwned},
		"valid aggregate no sessions": {map[string]string{EnvAuthProxyURL: proxyURL, AuthProxyFlagEnv(AuthLocalLogin): "true", EnvAuthProxyServiceAccountKeys: garbageSwitchValue}, EnvAuthProxyServiceAccountKeys},
	} {
		cfg, err := ParseAuthProxyConfig(lookupFrom(c.env))
		if err == nil {
			t.Errorf("%s: accepted, want the refusal", label)
			continue
		}
		var out bytes.Buffer
		cfg.WarnInvalidSwitches(context.Background(), slog.New(slog.NewJSONHandler(&out, nil)))
		if strings.Count(out.String(), `"name":"`+c.name+`"`) != 1 || strings.Contains(out.String(), garbageSwitchValue) {
			t.Errorf("%s: the error path reports %q, want one WARN naming %s, never the value", label, out.String(), c.name)
		}
	}
}

// A valid true with no AUTH_PROXY_URL is a missing required config: the start is still refused.
func TestAValidProxyFlagWithoutTheURLStillRefuses(t *testing.T) {
	for _, name := range proxyFlagNames() {
		_, err := ParseAuthProxyConfig(lookupFrom(map[string]string{name: "true"}))
		if err == nil || !strings.Contains(err.Error(), EnvAuthProxyURL) {
			t.Errorf("%s=true without %s: err %v, want the refusal naming the URL", name, EnvAuthProxyURL, err)
		}
	}
}

// At start-up, the WARN and the tick of an invalid switch come before the auth proxy refusal of another, valid flag.
func TestConfigureWarnsAndTicksAGarbageSwitchBeforeTheAuthProxyRefusal(t *testing.T) {
	t.Setenv("ENVIRONMENT", "development")
	t.Setenv(AuthProxyFlagEnv(AuthLocalLogin), "true")
	t.Setenv(AuthProxyFlagEnv(AuthSocial), garbageSwitchValue)
	t.Setenv(EnvAuthProxyURL, proxyURL)
	name := AuthProxyFlagEnv(AuthSocial)
	before := seriesValue(proxyMetrics(t), switchIgnoredSeries(name))
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	components, err := configure(ctx, reachableDatabase(config.Config{APIAddress: "127.0.0.1:0"}), health.NewRegistry(time.Second), slog.New(slog.NewJSONHandler(&out, nil)))
	closeComponents(components)
	var coded interface{ DependencyReason() string }
	if !errors.As(err, &coded) || coded.DependencyReason() != "api_auth_proxy_config_invalid" {
		t.Fatalf("err = %v, want reason api_auth_proxy_config_invalid (local login without sessions)", err)
	}
	if delta := seriesValue(proxyMetrics(t), switchIgnoredSeries(name)) - before; delta != 1 {
		t.Errorf("counter delta %v, want 1", delta)
	}
	warnAt, failAt := -1, -1
	for index, line := range strings.Split(out.String(), "\n") {
		if strings.Contains(line, `"name":"`+name+`"`) && strings.Contains(line, `"level":"WARN"`) {
			if warnAt != -1 {
				t.Errorf("second WARN for %s: %s", name, line)
			}
			warnAt = index
		}
		if failAt == -1 && strings.Contains(line, "api_auth_proxy_config_invalid") {
			failAt = index
		}
	}
	if warnAt == -1 || (failAt != -1 && warnAt > failAt) || strings.Contains(out.String(), garbageSwitchValue+`"`) {
		t.Errorf("WARN line %d, refusal line %d; want one WARN for %s before the refusal, never the value; log %q", warnAt, failAt, name, out.String())
	}
}
