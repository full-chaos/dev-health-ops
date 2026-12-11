package devhealth_test

import (
	"fmt"
	"strings"
	"testing"
)

// CHAOS-12255: AUTH_PROXY_OAUTH, the go-api switch that mounts GET and POST /oauth/authorize and forwards them to
// auth-service. go-api renders only at phase 4 (CHAOS-13357), so the switch renders there. It has its own value,
// goApi.authProxy.oauth, off by default and rendered only when on. On, the render needs go-api, authService.phase 2 or
// higher (AUTH_PROXY_URL and AUTH_PROXY_SESSIONS) and auth-service's OAuth issuer and web origin (CHAOS-12258):
// authService.accessToken.issuerURL, and the last authService.extraEnv entry named AUTH_OAUTH_WEB_ORIGIN as a literal
// https origin in the form auth-service checks at start (internal/auth/authconfig oauthWebOriginPattern).

const oauthEnv = "AUTH_PROXY_OAUTH"

const (
	oauthIssuer    = "authService.accessToken.issuerURL=https://auth.example"
	oauthOriginKey = "AUTH_OAUTH_WEB_ORIGIN"
)

func oauthOrigin(entries ...string) []string {
	return []string{"--set-json", "authService.extraEnv=[" + strings.Join(entries, ",") + "]"}
}

func oauthOriginEntry(value string) string {
	return fmt.Sprintf(`{"name":"%s","value":"%s"}`, oauthOriginKey, value)
}

func oauthX1() []string {
	return append([]string{"--set", oauthIssuer}, oauthOrigin(oauthOriginEntry("https://www.example.test"))...)
}

func oauthArgs(phase string, sets ...string) []string {
	return impersonationArgs(phase, append([]string{"--set", "goApi.authProxy.oauth=true"}, sets...)...)
}

func TestOAuthSwitchOffRendersNothingAtEveryPhase(t *testing.T) {
	t.Parallel()

	for phase := 0; phase <= 4; phase++ {
		t.Run(fmt.Sprintf("phase %d", phase), func(t *testing.T) {
			t.Parallel()

			docs, out, err := renderAuth(t, phaseArgs(phase)...)
			if err != nil {
				t.Fatalf("render failed: %v\n%.400s", err, out)
			}
			if strings.Contains(out, oauthEnv) {
				t.Fatalf("the default render mentions %s", oauthEnv)
			}
			if phase == 4 {
				if got := proxyEnv(t, docs)[oauthEnv]; got != "" {
					t.Fatalf("the go-api Deployment sets %s=%q", oauthEnv, got)
				}
			}
		})
	}
}

func TestOAuthSwitchOffRendersByteEqualToNoValue(t *testing.T) {
	t.Parallel()

	sets := map[string][]string{"chart defaults": nil}
	for phase := 2; phase <= 4; phase++ {
		sets[fmt.Sprintf("phase %d", phase)] = phaseArgs(phase)
	}
	for name, args := range sets {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, base, err := renderAuth(t, args...)
			if err != nil {
				t.Fatalf("render failed: %v\n%.400s", err, base)
			}
			_, off, err := renderAuth(t, append(append([]string{}, args...), "--set", "goApi.authProxy.oauth=false")...)
			if err != nil {
				t.Fatalf("explicit off: render failed: %v\n%.400s", err, off)
			}
			if off != base {
				t.Errorf("the render with oauth=false differs from the render with the key absent")
			}
			if strings.Contains(base, oauthEnv) {
				t.Errorf("the default render mentions %s", oauthEnv)
			}
		})
	}
}

func TestOAuthSwitchOnRendersTheSwitchTrueOnceOnGoAPIOnly(t *testing.T) {
	t.Parallel()

	args := phaseArgs(4)
	docs, onOut, err := renderAuth(t, append(append(append([]string{}, args...), oauthX1()...), "--set", "goApi.authProxy.oauth=true")...)
	if err != nil {
		t.Fatalf("on: render failed: %v\n%.400s", err, onOut)
	}
	if got := proxyEnv(t, docs)[oauthEnv]; got != "true" {
		t.Fatalf("%s = %q, want \"true\"", oauthEnv, got)
	}
	if n := strings.Count(onOut, oauthEnv); n != 1 {
		t.Fatalf("the render names %s %d times, want once (the go-api Deployment only)", oauthEnv, n)
	}
	if authDoc(docs, "Deployment", "a-dev-health-query-api") == nil {
		t.Fatal("no query-api Deployment in the render: the cell proves nothing about it")
	}
	_, offOut, err := renderAuth(t, append(append(append([]string{}, args...), oauthX1()...), "--set", "goApi.authProxy.oauth=false")...)
	if err != nil {
		t.Fatalf("off with the X1 inputs: render failed: %v\n%.400s", err, offOut)
	}
	off, on := strings.Split(offOut, "\n"), strings.Split(onOut, "\n")
	seen := map[string]int{}
	for _, line := range off {
		seen[line]++
	}
	extra := 0
	for _, line := range on {
		if seen[line] > 0 {
			seen[line]--
			continue
		}
		extra++
		if !strings.Contains(line, oauthEnv) && strings.TrimSpace(line) != `value: "true"` {
			t.Errorf("the switch added the line %q", line)
		}
	}
	if extra != 2 || len(on) != len(off)+2 {
		t.Errorf("the switch added %d lines (%d in total), want exactly the 2 of one env entry", extra, len(on)-len(off))
	}
}

// go-api renders only at phase 4, so a go-api render at phase 2 or 3 with the switch and the X1 inputs is refused by
// go-api's own phase check, after the switch's checks passed.
func TestOAuthSwitchBelowPhase4IsRefusedByTheGoAPIPhase(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"2", "3"} {
		t.Run("phase "+phase, func(t *testing.T) {
			t.Parallel()

			mustRefuse(t, oauthArgs(phase, oauthX1()...), phaseRefusalText)
		})
	}
}

func TestOAuthSwitchAcceptsTheWebOriginForms(t *testing.T) {
	t.Parallel()

	for name, entries := range map[string][]string{
		"https host": {
			oauthOriginEntry("https://www.example.test")},
		"https host and port": {
			oauthOriginEntry("https://www.example.test:8443")},
		"bad entry then good entry": {oauthOriginEntry("http://www.example.test"),
			oauthOriginEntry("https://www.example.test")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			docs, out, err := renderAuth(t, oauthArgs("4", append([]string{"--set", oauthIssuer}, oauthOrigin(entries...)...)...)...)
			if err != nil {
				t.Fatalf("render failed: %v\n%.400s", err, out)
			}
			if got := proxyEnv(t, docs)[oauthEnv]; got != "true" {
				t.Fatalf("%s = %q, want \"true\"", oauthEnv, got)
			}
		})
	}
}

func TestOAuthSwitchRefusals(t *testing.T) {
	t.Parallel()

	const needsOrigin = "goApi.authProxy.oauth needs authService.extraEnv AUTH_OAUTH_WEB_ORIGIN"
	withOrigin := func(entries ...string) []string {
		return append([]string{"--set", oauthIssuer}, oauthOrigin(entries...)...)
	}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"on with go-api off at phase 4": {oauthArgs("4", append(oauthX1(), "--set", "goApi.enabled=false")...),
			"goApi.authProxy.oauth needs goApi.enabled"},
		"on with go-api off at phase 2": {oauthArgs("2", append(oauthX1(), "--set", "goApi.enabled=false")...),
			"goApi.authProxy.oauth needs goApi.enabled"},
		"on at phase 0": {oauthArgs("0", oauthX1()...),
			"goApi.authProxy.oauth needs authService.phase 2 or higher"},
		"on at phase 1": {oauthArgs("1", oauthX1()...),
			"goApi.authProxy.oauth needs authService.phase 2 or higher"},
		"no issuer": {oauthArgs("4", oauthOrigin(oauthOriginEntry("https://www.example.test"))...),
			"goApi.authProxy.oauth needs authService.accessToken.issuerURL"},
		"empty issuer": {oauthArgs("4", append(oauthOrigin(oauthOriginEntry("https://www.example.test")), "--set", "authService.accessToken.issuerURL=")...),
			"goApi.authProxy.oauth needs authService.accessToken.issuerURL"},
		"no web origin": {oauthArgs("4", "--set", oauthIssuer),
			needsOrigin},
		"other extraEnv only": {oauthArgs("4", withOrigin(`{"name":"AUTH_OAUTH_OTHER","value":"https://www.example.test"}`)...),
			needsOrigin},
		"web origin by valueFrom": {oauthArgs("4", withOrigin(`{"name":"`+oauthOriginKey+`","valueFrom":{"configMapKeyRef":{"name":"c","key":"k"}}}`)...),
			needsOrigin},
		"web origin null": {oauthArgs("4", withOrigin(`{"name":"`+oauthOriginKey+`","value":null}`)...),
			needsOrigin},
		"web origin empty": {oauthArgs("4", withOrigin(oauthOriginEntry(""))...),
			needsOrigin},
		"web origin http": {oauthArgs("4", withOrigin(oauthOriginEntry("http://www.example.test"))...),
			needsOrigin},
		"web origin trailing slash": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test/"))...),
			needsOrigin},
		"web origin path": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test/app"))...),
			needsOrigin},
		"web origin uppercase host": {oauthArgs("4", withOrigin(oauthOriginEntry("https://WWW.example.test"))...),
			needsOrigin},
		"web origin userinfo": {oauthArgs("4", withOrigin(oauthOriginEntry("https://user@www.example.test"))...),
			needsOrigin},
		"web origin query": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test?a=b"))...),
			needsOrigin},
		"web origin leading space": {oauthArgs("4", withOrigin(oauthOriginEntry(" https://www.example.test"))...),
			needsOrigin},
		"good entry then bad entry": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test"), oauthOriginEntry("http://www.example.test"))...),
			needsOrigin},
		"good entry then valueFrom entry": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test"),
			`{"name":"`+oauthOriginKey+`","valueFrom":{"configMapKeyRef":{"name":"c","key":"k"}}}`)...), needsOrigin},
		"value and valueFrom on one entry": {oauthArgs("4", withOrigin(`{"name":"`+oauthOriginKey+`","value":"https://www.example.test","valueFrom":{"configMapKeyRef":{"name":"c","key":"k"}}}`)...),
			needsOrigin},
		"web origin trailing dot": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test."))...),
			needsOrigin},
		"web origin fragment": {oauthArgs("4", withOrigin(oauthOriginEntry("https://www.example.test#x"))...),
			needsOrigin},
		"a string": {impersonationArgs("4", append([]string{"--set-string", "goApi.authProxy.oauth=true"}, oauthX1()...)...),
			"goApi.authProxy.oauth must be true or false"},
		"a number": {impersonationArgs("4", append([]string{"--set", "goApi.authProxy.oauth=1"}, oauthX1()...)...),
			"goApi.authProxy.oauth must be true or false"},
		"null": {impersonationArgs("4", "--set", "goApi.authProxy.oauth=null", "--set", "goApi.authProxy.orgProvisioning=false"),
			"goApi.authProxy.oauth must be true or false"},
		"a near-miss key": {impersonationArgs("4", "--set", "goApi.authProxy.Oauth=true"),
			"goApi.authProxy is replaced by authService.phase"},
		"another key beside it": {oauthArgs("4", append(oauthX1(), "--set", "goApi.authProxy.sessions=true")...),
			"goApi.authProxy is replaced by authService.phase"},
		"extraEnv": {impersonationArgs("4", "--set", "goApi.extraEnv[0].name="+oauthEnv, "--set", "goApi.extraEnv[0].value=true"),
			"goApi.extraEnv must not set AUTH_PROXY_*"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			mustRefuse(t, tc.args, tc.want)
		})
	}
}
