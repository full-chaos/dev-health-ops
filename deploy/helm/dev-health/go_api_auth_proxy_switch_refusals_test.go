package devhealth_test

import (
	"strings"
	"testing"
)

// CHAOS-14700: the three go-api auth proxy switches with a chart value (goApi.authProxy.orgProvisioning,
// impersonation, serviceAccountKeys). The render refuses a switch name in the chart-owned config and Secret data
// (a goApi.envFrom of those would carry it around the value), the provisioning switches without go-api's start-up
// inputs (internal/apiservice/provisioning_credential.go, internal/auth/workloadinput), and a YAML boolean as
// AUTH_MEMBERSHIP_ROUTES (auth-service renders extraEnv as it is, and Kubernetes refuses a boolean env value).

type authProxySwitch struct {
	key, env, phase string
	routes          bool
}

var authProxySwitches = []authProxySwitch{
	{"orgProvisioning", orgProvisioningEnv, "4", true},
	{"impersonation", impersonationEnv, "4", false},
	{"serviceAccountKeys", serviceAccountKeysEnv, "4", true},
	{"oauth", oauthEnv, "2", false},
}

const (
	workloadSubjectEnv = `{"name":"AUTH_WORKLOAD_SUBJECT_FILE","value":"/var/run/dev-health/workload/token"}`
	workloadIssuerEnv  = `{"name":"AUTH_WORKLOAD_ISSUER","value":"https://auth.example"}`
)

func goAPIExtraEnv(entries ...string) []string {
	return []string{"--set-json", "goApi.extraEnv=[" + strings.Join(entries, ",") + "]"}
}

// provisioningInputs are go-api's start-up inputs for a provisioning switch; provisioningOn adds auth-service's routes.
var (
	provisioningInputs = goAPIExtraEnv(workloadSubjectEnv, workloadIssuerEnv)
	provisioningOn     = append(append([]string{}, membershipRoutesOn...), provisioningInputs...)
)

func switchOnArgs(s authProxySwitch, sets ...string) []string {
	on := []string{"--set", "goApi.authProxy." + s.key + "=true"}
	if s.routes {
		on = append(on, membershipRoutesOn...)
	}
	return impersonationArgs(s.phase, append(on, sets...)...)
}

func mustRefuse(t *testing.T, args []string, want string) {
	t.Helper()
	_, out, err := renderAuth(t, args...)
	if err == nil {
		t.Fatalf("the render succeeded; it must refuse with %q", want)
	}
	if !strings.Contains(out, want) {
		t.Fatalf("the refusal does not say %q: %.400s", want, out)
	}
}

// Gap 1: a switch name in config (the platform ConfigMap) or secrets.data (the chart Secret) is refused whatever the
// switch value says.
func TestAuthProxySwitchNameInChartConfigIsRefused(t *testing.T) {
	t.Parallel()

	for _, s := range authProxySwitches {
		for _, source := range []string{"config", "secrets.data"} {
			t.Run(s.key+"/"+source, func(t *testing.T) {
				t.Parallel()

				mustRefuse(t, impersonationArgs("2", "--set-string", source+"."+s.env+"=true"),
					source+" must not set "+s.env+": goApi.authProxy."+s.key+" renders it")
			})
		}
	}
}

// Gap 2: with a provisioning switch on, go-api starts only with a workload subject (exactly one of the two files), an
// https issuer and AUTH_PROVISIONING_CREDENTIAL empty or workload; the render checks the inputs it can read.
func TestAuthProxySwitchStartupInputsAreChecked(t *testing.T) {
	t.Parallel()

	for _, s := range authProxySwitches {
		if !s.routes {
			continue
		}
		who := "goApi.authProxy." + s.key
		for name, tc := range map[string]struct {
			env  []string
			want string
		}{
			"no input":   {nil, who + " needs AUTH_WORKLOAD_SUBJECT_FILE"},
			"no subject": {[]string{workloadIssuerEnv}, who + " needs AUTH_WORKLOAD_SUBJECT_FILE"},
			"blank subject": {[]string{`{"name":"AUTH_WORKLOAD_SUBJECT_FILE","value":"  "}`, workloadIssuerEnv},
				who + " needs AUTH_WORKLOAD_SUBJECT_FILE"},
			"both subjects": {[]string{workloadSubjectEnv, `{"name":"AUTH_WORKLOAD_BOOTSTRAP_FILE","value":"/run/workload/api.bootstrap"}`, workloadIssuerEnv},
				who + " needs only one of AUTH_WORKLOAD_SUBJECT_FILE and AUTH_WORKLOAD_BOOTSTRAP_FILE"},
			"no issuer": {[]string{workloadSubjectEnv}, who + " needs AUTH_WORKLOAD_ISSUER"},
			"http issuer": {[]string{workloadSubjectEnv, `{"name":"AUTH_WORKLOAD_ISSUER","value":"http://auth.example"}`},
				who + " needs AUTH_WORKLOAD_ISSUER to be an https URL"},
			"session_compat credential": {[]string{workloadSubjectEnv, workloadIssuerEnv, `{"name":"AUTH_PROVISIONING_CREDENTIAL","value":"session_compat"}`},
				who + " needs AUTH_PROVISIONING_CREDENTIAL empty or workload"},
			"workload then session_compat": {[]string{workloadSubjectEnv, workloadIssuerEnv, `{"name":"AUTH_PROVISIONING_CREDENTIAL","value":"workload"}`,
				`{"name":"AUTH_PROVISIONING_CREDENTIAL","value":"session_compat"}`}, who + " needs AUTH_PROVISIONING_CREDENTIAL empty or workload"},
			"credential by valueFrom": {[]string{workloadSubjectEnv, workloadIssuerEnv,
				`{"name":"AUTH_PROVISIONING_CREDENTIAL","valueFrom":{"configMapKeyRef":{"name":"c","key":"k"}}}`},
				who + " needs goApi.extraEnv AUTH_PROVISIONING_CREDENTIAL as a literal value"},
			"subject by valueFrom": {[]string{`{"name":"AUTH_WORKLOAD_SUBJECT_FILE","valueFrom":{"configMapKeyRef":{"name":"c","key":"k"}}}`, workloadIssuerEnv},
				who + " needs goApi.extraEnv AUTH_WORKLOAD_SUBJECT_FILE as a literal value"},
		} {
			t.Run(s.key+"/"+name, func(t *testing.T) {
				t.Parallel()

				var sets []string
				if tc.env != nil {
					sets = goAPIExtraEnv(tc.env...)
				}
				mustRefuse(t, switchOnArgs(s, sets...), tc.want)
			})
		}
		for name, sets := range map[string][]string{
			"subject file and issuer": goAPIExtraEnv(workloadSubjectEnv, workloadIssuerEnv),
			"credential workload":     goAPIExtraEnv(workloadSubjectEnv, workloadIssuerEnv, `{"name":"AUTH_PROVISIONING_CREDENTIAL","value":"workload"}`),
			"credential empty":        goAPIExtraEnv(workloadSubjectEnv, workloadIssuerEnv, `{"name":"AUTH_PROVISIONING_CREDENTIAL","value":""}`),
			"workload bootstrap": {"--set", "authService.accessToken.issuerURL=" + wbIssuer,
				"--set", "goApi.sessionIssue.workloadBootstrap.enabled=true", "--set", "goApi.sessionIssue.workloadBootstrap.secretName=" + wbSecret},
		} {
			t.Run(s.key+"/accepts "+name, func(t *testing.T) {
				t.Parallel()

				docs, out, err := renderAuth(t, switchOnArgs(s, sets...)...)
				if err != nil {
					t.Fatalf("render failed: %v\n%.400s", err, out)
				}
				if got := proxyEnv(t, docs)[s.env]; got != "true" {
					t.Fatalf("%s = %q, want \"true\"", s.env, got)
				}
			})
		}
	}
	// go-api reads no provisioning input for impersonation alone.
	t.Run("impersonation/needs no provisioning input", func(t *testing.T) {
		t.Parallel()

		if _, out, err := renderAuth(t, switchOnArgs(authProxySwitches[1])...); err != nil {
			t.Fatalf("render failed: %v\n%.400s", err, out)
		}
	})
}

// Gap 3: AUTH_MEMBERSHIP_ROUTES must be the string "true"; a YAML boolean passed the old toString guard.
func TestAuthProxySwitchMembershipRoutesBooleanIsRefused(t *testing.T) {
	t.Parallel()

	for _, s := range authProxySwitches {
		if !s.routes {
			continue
		}
		t.Run(s.key, func(t *testing.T) {
			t.Parallel()

			args := impersonationArgs(s.phase, append([]string{"--set", "goApi.authProxy." + s.key + "=true",
				"--set", "authService.extraEnv[0].name=AUTH_MEMBERSHIP_ROUTES", "--set", "authService.extraEnv[0].value=true"},
				goAPIExtraEnv(workloadSubjectEnv, workloadIssuerEnv)...)...)
			mustRefuse(t, args, "goApi.authProxy."+s.key+" needs authService.extraEnv AUTH_MEMBERSHIP_ROUTES=true")
		})
	}
}
