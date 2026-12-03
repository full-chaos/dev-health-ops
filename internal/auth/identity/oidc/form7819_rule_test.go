package oidc

import (
	"encoding/json"
	"strings"
	"testing"
)

type formSeed struct{ protocol, status, config string }

type formEndpoint struct{ kind, value string }

const (
	formHTTPSAll = `{"client_id":"c","issuer":"https://idp.example","token_endpoint":"https://idp.example/token","userinfo_endpoint":"https://idp.example/userinfo","jwks_uri":"https://idp.example/jwks","authorization_endpoint":"https://idp.example/authorize"}`
	formUpper    = `{"client_id":"c","issuer":"HTTPS://IDP.EXAMPLE","token_endpoint":"HTTPS://IDP.EXAMPLE/token","userinfo_endpoint":"HTTPS://IDP.EXAMPLE/userinfo","jwks_uri":"HTTPS://IDP.EXAMPLE/jwks","authorization_endpoint":"HTTPS://IDP.EXAMPLE/authorize"}`
	formNulEsc   = `\u0000`
)

// form7819Seeds are synthetic provider rows: every arm of the rule, a NUL escape, and rows the FORM must skip.
func form7819Seeds() []formSeed {
	return []formSeed{
		{"oidc", "active", formHTTPSAll},
		{"oidc", "active", formUpper},
		{"oidc", "active", `{"issuer":"https://idp.example","token_endpoint":"http://idp.example/token","jwks_uri":"https://idp.example/jwks"}`},
		{"oidc", "pending_setup", `{"issuer":"https://idp.example","token_endpoint":"https://idp.example/token","jwks_uri":"https://idp.example/jwks","userinfo_endpoint":"http://idp.example/userinfo"}`},
		{"oidc", "active", `{"issuer":"https://idp.example","token_endpoint":"https://idp.example/token","jwks_uri":"https:///jwks"}`},
		{"oidc", "active", `{"issuer":"https://idp.example","token_endpoint":"https://synthetic-user:synthetic-pass@idp.example/token","jwks_uri":"https://idp.example/jwks"}`},
		{"oidc", "active", `{"issuer":"https://idp.example","authorization_endpoint":"https://synthetic-user@idp.example/authorize"}`},
		{"oidc", "active", `{"issuer":"http://idp.example","token_endpoint":"https://idp.example/token","jwks_uri":"https://idp.example/jwks"}`},
		{"oidc", "active", `{"issuer":"https://idp.example"}`},
		{"oidc", "active", `{"issuer":"https://idp.example","token_endpoint":"http://idp.example/token","userinfo_endpoint":"http://idp.example/userinfo"}`},
		{"oidc", "active", `{"issuer":"https://nul.example","token_endpoint":"https://nul.example/a\u0000b","jwks_uri":"https://nul.example/jwks"}`},
		{"oidc", "active", `{"token_endpoint":5,"jwks_uri":"","userinfo_endpoint":null}`},
		{"oidc", "active", `[]`},
		{"oidc", "active", `{"issuer":"https://idp.example","token_endpoint":"http://127.0.0.1:9000/token","jwks_uri":"http://localhost/jwks"}`},
		{"saml", "active", `{"token_endpoint":"http://idp.example/token","jwks_uri":"http://idp.example/jwks"}`},
		{"oauth_github", "active", `{"base_url":"http://idp.example"}`},
	}
}

// form7819Expected computes the FORM's counts from the seeds with the Go rule requireHTTPSEndpoint, never by hand.
func form7819Expected(seeds []formSeed) map[string]int {
	out := map[string]int{}
	for _, seed := range seeds {
		if seed.protocol != "oidc" {
			continue
		}
		out["oidc_rows"]++
		if strings.Contains(seed.config, formNulEsc) {
			out["bad_json"]++
			continue
		}
		var decoded any
		_ = json.Unmarshal([]byte(seed.config), &decoded)
		object, _ := decoded.(map[string]any)
		str := func(key string) string {
			value, _ := object[key].(string)
			return value
		}
		authorization := str("authorization_endpoint")
		if authorization == "" {
			authorization = str("issuer") + "/authorize"
		}
		stored := str("token_endpoint") != "" && str("jwks_uri") != ""
		endpoints := []formEndpoint{{"authorization", authorization}}
		if stored {
			endpoints = append(endpoints, formEndpoint{"token", str("token_endpoint")},
				formEndpoint{"userinfo", str("userinfo_endpoint")}, formEndpoint{"jwks", str("jwks_uri")})
		}
		bad := false
		for _, endpoint := range endpoints {
			if endpoint.value == "" {
				continue
			}
			out[endpoint.kind+"_with_value"]++
			if requireHTTPSEndpoint(endpoint.kind, endpoint.value) != nil {
				out[endpoint.kind+"_non_https"]++
				bad = true
			}
		}
		if bad {
			out["rows_non_https_any"]++
			if seed.status == "active" {
				out["rows_non_https_any_active"]++
			}
		}
		if !stored {
			out["rows_via_discovery"]++
		}
	}
	return out
}

func TestForm7819ExpectedCountsComeFromTheGoRule(t *testing.T) {
	want := form7819Expected(form7819Seeds())
	if want["oidc_rows"] != 14 || want["bad_json"] != 1 {
		t.Fatalf("seed rows %d, NUL rows %d, want 14 and 1", want["oidc_rows"], want["bad_json"])
	}
	if want["token_non_https"] == 0 || want["userinfo_non_https"] == 0 || want["jwks_non_https"] == 0 || want["authorization_non_https"] == 0 {
		t.Fatalf("an endpoint kind has no non-https seed: %v", want)
	}
	if want["token_with_value"] <= want["token_non_https"] {
		t.Fatalf("no https token seed: %v", want)
	}
}
