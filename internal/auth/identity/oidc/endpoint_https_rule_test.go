package oidc

import (
	"errors"
	"strings"
	"testing"
)

func TestEndpointHTTPSRule(t *testing.T) {
	for raw, ok := range map[string]bool{
		"https://idp.example/token":               true,
		"HTTPS://idp.example/token":               true,
		"https://idp.example:8443/token?a=b":      true,
		"http://127.0.0.1:9000/token":             false,
		"http://127.0.0.9/token":                  false,
		"http://[::1]:9000/token":                 false,
		"http://localhost:9000/token":             false,
		"http://idp.example/token":                false,
		"http://198.51.100.5/token":               false,
		"http://192.0.2.1/token":                  false,
		"http://[fe80::1%25lo]/token":             false,
		"http://127.0.0.1.example/token":          false,
		"http://synthetic-user@127.0.0.1/token":   false,
		"https://synthetic-user:pw@idp.example/t": false,
		"https://@idp.example/t":                  false,
		"https:///token":                          false,
		"https://":                                false,
		"https://:443/token":                      false,
		"//idp.example/token":                     false,
		"/token":                                  false,
		"idp.example/token":                       false,
		"ftp://idp.example/token":                 false,
		"javascript:alert":                        false,
		"":                                        false,
		"http://%zz/token":                        false,
	} {
		err := requireHTTPSEndpoint(endpointToken, raw)
		if (err == nil) != ok {
			t.Errorf("%q: accepted=%v, want %v", raw, err == nil, ok)
		}
		if err != nil {
			if !errors.Is(err, errNotHTTPS) || err.Error() != "oidc: token endpoint is non-https" || strings.Contains(err.Error(), "idp") {
				t.Errorf("%q: refusal text %q names more than the kind", raw, err.Error())
			}
		}
	}
}
