package apiservice

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
)

const (
	samlACSTarget   = "/api/v1/auth/saml/00000000-0000-4000-8000-000000000001/acs"
	samlFormType    = "application/x-www-form-urlencoded"
	samlFormBody    = "SAMLResponse=PHNhbWxwOlJlc3BvbnNlLz4%2B%2F%3D&RelayState=%2Fafter%3Fa%3D1%26b%3D2"
	samlJSONBody    = `{"SAMLResponse": "PHNhbWw+", "RelayState": "/after"}`
	samlUpstreamAns = `{"from":"auth-service"}`
)

func samlACSRequest(contentType string, body io.Reader) *http.Request {
	request := httptest.NewRequest(http.MethodPost, samlACSTarget, body)
	request.RemoteAddr = "192.0.2.10:4711"
	request.Header.Set("Content-Type", contentType)
	return request
}

// With AUTH_PROXY_SAML on, the ACS route forwards an IdP's HTTP-POST form and a JSON body to auth-service as the
// client sent them: same bytes, same Content-Type, and the client gets auth-service's answer.
func TestSAMLACSForwardsTheHTTPPostFormAndJSONByteEqual(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, samlUpstreamAns)
	})
	handler := proxyFixture(t, mustProxyConfig(t, allOn(stub.URL)))
	for _, c := range []struct{ name, contentType, body string }{
		{"C1 HTTP-POST form", samlFormType, samlFormBody},
		{"C1 HTTP-POST form, charset", samlFormType + "; charset=utf-8", samlFormBody},
		{"C2 JSON control", "application/json", samlJSONBody},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := len(stub.requests())
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, samlACSRequest(c.contentType, strings.NewReader(c.body)))
			if recorder.Code != http.StatusOK || recorder.Body.String() != samlUpstreamAns {
				t.Fatalf("ACS = %d %s, want auth-service's 200", recorder.Code, recorder.Body)
			}
			if got := len(stub.requests()) - before; got != 1 {
				t.Fatalf("auth-service saw %d requests, want 1", got)
			}
			seen := stub.last(t)
			if seen.method != http.MethodPost || seen.path != samlACSTarget || seen.query != "" {
				t.Errorf("reached auth-service as %s %s?%s", seen.method, seen.path, seen.query)
			}
			if seen.body != c.body {
				t.Errorf("auth-service body = %q, want the client's bytes %q", seen.body, c.body)
			}
			if got := seen.header.Get("Content-Type"); got != c.contentType {
				t.Errorf("auth-service Content-Type = %q, want %q", got, c.contentType)
			}
		})
	}
}

// With AUTH_PROXY_SAML on, an ACS body one byte over the bound is refused with go-api's 413 and never reaches
// auth-service, neither whole nor cut: a declared length over the bound, no declared length, and a declared length
// under the bound that the body overruns (the route's own bounded read).
func TestSAMLACSOverBoundFormIsNeverForwarded(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	handler := proxyFixture(t, mustProxyConfig(t, allOn(stub.URL)))
	size := int64(maxBodyBytes + 1)
	for _, c := range []struct {
		name          string
		contentLength int64
	}{
		{"declared over", size},
		{"undeclared", -1},
		{"declared under, body over", 64},
	} {
		body := io.MultiReader(strings.NewReader("SAMLResponse="), io.LimitReader(zeros{}, size-int64(len("SAMLResponse="))))
		request := samlACSRequest(samlFormType, body)
		request.ContentLength = c.contentLength
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusRequestEntityTooLarge || recorder.Body.String() != `{"detail":"Request Entity Too Large"}` {
			t.Errorf("C3 %s: ACS = %d %s, want go-api's 413", c.name, recorder.Code, recorder.Body)
		}
	}
	if got := stub.requests(); len(got) != 0 {
		t.Errorf("C3: auth-service saw %d requests for an over-bound body, want 0", len(got))
	}
}

// With sign-in configured and AUTH_PROXY_SAML off, the ACS route answers locally and never reaches auth-service: a
// form is not a JSON object (422), a JSON body gets 503 config_missing naming AUTH_PROXY_SAML.
func TestSAMLACSForwardOffAnswersFormAndJSONLocally(t *testing.T) {
	stub := newStubUpstream(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	auth := proxyTokens.AuthenticatorOver(t, scopeStore{admin: uuid.New(), target: uuid.New(), targetOrg: uuid.New()}, quietLogger())
	routes := Routes(Deps{Pool: &pgxpool.Pool{}, Auth: auth, Guard: policy.NewGuard(auth, quietLogger()),
		SSOStateSecret: "saml-acs-binding-state-secret", SessionIssuer: stubSessionIssuer{},
		AuthProxy: mustProxyConfig(t, f3aProdFlags(stub.URL)), Limits: httpapi.NewMemoryCounters(time.Now)}, quietLogger())
	server, err := NewServer(config.Config{APIAddress: "127.0.0.1:0", CORSAllowedOrigins: []string{proxyOrigin}}, quietLogger(), routes)
	if err != nil {
		t.Fatal(err)
	}
	configMissing := httptest.NewRecorder()
	policy.WriteConfigMissing(configMissing, "AUTH_PROXY_SAML")

	form := httptest.NewRecorder()
	server.Handler().ServeHTTP(form, samlACSRequest(samlFormType, strings.NewReader(samlFormBody)))
	if form.Code != http.StatusUnprocessableEntity || !strings.Contains(form.Body.String(), `"type":"model_attributes_type"`) {
		t.Errorf("C4 form: ACS = %d %s, want the 422 model_attributes_type", form.Code, form.Body)
	}

	json := httptest.NewRecorder()
	server.Handler().ServeHTTP(json, samlACSRequest("application/json", strings.NewReader(samlJSONBody)))
	if json.Code != configMissing.Code || !bytes.Equal(json.Body.Bytes(), configMissing.Body.Bytes()) {
		t.Errorf("C4 JSON: ACS = %d %s, want %d %s", json.Code, json.Body, configMissing.Code, configMissing.Body)
	}

	if got := stub.requests(); len(got) != 0 {
		t.Errorf("C4: auth-service saw %d requests with the SAML forward off, want 0", len(got))
	}
}
