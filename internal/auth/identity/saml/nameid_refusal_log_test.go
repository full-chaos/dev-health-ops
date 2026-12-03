package saml_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/identity/saml"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/idpstub"
)

// nameIDMarker stands for a NameID that a sign-in refused: it must reach no log line.
const nameIDMarker = "ZZ-nameid-marker-ZZ"

// An ACS response whose NameID cannot key an identity (transient, or empty) answers 400, creates no account, issues no
// session, and writes one log line that names the provider and the refusal but never the NameID.
func TestSAMLNameIDRefusalLogNamesNoNameID(t *testing.T) {
	for name, nameID := range map[string]idpstub.NameID{
		"transient nameid": {Format: saml.NameIDFormatTransient, Value: nameIDMarker},
		"empty nameid":     {Format: idpstub.NameIDPersistent},
	} {
		t.Run(name, func(t *testing.T) {
			idp := newTestIdP(t)
			p := saml.Provider{
				ID: uuid.New(), OrgID: uuid.New(), Protocol: "saml", Status: "active",
				AllowIdPInitiated: true, AutoProvision: true, AllowedDomains: []string{"example.com"},
				Config: saml.Config{EntityID: idp.entityID, Certificate: encodeCert(idp)},
			}
			store, members, sessions := &lookupStore{}, &memberSet{ids: map[uuid.UUID]bool{}}, &sessionsSpy{}
			var logs bytes.Buffer
			svc := &saml.Service{
				Providers: staticProvider{p}, Entitlements: ssoAllowed{}, Flows: openFlows{}, Uses: freshAssertions{},
				Store: store, Memberships: members, BaseURL: func() string { return refusalBase },
				Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
			}
			h := saml.Handlers{Service: svc, Sessions: sessions, Logger: svc.Logger}
			mux := http.NewServeMux()
			mux.HandleFunc("POST /saml/{provider_id}/acs", h.ACS)

			acs := p.ACSURL(refusalBase)
			raw, err := idp.idp.Response(idpstub.ResponseSpec{
				NameID: nameID, ExplicitNameID: true, Email: "free-" + uuid.NewString() + "@example.com",
				Destination: strp(acs), Recipient: strp(acs), Audiences: [][]string{{p.SPEntityID(refusalBase)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/saml/"+p.ID.String()+"/acs",
				strings.NewReader(url.Values{"SAMLResponse": {b64(raw)}}.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "SAML authentication failed") {
				t.Fatalf("ACS = %d %s, want 400 SAML authentication failed", rec.Code, rec.Body.String())
			}
			if store.normalize != 0 || store.byEmail != 0 || store.provisioned != 0 || members.reads != 0 || len(sessions.got) != 0 {
				t.Fatalf("store reads %d/%d, provisions %d, member reads %d, sessions %d; want none",
					store.normalize, store.byEmail, store.provisioned, members.reads, len(sessions.got))
			}
			out := logs.String()
			if n := strings.Count(out, "auth saml: sign-in refused"); n != 1 {
				t.Fatalf("refusal log lines = %d, want 1:\n%s", n, out)
			}
			for _, want := range []string{`"provider_id":"` + p.ID.String() + `"`, `"org_id":"` + p.OrgID.String() + `"`, `"check":"name_id"`} {
				if !strings.Contains(out, want) {
					t.Fatalf("refusal log lacks %s:\n%s", want, out)
				}
			}
			if strings.Contains(out, nameIDMarker) {
				t.Fatalf("the refusal log holds the NameID:\n%s", out)
			}
		})
	}
}
