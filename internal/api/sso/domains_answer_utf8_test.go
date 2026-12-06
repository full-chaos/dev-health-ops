package sso

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/workloadclient"
)

// An auth-service 200 for list, issue or verify whose JSON holds a byte that is not UTF-8 inside a string is go-api's
// named 503 through the real domain client: no 200 carries the byte.
func TestSSODomainInvalidUTF8AnswerIsTheNamed503(t *testing.T) {
	answer := "{\"note\":\"a\xffb\"}"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(server.Close)
	base, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	workload, _ := workloadclient.New(t)
	core, err := authprovision.NewWorkloadCore(base, workload, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	f := newDomainFixture(t, true)
	f.h.Domains = authprovision.NewSSODomainsClient(core)
	for _, op := range []string{"list", "issue", "verify"} {
		response := f.do(f.handlersByOp()[op], uuid.New(), "owner", "", "corp.example.test", domainBodyFor(op))
		header := response.Result().Header
		if response.Code != http.StatusServiceUnavailable || reasonCodeOf(t, response.Body.Bytes()) != "sso_domain_proof_unavailable" ||
			header.Get("Retry-After") != "5" || bytes.IndexByte(response.Body.Bytes(), 0xff) >= 0 {
			t.Errorf("%s: %d %q (Retry-After %q), want the named 503 sso_domain_proof_unavailable with Retry-After 5 and no 0xff byte",
				op, response.Code, response.Body, header.Get("Retry-After"))
		}
	}
}
