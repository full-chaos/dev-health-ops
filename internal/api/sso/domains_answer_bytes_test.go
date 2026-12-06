package sso

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
)

// A 200 answer is written by json.Encoder: auth-service's JSON compacted (whitespace outside strings removed), with <, >, &,
// U+2028 and U+2029 inside strings escaped as backslash-u sequences (u003c, u003e, u0026, u2028, u2029), and one trailing newline. The value
// is auth-service's, unchanged; the Content-Type stays application/json and no Content-Length other than the body's is sent.
func TestSSODomainSuccessBodyIsTheEncoderFramedUpstreamJSON(t *testing.T) {
	upstream := "{ \"domain\" : \"corp.example.test\",\n  \"note\": \"<b>a & b</b>\u2028\u2029\", \"n\": [1, 2] }"
	want := "{\"domain\":\"corp.example.test\",\"note\":\"\\u003cb\\u003ea \\u0026 b\\u003c/b\\u003e\\u2028\\u2029\",\"n\":[1,2]}\n"
	var upstreamValue any
	if err := json.Unmarshal([]byte(upstream), &upstreamValue); err != nil {
		t.Fatalf("the fixture is not JSON: %v", err)
	}
	f := newDomainFixture(t, true)
	f.fake.answer = upstream
	for _, op := range []string{"list", "issue", "verify"} {
		response := f.do(f.handlersByOp()[op], uuid.New(), "owner", "", "corp.example.test", domainBodyFor(op))
		body, header := response.Body.String(), response.Result().Header
		if response.Code != http.StatusOK || body != want {
			t.Errorf("%s: %d %q, want 200 %q", op, response.Code, body, want)
		}
		if got := header.Get("Content-Type"); got != "application/json" {
			t.Errorf("%s: Content-Type %q, want application/json", op, got)
		}
		if got := header.Get("Content-Length"); got != "" && got != strconv.Itoa(len(body)) {
			t.Errorf("%s: Content-Length %s for a %d-byte body", op, got, len(body))
		}
		var bodyValue any
		if err := json.Unmarshal([]byte(body), &bodyValue); err != nil || !reflect.DeepEqual(bodyValue, upstreamValue) {
			t.Errorf("%s: body value %v (%v), want auth-service's value %v", op, bodyValue, err, upstreamValue)
		}
	}
}

// CONTROL. The client's "answer is not JSON" failure (authprovision's Core) is the named 503, never a 200 and never a
// write of auth-service's bytes.
func TestSSODomainNonJSONUpstreamIsTheNamed503(t *testing.T) {
	f := newDomainFixture(t, true)
	f.fake.err = fmt.Errorf("%w: answer is not JSON", authprovision.ErrUnavailable)
	for _, op := range []string{"list", "issue", "verify"} {
		response := f.do(f.handlersByOp()[op], uuid.New(), "owner", "", "corp.example.test", domainBodyFor(op))
		header := response.Result().Header
		if response.Code != http.StatusServiceUnavailable || reasonCodeOf(t, response.Body.Bytes()) != "sso_domain_proof_unavailable" ||
			header.Get("Retry-After") != "5" || !strings.HasPrefix(header.Get("Content-Type"), "application/json") {
			t.Errorf("%s: %d %s (Retry-After %q, Content-Type %q), want 503 sso_domain_proof_unavailable with Retry-After 5", op,
				response.Code, response.Body, header.Get("Retry-After"), header.Get("Content-Type"))
		}
	}
}
