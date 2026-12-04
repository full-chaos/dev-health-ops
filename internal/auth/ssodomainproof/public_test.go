package ssodomainproof

import (
	"bytes"
	"encoding/base64"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/auditwire"
)

// migration 0060's domain CHECK, copied: every name NormalizeDomain admits must also pass it.
var tableDomainCheck = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func TestNormalizeDomainAdmitsOnlyPublicNamesTheTableStores(t *testing.T) {
	for raw, want := range map[string]string{
		"corp.example.test":                       "corp.example.test",
		" Corp.Example.Test. ":                    "corp.example.test",
		"xn--bcher-kva.example":                   "xn--bcher-kva.example",
		"a-b.c-d.example.test":                    "a-b.c-d.example.test",
		strings.Repeat("a", 63) + ".example.test": strings.Repeat("a", 63) + ".example.test",
	} {
		got, ok := NormalizeDomain(raw)
		if !ok || got != want {
			t.Errorf("%q: %q %v, want %q", raw, got, ok, want)
		}
		if !tableDomainCheck.MatchString(got) || len(got) > 253 {
			t.Errorf("%q is admitted but the table refuses %q", raw, got)
		}
	}
	for _, raw := range []string{"", ".", "example", "localhost", "corp.local", "printer.corp", "x.internal", "a.home", "b.lan",
		"1.in-addr.arpa", "192.0.2.10", "10.0.0.1.", "a_b.example.test", "-a.example.test", "a-.example.test", "bücher.example.test",
		"corp..example.test", "corp.example.test..", strings.Repeat("a", 64) + ".example.test", strings.Repeat("a.", 127) + "test", "1.2.3.4.5.6",
		"corp example.test", "*.example.test"} {
		if got, ok := NormalizeDomain(raw); ok {
			t.Errorf("%q is admitted as %q", raw, got)
		}
	}
}

func TestPublicNameIsTheRuleCheckApplies(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
	for _, domain := range []string{"corp.local", "192.0.2.10", "example"} {
		if PublicName(domain) {
			t.Fatalf("%q is public", domain)
		}
		if got := check(res, domain, future); got.Outcome != NotVerified || got.Reason != ReasonBadName {
			t.Fatalf("Check of %q: %+v, want not verified bad_domain", domain, got)
		}
	}
	if !PublicName("corp.example.test") {
		t.Fatal("corp.example.test is not public")
	}
}

// The token is 32 bytes of the source in unpadded base64url; the stored form is its lowercase hex SHA-256, the form
// Check compares the published value against.
func TestNewTokenReadsThirtyTwoBytesAndHashesTheText(t *testing.T) {
	source := bytes.NewReader(bytes.Repeat([]byte{0xfb}, 64))
	token, hash, err := NewToken(source)
	if err != nil {
		t.Fatal(err)
	}
	if token != base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0xfb}, 32)) || len(token) != 43 {
		t.Fatalf("token %q, want 32 bytes 0xfb in unpadded base64url", token)
	}
	if source.Len() != 32 {
		t.Fatalf("the source has %d bytes left, want 32 (one token reads 32)", source.Len())
	}
	if hash != HashToken(token) || hash != hashOf(token) {
		t.Fatalf("hash %q is not the SHA-256 hex of the token", hash)
	}
	res := &fakeResolver{answer: []string{RecordValue(token)}}
	if got := Check(t.Context(), res, DefaultRecord, "corp.example.test", hash, future, testNow); got.Outcome != Verified {
		t.Fatalf("the published value of a new token does not verify: %+v", got)
	}
	if got := res.names; len(got) != 1 || got[0] != RecordName("corp.example.test")+"." {
		t.Fatalf("lookup names %v, want the record name, rooted", got)
	}
	if _, _, err := NewToken(bytes.NewReader(make([]byte, 31))); err == nil {
		t.Fatal("a short source gave a token")
	}
	if _, _, err := NewToken(nil); err == nil {
		t.Fatal("no source gave a token")
	}
}

func TestTheRecordIsTheOwnerDefault(t *testing.T) {
	if RecordName("corp.example.test") != "_devhealth-sso.corp.example.test" || RecordValue("abc") != "devhealth-sso=abc" {
		t.Fatalf("record %q = %q", RecordName("corp.example.test"), RecordValue("abc"))
	}
	if DefaultRecord.NamePrefix != RecordNamePrefix || DefaultRecord.ValuePrefix != RecordValuePrefix {
		t.Fatalf("DefaultRecord %+v", DefaultRecord)
	}
	if PendingWindow != 7*24*time.Hour || VerifiedValidity != 365*24*time.Hour {
		t.Fatalf("windows %v %v", PendingWindow, VerifiedValidity)
	}
}

// Every audit row the store writes passes the audit allowlist and the audit-event.v1 wire schema: the row's attributes
// are the target id and the caller.
func TestTheStoreAuditRowsPassTheAllowlist(t *testing.T) {
	actor, workload := uuid.New(), uuid.New()
	request := uuid.NewString()
	a := Actor{PrincipalID: &actor, RequestID: &request, Caller: audit.Caller{Workload: &workload, JTI: "abcdefghijklmnopqrstuvwx"}}
	for _, event := range []string{EventIssued, EventChecked, EventVerified, EventLapsed, EventDeleted} {
		row := Store{}.auditEvent(event, uuid.New(), uuid.New(), a)
		if err := audit.ValidateAttributes(row.Attributes); err != nil {
			t.Errorf("%s: %v", event, err)
		}
		auditwire.MustValidate(t, row)
		if row.ActorPrincipalID == nil || *row.ActorPrincipalID != actor.String() || row.OrganizationID == nil {
			t.Errorf("%s: the row lacks its actor or organization: %+v", event, row)
		}
	}
}

func TestProofIsCurrentOnlyWhileVerifiedAndUnexpired(t *testing.T) {
	for name, c := range map[string]struct {
		p    Proof
		want bool
	}{
		"verified, unexpired": {Proof{State: StateVerified, ExpiresAt: testNow.Add(time.Second)}, true},
		"verified, expired":   {Proof{State: StateVerified, ExpiresAt: testNow}, false},
		"pending, unexpired":  {Proof{State: StatePending, ExpiresAt: testNow.Add(time.Hour)}, false},
	} {
		if got := c.p.Current(testNow); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

func TestStoreFaultKeepsTheDomainRefusals(t *testing.T) {
	for _, err := range []error{ErrNotFound, ErrAlreadyVerified, ErrClaimed, ErrChanged} {
		if got := fault(err); got != err {
			t.Errorf("%v became %v", err, got)
		}
	}
	if got := fault(errors.New("boom")); !errors.Is(got, ErrStore) {
		t.Errorf("a store error is %v, want ErrStore", got)
	}
}
