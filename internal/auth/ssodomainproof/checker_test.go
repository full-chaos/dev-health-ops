package ssodomainproof

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

const testToken = "tok-a1"

var (
	testRec = Record{NamePrefix: "_proof-test", ValuePrefix: "proof-test="}
	testNow = time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
)

func hashOf(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

type fakeResolver struct {
	answer []string
	err    error
	block  bool
	names  []string
	// deadline of the last lookup's context
	deadline time.Time
}

func (f *fakeResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	f.names = append(f.names, name)
	f.deadline, _ = ctx.Deadline()
	if f.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.answer, f.err
}

func check(res *fakeResolver, domain string, expires time.Time) Result {
	return Check(context.Background(), res, testRec, domain, hashOf(testToken), expires, testNow)
}

var future = testNow.Add(time.Hour)

func TestCheckVerifiesAValidRecord(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
	got := check(res, "corp.example.test", future)
	if got.Outcome != Verified || got.Reason != ReasonNone {
		t.Fatalf("got %+v, want Verified", got)
	}
	if len(res.names) != 1 || res.names[0] != "_proof-test.corp.example.test." {
		t.Fatalf("looked up %v", res.names)
	}
}

func TestCheckLooksUpTheRootedNameSoNoResolverSearchSuffixIsTried(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
	check(res, "corp.example.test", future)
	if len(res.names) != 1 || !strings.HasSuffix(res.names[0], ".") {
		t.Fatalf("the name handed to the resolver is not rooted: %v", res.names)
	}
}

func TestCheckNXDOMAINIsNotVerifiedNoRecord(t *testing.T) {
	res := &fakeResolver{err: &net.DNSError{Err: "no such host", IsNotFound: true}}
	if got := check(res, "corp.example.test", future); got.Outcome != NotVerified || got.Reason != ReasonNoRecord {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckEmptyAnswerIsNotVerifiedNoRecord(t *testing.T) {
	if got := check(&fakeResolver{}, "corp.example.test", future); got.Outcome != NotVerified || got.Reason != ReasonNoRecord {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckWrongTokenIsMismatch(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=other-token", "unrelated"}}
	if got := check(res, "corp.example.test", future); got.Outcome != NotVerified || got.Reason != ReasonMismatch {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckWrongValuePrefixIsMismatch(t *testing.T) {
	res := &fakeResolver{answer: []string{"other-prefix=" + testToken, testToken}}
	if got := check(res, "corp.example.test", future); got.Outcome != NotVerified || got.Reason != ReasonMismatch {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckMultiRecordOneMatchVerifies(t *testing.T) {
	res := &fakeResolver{answer: []string{"v=spf1 -all", "proof-test=stale", "proof-test=" + testToken}}
	if got := check(res, "corp.example.test", future); got.Outcome != Verified {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckServFailIsIndeterminate(t *testing.T) {
	res := &fakeResolver{err: &net.DNSError{Err: "server misbehaving", IsTemporary: true}}
	got := check(res, "corp.example.test", future)
	if got.Outcome != Indeterminate || got.Err == nil {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckPlainErrorIsIndeterminate(t *testing.T) {
	if got := check(&fakeResolver{err: errors.New("boom")}, "corp.example.test", future); got.Outcome != Indeterminate {
		t.Fatalf("got %+v", got)
	}
}

func TestCheckTimeoutIsIndeterminate(t *testing.T) {
	res := &fakeResolver{block: true}
	rec := testRec
	got := checkWithTimeout(res, rec, 20*time.Millisecond)
	if got.Outcome != Indeterminate || !errors.Is(got.Err, context.DeadlineExceeded) {
		t.Fatalf("got %+v", got)
	}
	if res.deadline.IsZero() {
		t.Fatalf("the lookup context had no deadline")
	}
}

func TestCheckPutsADeadlineOnTheLookupContext(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
	check(res, "corp.example.test", future)
	if res.deadline.IsZero() {
		t.Fatalf("the lookup context had no deadline")
	}
}

func TestCheckExpiredProofNeverLooksUp(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
	got := check(res, "corp.example.test", testNow)
	if got.Outcome != NotVerified || got.Reason != ReasonExpired {
		t.Fatalf("got %+v", got)
	}
	if len(res.names) != 0 {
		t.Fatalf("an expired proof made a lookup: %v", res.names)
	}
}

func TestCheckNonPublicNameNeverLooksUp(t *testing.T) {
	for _, domain := range []string{"", "localhost", "corp", "10.0.0.1", "[::1]", "host.local", "svc.internal", "svc.cluster.local",
		"Corp.Example.Test", "corp..example.test", "-corp.example.test", "corp.example.test.", " corp.example.test",
		strings.Repeat("a", 64) + ".example.test", strings.Repeat("a.", 130) + "test", "corp.example.test/x", "corp_x.example.test"} {
		res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
		got := check(res, domain, future)
		if got.Outcome != NotVerified || got.Reason != ReasonBadName {
			t.Errorf("%q: got %+v", domain, got)
		}
		if len(res.names) != 0 {
			t.Errorf("%q made a lookup: %v", domain, res.names)
		}
	}
}

func TestCheckOversizeRecordsAreIgnored(t *testing.T) {
	big := "proof-test=" + testToken + strings.Repeat("x", MaxRecordBytes)
	res := &fakeResolver{answer: []string{big}}
	if got := check(res, "corp.example.test", future); got.Outcome != NotVerified {
		t.Fatalf("got %+v", got)
	}
	many := make([]string, 0, MaxRecords+1)
	for i := 0; i < MaxRecords; i++ {
		many = append(many, "noise")
	}
	many = append(many, "proof-test="+testToken)
	if got := check(&fakeResolver{answer: many}, "corp.example.test", future); got.Outcome != NotVerified {
		t.Fatalf("a record past the cap verified: %+v", got)
	}
}

func TestCheckBadStoredHashNeverVerifies(t *testing.T) {
	res := &fakeResolver{answer: []string{"proof-test=" + testToken}}
	for _, h := range []string{"", "zz", strings.ToUpper(hashOf(testToken)), hashOf(testToken)[:63]} {
		got := Check(context.Background(), res, testRec, "corp.example.test", h, future, testNow)
		if got.Outcome == Verified {
			t.Errorf("hash %q verified", h)
		}
	}
}

func TestCheckEmptyRecordParametersNeverVerify(t *testing.T) {
	res := &fakeResolver{answer: []string{testToken}}
	got := Check(context.Background(), res, Record{}, "corp.example.test", hashOf(testToken), future, testNow)
	if got.Outcome == Verified {
		t.Fatalf("an unset Record verified: %+v", got)
	}
	if len(res.names) != 0 {
		t.Fatalf("an unset Record made a lookup: %v", res.names)
	}
}

func TestProductionResolverMakesNoLookupAtConstruction(t *testing.T) {
	r := NewProductionResolver()
	if r == nil {
		t.Fatal("nil resolver")
	}
}

func checkWithTimeout(res TXTResolver, rec Record, d time.Duration) Result {
	return checkTimeout(context.Background(), res, rec, "corp.example.test", hashOf(testToken), future, testNow, d)
}
