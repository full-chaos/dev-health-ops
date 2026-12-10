package sso

import (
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

// CHAOS-14992: an auth-service 429 reaches the client through the real domain client; go-api forwards its Retry-After
// when it is a valid RFC 9110 value (delta-seconds, or an HTTP-date in any of the three forms), byte for byte, and
// drops any other value. want "" means no Retry-After header at all.
func assertForwardedRetryAfter(t *testing.T, upstream, want string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if upstream != "" {
			w.Header().Set("Retry-After", upstream)
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"reason_code":"rate_limited"}`)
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
		values := response.Result().Header.Values("Retry-After")
		if response.Code != http.StatusTooManyRequests || reasonCodeOf(t, response.Body.Bytes()) != "rate_limited" {
			t.Errorf("%s: %d %s, want 429 rate_limited", op, response.Code, response.Body)
		}
		if want == "" && len(values) != 0 || want != "" && (len(values) != 1 || values[0] != want) {
			t.Errorf("%s: upstream Retry-After %q gave %q, want %q", op, upstream, values, want)
		}
	}
}

func TestSSODomain429RetryAfterZeroIsForwarded(t *testing.T) {
	assertForwardedRetryAfter(t, "0", "0")
}

func TestSSODomain429RetryAfterLeadingZerosAreForwardedAsReceived(t *testing.T) {
	assertForwardedRetryAfter(t, "003", "003")
}

func TestSSODomain429RetryAfterAboveTheOldClampIsForwarded(t *testing.T) {
	assertForwardedRetryAfter(t, "99999999999", "99999999999")
}

func TestSSODomain429RetryAfterIMFFixdateIsForwarded(t *testing.T) {
	assertForwardedRetryAfter(t, "Sun, 06 Nov 1994 08:49:37 GMT", "Sun, 06 Nov 1994 08:49:37 GMT")
}

func TestSSODomain429RetryAfterRFC850DateIsForwarded(t *testing.T) {
	assertForwardedRetryAfter(t, "Sunday, 06-Nov-94 08:49:37 GMT", "Sunday, 06-Nov-94 08:49:37 GMT")
}

func TestSSODomain429RetryAfterAsctimeDateIsForwarded(t *testing.T) {
	assertForwardedRetryAfter(t, "Sun Nov  6 08:49:37 1994", "Sun Nov  6 08:49:37 1994")
}

// CONTROLS (green at base and after).
func TestSSODomain429RetryAfterThirtyIsForwarded(t *testing.T) {
	assertForwardedRetryAfter(t, "30", "30")
}

func TestSSODomain429RetryAfterNegativeIsDropped(t *testing.T) {
	assertForwardedRetryAfter(t, "-1", "")
}

func TestSSODomain429RetryAfterTextIsDropped(t *testing.T) {
	assertForwardedRetryAfter(t, "abc", "")
}

func TestSSODomain429RetryAfterEmptyIsDropped(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header()["Retry-After"] = []string{""}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"reason_code":"rate_limited"}`)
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
	response := f.do(f.h.listDomains, uuid.New(), "owner", "", "", nil)
	if values := response.Result().Header.Values("Retry-After"); response.Code != http.StatusTooManyRequests || len(values) != 0 {
		t.Errorf("%d, Retry-After %q, want 429 with none", response.Code, values)
	}
}

func TestSSODomain429RetryAfterFractionIsDropped(t *testing.T) {
	assertForwardedRetryAfter(t, "1.5", "")
}

func TestSSODomain429RetryAfterBadDateIsDropped(t *testing.T) {
	assertForwardedRetryAfter(t, "Sun, 32 Nov 1994 08:49:37 GMT", "")
}
