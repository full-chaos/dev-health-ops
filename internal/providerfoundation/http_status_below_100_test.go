package providerfoundation

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

func TestClassifyHTTPWithMessageRefusesStatusBelow100(t *testing.T) {
	for _, status := range []int{1, 50, 99} {
		got := ClassifyHTTPWithMessage("github", status, http.Header{}, "")
		if got == nil || got.Class != ErrorPermanent || got.StatusCode != status {
			t.Errorf("status %d: got %+v, want a permanent error", status, got)
		}
	}
	if got := ClassifyHTTPWithMessage("github", 0, http.Header{}, ""); got == nil || got.Class != ErrorTransient {
		t.Errorf("status 0: got %+v, want transient", got)
	}
	for _, status := range []int{200, 204, 304} {
		if got := ClassifyHTTPWithMessage("github", status, http.Header{}, ""); got != nil {
			t.Errorf("status %d: got %+v, want nil", status, got)
		}
	}
}

func TestHTTPClientRefusesStatus099OnTheWire(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer conn.Close()
				if _, readErr := http.ReadRequest(bufio.NewReader(conn)); readErr != nil {
					return
				}
				_, _ = conn.Write([]byte("HTTP/1.1 099 Synthetic\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]"))
			}()
		}
	}()
	client := tokenClient(t, "http://"+listener.Addr().String(), fakehttp.Client(&http.Client{Timeout: 5 * time.Second}))
	client.Retry = RetryPolicy{MaxAttempts: 1, InitialWait: time.Nanosecond, MaxWait: time.Nanosecond}
	response, err := client.Do(context.Background(), http.MethodGet, "/api/v4/projects", nil)
	var providerErr *ProviderError
	if response != nil || !errors.As(err, &providerErr) || providerErr.Class != ErrorPermanent || providerErr.StatusCode != 99 {
		t.Fatalf("Do = (%v, %v), want (nil, a permanent error with status 99)", response, err)
	}
}
