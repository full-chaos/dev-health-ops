package teamsidentity

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// r2 G3: with the list empty, the App exchange dials as main did (externalurl.GuardedTransport under the provider wrap):
// a dial answer of a public IPv4 address and a NAT64 address whose IPv4 target is public is not refused as a
// translation answer, and the exchange connects to the IPv4 address first. The cell stops each connect at its start
// (httptrace ConnectStart, before the socket is opened; the dial goroutine stays parked there) and then cancels the
// request, so no packet leaves the host.
func TestAnEmptyListAppExchangeDialsTheIPv4OfAMixedPublicAnswer(t *testing.T) {
	t.Cleanup(egressguard.SetAllowForTest())
	withHostLookup(t, func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == selfHostedAppName {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		}
		return nil, errors.New("no such host")
	})
	t.Cleanup(egressguard.SetLookupForTest(func(_ context.Context, host string) ([]netip.Addr, error) {
		if host != selfHostedAppName {
			return nil, errors.New("no such host")
		}
		return []netip.Addr{netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("64:ff9b::5db8:d822")}, nil
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mutex sync.Mutex
	var connects []string
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{ConnectStart: func(_, address string) {
		mutex.Lock()
		connects = append(connects, address)
		mutex.Unlock()
		cancel()
		select {}
	}})
	done := make(chan error, 1)
	go func() {
		_, err := prepareDiscoveryCredential(ctx, "github", selfHostedAppCredential(t, "https://"+selfHostedAppName))
		done <- err
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the exchange neither connected nor failed")
	}
	mutex.Lock()
	defer mutex.Unlock()
	if len(connects) == 0 || connects[0] != "93.184.216.34:443" {
		t.Fatalf("connects %v (prepare = %v), want the exchange to connect to 93.184.216.34:443 first", connects, err)
	}
	var status *discoveryStatusError
	if !errors.As(err, &status) || status.Status != http.StatusUnauthorized {
		t.Fatalf("prepare = %v, want the exchange stopped by the cell's cancel (401)", err)
	}
}
