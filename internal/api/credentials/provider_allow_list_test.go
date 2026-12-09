package credentials

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// selfHostedName is the host name of a self-hosted provider; the cells map it to the fake's loopback address.
const selfHostedName = "provider.example.test"

func selfHostedLookup(_ context.Context, host string) ([]netip.Addr, error) {
	if host == selfHostedName {
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{addr}, nil
	}
	return nil, errors.New("no such host")
}

// selfHostedProvider is a fake self-hosted GitHub, GitLab and Jira on 127.0.0.1 that counts the requests it answers.
func selfHostedProvider(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/access_tokens"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"inst_ok","expires_at":"2099-01-01T00:00:00Z"}`))
		case r.URL.Path == "/user":
			_, _ = w.Write([]byte(`{"login":"octo","name":"Octo"}`))
		case r.URL.Path == "/installation/repositories":
			_, _ = w.Write([]byte(`{"total_count":0,"repositories":[]}`))
		case r.URL.Path == "/api/v4/user":
			_, _ = w.Write([]byte(`{"username":"tanuki","name":"Tanuki"}`))
		case r.URL.Path == "/rest/api/3/myself":
			_, _ = w.Write([]byte(`{"emailAddress":"jira@example.test","displayName":"Jira"}`))
		default:
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	t.Cleanup(server.Close)
	return server, &hits
}

// selfHostedBases are the two ways a stored base URL names the fake: its address and a host name that resolves to it.
func selfHostedBases(server *httptest.Server) map[string]string {
	return map[string]string{
		"address": server.URL,
		"name":    strings.Replace(server.URL, "127.0.0.1", selfHostedName, 1),
	}
}

// listedLoopbackHandlers are the production handlers (default client, default transport) with the provider allow list
// set to 127.0.0.0/8 and the host name mapped to 127.0.0.1 for the URL check and the dial.
func listedLoopbackHandlers(t *testing.T, cidrs ...string) handlers {
	t.Helper()
	prefixes := make([]netip.Prefix, len(cidrs))
	for i, cidr := range cidrs {
		prefixes[i] = netip.MustParsePrefix(cidr)
	}
	t.Cleanup(egressguard.SetAllowForTest(prefixes...))
	t.Cleanup(egressguard.SetLookupForTest(selfHostedLookup))
	return newHandlers(Deps{HostLookup: selfHostedLookup, Logger: slog.New(slog.DiscardHandler)})
}

func credentialObject(fields map[string]string) *pyjson.Object {
	object := pyjson.NewObject()
	for key, value := range fields {
		object.Set(key, value)
	}
	return object
}

type connectionProbe struct {
	name  string
	creds func(base string) map[string]string
	run   func(h handlers, ctx context.Context, creds *pyjson.Object) (bool, *pyjson.Object, error)
}

func connectionProbes(t *testing.T) []connectionProbe {
	key := testPrivateKey(t)
	return []connectionProbe{
		{"github token", func(base string) map[string]string { return map[string]string{"token": "tok", "base_url": base} }, handlers.probeGitHub},
		{"github app", func(base string) map[string]string {
			return map[string]string{"app_id": "1", "private_key": key, "installation_id": "2", "base_url": base}
		}, handlers.probeGitHub},
		{"gitlab", func(base string) map[string]string { return map[string]string{"token": "tok", "url": base} }, handlers.probeGitLab},
		{"jira", func(base string) map[string]string {
			return map[string]string{"email": "jira@example.test", "api_token": "tok", "base_url": base}
		}, handlers.probeJira},
	}
}

// A self-hosted provider whose address is in PROVIDER_EGRESS_ALLOW_CIDRS passes the connection test (GitHub with a
// token, the GitHub App token mint, GitLab, Jira): the URL check and the dial both honour the provider list.
func TestAListedSelfHostedProviderPassesTheConnectionTest(t *testing.T) {
	for _, probe := range connectionProbes(t) {
		for _, form := range []string{"address", "name"} {
			t.Run(probe.name+" by "+form, func(t *testing.T) {
				server, hits := selfHostedProvider(t)
				h := listedLoopbackHandlers(t, "127.0.0.0/8")
				ok, details, err := probe.run(h, context.Background(), credentialObject(probe.creds(selfHostedBases(server)[form])))
				if err != nil || !ok {
					var detail pyjson.Value
					if details != nil {
						detail, _ = details.Get("error")
					}
					t.Fatalf("probe = %v (detail %v, err %v), want success against the listed host", ok, detail, err)
				}
				if hits.Load() == 0 {
					t.Fatal("the fake provider received no request")
				}
			})
		}
	}
}

// A self-hosted GitLab or GitHub whose address is in PROVIDER_EGRESS_ALLOW_CIDRS lists its repositories.
func TestAListedSelfHostedProviderListsItsRepositories(t *testing.T) {
	for _, provider := range []string{"gitlab", "github"} {
		for _, form := range []string{"address", "name"} {
			t.Run(provider+" by "+form, func(t *testing.T) {
				server, hits := selfHostedProvider(t)
				h := listedLoopbackHandlers(t, "127.0.0.0/8")
				base := selfHostedBases(server)[form]
				recorder := httptest.NewRecorder()
				request := httptest.NewRequest(http.MethodGet, "/credentials/x/repos", nil)
				if provider == "gitlab" {
					h.listGitLabRepos(recorder, request, &repoCredential{provider: "gitlab", decrypted: credentialObject(map[string]string{"token": "tok", "url": base})}, "", "", nil)
				} else {
					h.listGitHubRepos(recorder, request, &repoCredential{provider: "github", decrypted: credentialObject(map[string]string{"token": "tok", "base_url": base})}, "", "", nil)
				}
				if recorder.Code != http.StatusOK {
					t.Fatalf("status %d body %s, want 200 from the listed host", recorder.Code, recorder.Body.String())
				}
				if hits.Load() == 0 {
					t.Fatal("the fake provider received no request")
				}
			})
		}
	}
}
