package credentials

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/externalurl"
	"github.com/full-chaos/dev-health-ops/internal/api/githubcode"
	"github.com/full-chaos/dev-health-ops/internal/api/gitlabcode"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/httpguard"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/redirectprobe"
)

// classHosts maps "<class>.example.test" to one address of each non-public class.
var classHosts = map[string]string{
	"loopback.example.test":    "127.0.0.1",
	"loopback6.example.test":   "::1",
	"private.example.test":     "10.1.2.3",
	"private192.example.test":  "192.168.1.1",
	"ula.example.test":         "fd00:20::5",
	"linklocal.example.test":   "169.254.1.1",
	"metadata.example.test":    "169.254.169.254",
	"unspecified.example.test": "0.0.0.0",
	"reserved.example.test":    "240.0.0.1",
}

func classHostLookup(_ context.Context, host string) ([]netip.Addr, error) {
	if address, ok := classHosts[host]; ok {
		return []netip.Addr{netip.MustParseAddr(address)}, nil
	}
	return selfHostedLookup(context.Background(), host)
}

// adminPathAnswers is the answer of each credential admin path for a stored base URL: the connection test's error
// detail (probe "<name>") and the repository listing's status and body (list "<provider>").
func adminPathAnswers(t *testing.T, h handlers, base string) map[string]string {
	t.Helper()
	answers := map[string]string{}
	for _, probe := range connectionProbes(t) {
		ok, details, err := probe.run(h, context.Background(), credentialObject(probe.creds(base)))
		var detail pyjson.Value
		if details != nil {
			detail, _ = details.Get("error")
		}
		answers["probe "+probe.name] = strings.Join([]string{boolText(ok), pyjson.Str(detail), errText(err)}, " | ")
	}
	for _, provider := range []string{"gitlab", "github"} {
		key := "base_url"
		if provider == "gitlab" {
			key = "url"
		}
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/credentials/x/repos", nil)
		credential := &repoCredential{provider: provider, decrypted: credentialObject(map[string]string{"token": "tok", key: base})}
		if provider == "gitlab" {
			h.listGitLabRepos(recorder, request, credential, "", "", nil)
		} else {
			h.listGitHubRepos(recorder, request, credential, "", "", nil)
		}
		answers["list "+provider] = http.StatusText(recorder.Code) + " | " + recorder.Body.String()
	}
	return answers
}

func boolText(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// An address that is not in the list (R2), or a never-allowed address that is (R3), is refused on every credential
// admin path, and the provider is never called: by the URL check with its text, or, for an address the URL check
// passes (the metadata address inside the shared range, multicast), by the dial with the class.
func TestAnUnlistedOrNeverAllowedProviderAddressIsRefusedOnTheCredentialPaths(t *testing.T) {
	server, hits := selfHostedProvider(t)
	_, port, _ := strings.Cut(strings.TrimPrefix(server.URL, "http://"), ":")
	for _, row := range []struct {
		list []string
		base string
		want string
	}{
		{[]string{"100.64.0.0/10"}, "http://100.100.100.200:" + port, "the address is not public (metadata)"},
		{[]string{"224.0.0.0/4"}, "http://224.0.0.1:" + port, "the address is not public (multicast)"},
		{[]string{"10.20.0.0/16"}, server.URL, "Connection to localhost is not allowed"},
		{[]string{"10.20.0.0/16"}, "http://loopback.example.test:" + port, "Connection to private/internal networks is not allowed"},
		{[]string{"10.20.0.0/16"}, "http://private192.example.test:" + port, "Connection to private/internal networks is not allowed"},
		{[]string{"127.0.0.0/8", "169.254.169.254/32"}, "http://metadata.example.test:" + port, "Connection to private/internal networks is not allowed"},
		{[]string{"127.0.0.0/8", "169.254.0.0/16"}, "http://linklocal.example.test:" + port, "Connection to private/internal networks is not allowed"},
	} {
		h := listedLoopbackHandlers(t, row.list...)
		h.lookup = classHostLookup
		for path, answer := range adminPathAnswers(t, h, row.base) {
			want := row.want
			if dial := strings.HasPrefix(want, "the address"); dial && path == "probe github app" {
				want = "GitHub App authentication failed"
			} else if dial && strings.HasPrefix(path, "list ") {
				want = ""
			}
			if !strings.Contains(answer, want) || strings.HasPrefix(answer, "true") || strings.HasPrefix(answer, "OK") {
				t.Errorf("list %v base %s: %s = %q, want the refusal %q", row.list, row.base, path, answer, want)
			}
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("the provider received %d requests", hits.Load())
	}
}

// With PROVIDER_EGRESS_ALLOW_CIDRS empty, every credential admin path answers each non-public address class as
// externalurl.Validate answers it (R6): the same refusal, byte for byte, for the address forms and the host names,
// "localhost." (resolving to 127.0.0.1) and a zoned IPv6 literal included.
func TestAnEmptyProviderListAnswersEveryAddressClassAsValidate(t *testing.T) {
	server, hits := selfHostedProvider(t)
	_, port, _ := strings.Cut(strings.TrimPrefix(server.URL, "http://"), ":")
	h := listedLoopbackHandlers(t)
	lookup := func(ctx context.Context, host string) ([]netip.Addr, error) {
		if strings.ToLower(host) == "localhost." {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		return classHostLookup(ctx, host)
	}
	h.lookup = lookup
	bases := []string{server.URL, "http://localhost:" + port, "http://0.0.0.0:" + port, "http://[::1]:" + port,
		"http://localhost.:" + port, "http://LOCALHOST.:" + port}
	for host := range classHosts {
		bases = append(bases, "http://"+host+":"+port)
	}
	for _, base := range bases {
		_, want := externalurl.Validate(context.Background(), base, lookup)
		if want == "" {
			t.Fatalf("Validate passes %s: the row measures nothing", base)
		}
		for path, answer := range adminPathAnswers(t, h, base) {
			if !strings.Contains(answer, want) {
				t.Errorf("%s: %s = %q, want Validate's %q", base, path, answer, want)
			}
		}
	}
	// An address Validate passes but the dial refuses (shared address space, the metadata address inside it, multicast)
	// is refused at connect, with the text externalurl.GuardedTransport gives it (the App mint maps every failure to
	// its own text, and the repository listings answer no success).
	for _, address := range []string{"100.64.0.1", "100.100.100.200", "224.0.0.1"} {
		base := "http://" + address + ":" + port
		if ok, _ := externalurl.Validate(context.Background(), base, lookup); !ok {
			t.Fatalf("Validate refuses %s: the row measures the URL check, not the dial", base)
		}
		for path, answer := range adminPathAnswers(t, h, base) {
			want := "Connection to private/internal networks is not allowed"
			switch {
			case path == "probe github app":
				want = "GitHub App authentication failed"
			case strings.HasPrefix(path, "list "):
				want = ""
			}
			if !strings.Contains(answer, want) || strings.HasPrefix(answer, "true") || strings.HasPrefix(answer, "OK") {
				t.Errorf("%s: %s = %q, want a refusal with %q", base, path, answer, want)
			}
		}
	}
	// Validate passes a zoned unique-local literal, so no path answers it with a URL check refusal, and none succeeds.
	zoned := "http://[fd00:20::5%25eth0]:" + port
	if ok, _ := externalurl.Validate(context.Background(), zoned, lookup); !ok {
		t.Fatalf("Validate refuses %s: the row measures the URL check, not what follows it", zoned)
	}
	for path, answer := range adminPathAnswers(t, h, zoned) {
		detail := strings.TrimPrefix(answer, "false | ")
		if strings.HasPrefix(path, "list ") {
			detail = strings.TrimPrefix(answer, "Bad Request | {\"detail\":\"")
		}
		if strings.HasPrefix(answer, "true") || strings.HasPrefix(answer, "OK") || isValidateDetail(detail) {
			t.Errorf("%s: %s = %q, want no success and no URL check refusal", zoned, path, answer)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("the provider received %d requests", hits.Load())
	}
}

// With the list in force, the admin probe client keeps its policy on the provider egress transport: no client timeout
// of its own (each call brings one), no redirect policy of its own (send, NewGitHubAppAuth and restcore refuse
// redirects), no proxy, the TLS and connection settings of httpguard.Transport(), and the provider guard itself
// (guarding it again returns it). The repository listing uses the same client.
func TestTheAdminProbeClientKeepsItsPolicyOnTheProviderTransport(t *testing.T) {
	h := listedLoopbackHandlers(t, "127.0.0.0/8")
	client := h.client
	if client.Timeout != 0 || client.CheckRedirect != nil || h.repoClient != client {
		t.Fatalf("client timeout %v, redirect policy set %v, repository client shared %v", client.Timeout, client.CheckRedirect != nil, h.repoClient == client)
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T, want the guarded *http.Transport", client.Transport)
	}
	if transport.Proxy != nil || transport.DialContext == nil || transport.DialTLSContext != nil {
		t.Fatalf("proxy set %v, dialer set %v, TLS dialer set %v: want no proxy and the guarded dialer", transport.Proxy != nil, transport.DialContext != nil, transport.DialTLSContext != nil)
	}
	base := httpguard.Transport()
	if !reflect.DeepEqual(transport.TLSClientConfig, base.TLSClientConfig) || transport.TLSHandshakeTimeout != base.TLSHandshakeTimeout ||
		transport.ForceAttemptHTTP2 != base.ForceAttemptHTTP2 || transport.MaxIdleConns != base.MaxIdleConns || transport.IdleConnTimeout != base.IdleConnTimeout {
		t.Fatalf("TLS or connection settings differ from httpguard.Transport()")
	}
	if egressguard.Wrap(transport) != http.RoundTripper(transport) {
		t.Fatal("the transport is not the provider egress guard's clone")
	}
}

// On the listed path, the production client (not a test transport) still follows no redirect with the credential: the
// probe's send, the GitHub App token mint and both repository listings.
func TestTheListedAdminPathsFollowNoRedirect(t *testing.T) {
	h := listedLoopbackHandlers(t, "127.0.0.0/8")
	for _, row := range []struct {
		name string
		call func(t *testing.T, base string)
	}{
		{"send", func(_ *testing.T, base string) {
			_, _ = h.send(context.Background(), 5*time.Second, http.MethodGet, base+"/user", map[string]string{"PRIVATE-TOKEN": "SECRET"}, nil)
		}},
		{"app mint", func(t *testing.T, base string) {
			gc := &githubCredentials{appID: "1", privateKey: testPrivateKey(t), installationID: "2", app: true}
			_, _ = h.mintInstallationToken(context.Background(), gc, base)
		}},
		{"github list", func(_ *testing.T, base string) {
			_, _ = githubcode.Client{Token: "SECRET", BaseURL: base, HTTP: withTimeout(h.repoClient, time.Second)}.ListRepositories(context.Background(), githubcode.ListOptions{Org: "acme"})
		}},
		{"gitlab list", func(_ *testing.T, base string) {
			_, _ = gitlabcode.Client{Token: "SECRET", BaseURL: base, HTTP: withTimeout(h.repoClient, time.Second)}.ListProjects(context.Background(), gitlabcode.ListOptions{})
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			probe := redirectprobe.New(t)
			row.call(t, probe.Base.URL)
			probe.Assert(t)
		})
	}
}
