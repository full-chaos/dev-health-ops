package providersync

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

type gitLabLookupCountingDoer struct {
	inner   deploymentsWindowDoer
	mu      sync.Mutex
	lookups map[string]int
}

func (d *gitLabLookupCountingDoer) Do(request *http.Request) (*http.Response, error) {
	path := request.URL.Path
	if strings.Contains(path, "/repository/commits/") && strings.HasSuffix(path, "/merge_requests") {
		sha := strings.TrimSuffix(strings.TrimPrefix(path[strings.Index(path, "/repository/commits/"):], "/repository/commits/"), "/merge_requests")
		d.mu.Lock()
		d.lookups[sha]++
		d.mu.Unlock()
	}
	return d.inner.Do(request)
}

// A deployment outside the claim window (newer than its end, older than its start) gets no merge-request lookup; the
// in-window deployment gets one.
func TestGitLabDeploymentsOutsideTheWindowGetNoMergeRequestLookup(t *testing.T) {
	doer := &gitLabLookupCountingDoer{
		inner:   deploymentsWindowDoer{provider: "gitlab", failure: deploymentsLookup503},
		lookups: map[string]int{},
	}
	client := gitLabRepositoryClient(t, fakehttp.Client(doer), "https://gitlab.example")
	claim := nativeTestClaim("gitlab", "deployments")
	batch, err := (GitLabDeploymentsRouteHandler{}).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client, time.Date(2026, 7, 23, 12, 30, 0, 0, time.UTC),
	)
	if err != nil || len(batch.Effects) != 1 || len(batch.Effects[0].Rows) != 1 {
		t.Fatalf("err = %v, effects = %+v: want the one in-window row", err, batch.Effects)
	}
	if got := doer.lookups["abc"]; got != 1 {
		t.Errorf("in-window lookups = %d, want 1", got)
	}
	for _, sha := range []string{"newer", "older"} {
		if got := doer.lookups[sha]; got != 0 {
			t.Errorf("lookups of out-of-window deployment %q = %d, want 0", sha, got)
		}
	}
}
