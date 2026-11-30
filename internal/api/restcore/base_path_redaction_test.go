package restcore

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestRedactRequestURLRedactsOnlyTheBasePath(t *testing.T) {
	for name, row := range map[string]struct{ raw, base, want string }{
		"resource path with a protected word is kept": {"https://host.test/api/v3/orgs/token-team/repos", "https://host.test/api/v3", "https://host.test/api/v3/orgs/token-team/repos"},
		"opaque base segment is hidden":               {"https://host.test/Zq81xT/api/v3/orgs/team/repos", "https://host.test/Zq81xT/api/v3", "https://host.test/[REDACTED]/api/v3/orgs/team/repos"},
		"protected word in base is hidden":            {"https://host.test/token-abc/api/v4/projects", "https://host.test/token-abc/api/v4", "https://host.test/[REDACTED]/api/v4/projects"},
		"base without a path keeps the resource":      {"https://host.test/orgs/secret-team/repos", "https://host.test", "https://host.test/orgs/secret-team/repos"},
		"no base redacts the whole path":              {"https://host.test/orgs/token-team/repos", "", "https://host.test/orgs/[REDACTED]/repos"},
		"foreign host path falls back":                {"https://other.test/orgs/token-team/repos", "https://host.test/api/v3", "https://other.test/orgs/[REDACTED]/repos"},
	} {
		if got := redactRequestURL(row.raw, row.base); got != row.want {
			t.Fatalf("%s: redactRequestURL(%q, %q) = %q, want %q", name, row.raw, row.base, got, row.want)
		}
	}
}

func TestNotFoundTextKeepsResourcePathAndHidesOpaqueBaseSegment(t *testing.T) {
	core := coreWith(nil, nil)
	core.HTTP = &http.Client{Transport: statusTransport{status: 404}}
	core.IsRetryable = func(Response) bool { return false }
	core.BaseURL = "https://host.test/Zq81xT/api/v3"
	_, err := core.Get(context.Background(), "https://host.test/Zq81xT/api/v3/orgs/token-team/repos", "GET /probe")
	if err == nil {
		t.Fatal("no error")
	}
	if !strings.Contains(err.Error(), "https://host.test/[REDACTED]/api/v3/orgs/token-team/repos") {
		t.Fatalf("text = %s", err.Error())
	}
}
