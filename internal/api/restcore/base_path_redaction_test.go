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

func TestNotFoundTextHoldsNeitherTheResourcePathNorTheOpaqueBaseSegment(t *testing.T) {
	core := coreWith(nil, nil)
	core.HTTP = &http.Client{Transport: statusTransport{status: 404}}
	core.IsRetryable = func(Response) bool { return false }
	core.BaseURL = "https://host.test/Zq81xT/api/v3"
	_, err := core.Get(context.Background(), "https://host.test/Zq81xT/api/v3/orgs/token-team/repos", "GET /probe")
	if err == nil {
		t.Fatal("no error")
	}
	if err.Error() != "github resource not found on GET /probe" || strings.Contains(err.Error(), "Zq81xT") {
		t.Fatalf("text = %s", err.Error())
	}
}

func TestRedactRequestURLHidesPathParameterInKeptResourcePath(t *testing.T) {
	for name, row := range map[string]struct{ raw, base, exact string }{
		"gitlab raw parameter":     {"https://host.test/api/v4/groups/g;access_token=Zq81xT/projects", "https://host.test/api/v4", "https://host.test/api/v4/groups/g;access_token=[REDACTED]/projects"},
		"gitlab encoded parameter": {"https://host.test/api/v4/groups/g%3Bprivate_token%3DZq81xT/projects", "https://host.test/api/v4", ""},
		"github default base":      {"https://api.github.com/orgs/g;access_token=Zq81xT/repos", "https://api.github.com", "https://api.github.com/orgs/g;access_token=[REDACTED]/repos"},
	} {
		got := redactRequestURL(row.raw, row.base)
		if strings.Contains(got, "Zq81xT") || !strings.Contains(got, "[REDACTED]") || (row.exact != "" && got != row.exact) {
			t.Errorf("%s: redactRequestURL(%q, %q) = %q", name, row.raw, row.base, got)
		}
	}
}
