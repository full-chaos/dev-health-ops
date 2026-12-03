package restcore

import (
	"strings"
	"testing"
)

// CHAOS-7948: the Python reference is retired, so the NotFound text no longer carries the request URL.
func TestNotFoundTextHoldsNoURLTail(t *testing.T) {
	for _, row := range []struct{ name, basePath, apiPath string }{
		{"plain base path", "/api/v3", "/orgs/acme/repos?per_page=100"},
		{"no base path", "", "/orgs/acme/repos?per_page=100"},
		{"credential in the base path", "/token/plantedbasepathmarker7948/api/v3", "/orgs/acme/repos"},
	} {
		t.Run(row.name, func(t *testing.T) {
			message := notFoundText(t, row.basePath, row.apiPath)
			if want := "github resource not found on GET " + row.apiPath; message != want {
				t.Fatalf("NotFound text = %q, want %q", message, want)
			}
			if strings.Contains(message, "://") || strings.Contains(message, "plantedbasepathmarker7948") {
				t.Fatalf("NotFound text holds a URL tail: %s", message)
			}
		})
	}
}
