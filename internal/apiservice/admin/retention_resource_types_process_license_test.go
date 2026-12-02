package admin

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
)

// A no-org admin has no org license to evaluate: only a process license
// granting custom_retention opens GET /resource-types. No database here, so
// reaching the org check would panic on the nil pool.
func TestRetentionResourceTypesNoOrgAdminProcessLicense(t *testing.T) {
	t.Cleanup(func() { licensing.SetProcessLicense(nil) })
	h := &handlers{logger: slog.Default()}
	serve := func() *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodGet, "/", nil)
		request = request.WithContext(policy.WithUser(request.Context(), &policy.User{Role: "admin", IsSuperuser: true}))
		recorder := httptest.NewRecorder()
		h.listRetentionResourceTypes(recorder, request)
		return recorder
	}

	licensing.SetProcessLicense(&licensing.ProcessLicense{Tier: "enterprise", Features: map[string]bool{retentionFeature: true}})
	granted := serve()
	if granted.Code != http.StatusOK {
		t.Fatalf("process license granting %s: %d %s", retentionFeature, granted.Code, granted.Body)
	}
	for _, resourceType := range retentionResourceTypes {
		if !strings.Contains(granted.Body.String(), resourceType) {
			t.Errorf("body lacks %q: %s", resourceType, granted.Body)
		}
	}

	licensing.SetProcessLicense(&licensing.ProcessLicense{Tier: "enterprise", Features: map[string]bool{}})
	if denied := serve(); denied.Code != http.StatusPaymentRequired {
		t.Fatalf("process license without the grant: %d %s", denied.Code, denied.Body)
	}
}
