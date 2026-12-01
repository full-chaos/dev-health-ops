package authapi

import (
	"net/http"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/ssoprovider"
)

// The store refuses a default_role that sign-in refuses; both routes answer it as 400 default_role_refused.
func TestSSOProviderRoutesAnswerAStoreDefaultRoleRefusalAs400(t *testing.T) {
	t.Parallel()
	for _, role := range []string{"owner", "root", "unknown"} {
		f := newProvFixtureFor(t, nil, nil)
		f.sso.err = ssoprovider.ErrDefaultRoleRefused
		create := encode(map[string]any{"organization_id": f.org.String(), "actor_principal_id": f.owner.String(), "name": "Acme", "protocol": "oidc",
			"oidc_config": ssoOIDCConfig(), "default_role": role})
		expectRefusal(t, f.post(PatternSSOProviderCreate, create, nil), http.StatusBadRequest, "default_role_refused")
		update := encode(map[string]any{"organization_id": f.org.String(), "actor_principal_id": f.owner.String(), "provider_id": uuid.NewString(), "default_role": role})
		expectRefusal(t, f.post(PatternSSOProviderUpdate, update, nil), http.StatusBadRequest, "default_role_refused")
	}
}
