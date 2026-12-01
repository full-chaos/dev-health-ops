package ssoprovider

import (
	"errors"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
)

// Save refuses exactly the default_role values sign-in refuses: the two read one helper.
func TestSignInRoleAndSaveRefusalAgree(t *testing.T) {
	for _, raw := range []string{"owner", "root", "", "viewer", "member", "admin", "unknown", "Admin", " member", "superuser"} {
		_, signIn := identity.SignInRole(raw)
		refused := errors.Is(checkDefaultRole(raw), ErrDefaultRoleRefused)
		if refused == signIn {
			t.Errorf("default_role %q: sign-in grants it = %v, save refuses it = %v", raw, signIn, refused)
		}
	}
}
