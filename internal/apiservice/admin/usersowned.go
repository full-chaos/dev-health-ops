package admin

import (
	"net/http"

	"github.com/full-chaos/dev-health-ops/internal/api/usersowned"
)

// writeUsersOwned answers an is_superuser change of a users write while auth-service does not own the platform
// roles: 409, the moved operation.
func writeUsersOwned(w http.ResponseWriter) { usersowned.Write(w) }
