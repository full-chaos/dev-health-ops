package session

import (
	"net/http"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/api/usersowned"
)

// validateChangePassword is the request model: a current password of 1 to
// 128 characters and a new one of 8 to 128, like set-password's.
func validateChangePassword(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	body, _ := policy.BodyFrom(r.Context())
	var errs pybody.Errors
	if object, ok := errs.Object(body); ok {
		errs.RequiredString(object, "current_password", 1, 128)
		errs.RequiredString(object, "new_password", 8, 128)
	}
	if len(errs) > 0 {
		writeGenericValidation(w)
		return nil, false
	}
	return r, true
}

// writeGenericValidation answers 422 without pydantic's per-field detail:
// that detail carries the submitted value (input) for a bad field.
func writeGenericValidation(w http.ResponseWriter) {
	refuse(w, http.StatusUnprocessableEntity, "Invalid password change request")
}

// changePasswordKey limits per signed-in user: the guard has set the
// principal before the limiter runs.
func changePasswordKey(r *http.Request) string {
	user := policy.UserFrom(r.Context())
	// The canonical UUID, as authentication reads it: a brace-wrapped or urn form of the same
	// subject must share one bucket.
	if id, ok := policy.ParsePyUUID(user.UserID); ok {
		return "change-password:" + id.String()
	}
	return "change-password:" + user.UserID
}

// changePassword is POST /api/v1/auth/change-password. auth-service serves it (the credentials forward, which owned
// users need); go-api has no local password change, so the route answers the moved-operation refusal.
func (h handlers) changePassword(w http.ResponseWriter, _ *http.Request) {
	usersowned.Write(w)
}
