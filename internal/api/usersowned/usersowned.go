// Package usersowned is go-api's side of the retired users-owned switch
// (AUTH_USERS_OWNED): auth-service owns users and go-api writes no public.users
// row. This package holds the answer of a refused operation; the switch itself
// is read only by internal/platform/usersownedswitch.
package usersowned

import (
	"errors"
	"net/http"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// Reason is the machine-readable answer of a refused operation.
const Reason = "operation_moved"

// Message is the human-readable answer of a refused operation.
const Message = "This operation is served by the authentication service while it owns users"

// ErrRefused is the refusal of a users write go-api does not serve.
var ErrRefused = errors.New(Message)

// Write answers a refused request: 409 with the message and the reason.
func Write(w http.ResponseWriter) {
	detail := pyjson.NewObject()
	detail.Set("message", Message)
	detail.Set("reason", Reason)
	policy.WriteDetail(w, http.StatusConflict, detail, nil)
}
