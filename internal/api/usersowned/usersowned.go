// Package usersowned is go-api's side of the retired users-owned switch
// (AUTH_USERS_OWNED): auth-service owns users, go-api writes no public.users
// row, and Check is the one reader of the switch.
package usersowned

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// Env is the retired switch.
const Env = "AUTH_USERS_OWNED"

// Reason is the machine-readable answer of a refused operation.
const Reason = "operation_moved"

// Message is the human-readable answer of a refused operation.
const Message = "This operation is served by the authentication service while it owns users"

// ErrRefused is the refusal of a users write go-api does not serve.
var ErrRefused = errors.New(Message)

var warnOnce sync.Once

// Check reads the switch: unset, empty, true and false are accepted, any other
// value is an error. Users are always owned, so a value other than true is
// ignored with one WARN per process that names the switch and the value.
func Check(lookup func(string) (string, bool), logger *slog.Logger) error {
	raw, _ := lookup(Env)
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true":
		return nil
	case "", "false":
	default:
		return fmt.Errorf("%s must be true or false", Env)
	}
	warnOnce.Do(func() {
		logger.Warn(Env+" ignored: users are owned", slog.String("name", Env), slog.String("value", raw))
	})
	return nil
}

// Write answers a refused request: 409 with the message and the reason.
func Write(w http.ResponseWriter) {
	detail := pyjson.NewObject()
	detail.Set("message", Message)
	detail.Set("reason", Reason)
	policy.WriteDetail(w, http.StatusConflict, detail, nil)
}
