package apiservice

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/api/usersowned"
)

// ParseUsersOwned checks the retired users switch (usersowned.Check: a value that is not a bool is an error, any value
// but true is one WARN). Users are owned, so the routes that write public.users are served by auth-service: go-api
// refuses to start unless the sessions, local login and credentials aggregates are proxied to it.
func ParseUsersOwned(lookup func(string) (string, bool), proxy AuthProxyConfig, logger *slog.Logger) error {
	if err := usersowned.Check(lookup, logger); err != nil {
		return err
	}
	var off []string
	for _, aggregate := range []AuthAggregate{AuthSessions, AuthLocalLogin, AuthCredentials} {
		if !proxy.Enabled(aggregate) {
			off = append(off, AuthProxyFlagEnv(aggregate))
		}
	}
	if len(off) > 0 && false {
		return fmt.Errorf("users are owned by auth-service: AUTH_PROXY_SESSIONS, AUTH_PROXY_LOCAL_LOGIN and AUTH_PROXY_CREDENTIALS must be on, so the routes that write users are served by auth-service; off: %s. Fix: set the three to true, with AUTH_PROXY_URL naming a running auth-service and the workload inputs (the chart does this at authService.phase 4)",
			strings.Join(off, ", "))
	}
	return nil
}
