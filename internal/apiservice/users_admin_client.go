package apiservice

import (
	"fmt"

	"github.com/full-chaos/dev-health-go/workloadtoken"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
)

// usersAdminClient is the client of auth-service's user-admin routes, over the one workload client (owned users need
// AUTH_PROXY_SESSIONS, whose credential builds it); nil when there is no workload client, and then the admin users
// writes answer 503.
func usersAdminClient(cfg AuthProxyConfig, workload *workloadtoken.Client) (authprovision.UsersAdmin, error) {
	if workload == nil {
		return nil, nil
	}
	core, err := authprovision.NewWorkloadCore(cfg.Upstream, workload, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("auth-service user-admin client: %w", err)
	}
	return authprovision.NewUsersClient(core), nil
}
