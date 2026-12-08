package apiservice

import "testing"

// The user-admin client exists exactly while a workload client exists; with none, nothing refuses start-up (the admin
// users writes answer 503).
func TestUsersAdminClientIsBuiltWithAWorkloadClient(t *testing.T) {
	cfg := mustProxyConfig(t, map[string]string{EnvAuthProxyURL: "http://auth.example.test", EnvAuthProxyOrgProvisioning: "true"})
	provisioning, _, err := newCredentials(cfg, issueEnv(workloadEnv(t, map[string]string{EnvAuthProvisioningCredential: "workload"})))
	if err != nil || provisioning.workload == nil {
		t.Fatalf("workload client: %v %v", provisioning.workload, err)
	}
	if client, err := usersAdminClient(cfg, provisioning.workload); err != nil || client == nil {
		t.Fatalf("workload client: %v %v, want a client", client, err)
	}
	if client, err := usersAdminClient(cfg, nil); err != nil || client != nil {
		t.Fatalf("no workload client: %v %v, want none and no error", client, err)
	}
}
