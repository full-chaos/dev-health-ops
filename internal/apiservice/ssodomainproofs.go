package apiservice

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/full-chaos/dev-health-go/workloadtoken"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
)

// SSODomainProofsEnv is AUTH_SSO_DOMAIN_PROOFS for go-api: the go-api SSO domain proof routes are registered and call
// auth-service's. The same name turns auth-service's routes on: turn auth-service on first, and go-api off first.
const SSODomainProofsEnv = "AUTH_SSO_DOMAIN_PROOFS"

// ParseSSODomainProofs reads AUTH_SSO_DOMAIN_PROOFS for go-api: unset, empty or false is off, true is on. A value that is
// neither, or an on switch without AUTH_PROXY_SESSIONS (go-api reaches auth-service with the workload token that aggregate
// builds), is a WARN and the safe default, off: the routes are not registered. No start is refused for a config hygiene
// fault (product rule 3): the value that is neither ticks devhealth_api_sso_domain_proof_switch_ignored_total{value_class="invalid"},
// and its WARN carries the value's length, never the value.
func ParseSSODomainProofs(lookup func(string) (string, bool), proxy AuthProxyConfig, logger *slog.Logger) bool {
	raw, _ := lookup(SSODomainProofsEnv)
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "false":
		return false
	case "true":
	default:
		logger.Warn("api sso domains: the switch is neither true nor false; the SSO domain proof routes are not registered (off)",
			slog.String("env", SSODomainProofsEnv), slog.String("value_class", "invalid"), slog.Int("value_len", len(raw)))
		ssoDomainProofsIgnored.Add(context.Background(), 1, metric.WithAttributes(attribute.String("value_class", "invalid")))
		return false
	}
	if !proxy.Enabled(AuthSessions) {
		logger.Warn("api sso domains: the switch is on without the sessions proxy; the SSO domain proof routes are not registered (off)",
			slog.String("env", SSODomainProofsEnv), slog.String("needs", AuthProxyFlagEnv(AuthSessions)))
		return false
	}
	return true
}

var ssoDomainProofsIgnored = func() metric.Int64Counter {
	counter, err := authProxyMeter.Int64Counter("devhealth_api_sso_domain_proof_switch_ignored_total",
		metric.WithDescription("AUTH_SSO_DOMAIN_PROOFS values go-api ignored at start (neither true nor false), by value_class; the routes stay off."))
	if err != nil {
		counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter("devhealth_api_sso_domain_proof_switch_ignored_total")
	}
	return counter
}()

// ssoDomainsClient is the client of auth-service's SSO domain proof routes over the one workload client; nil (the routes are
// not registered) when the switch is off. On with no workload client, every route answers the named 503. A client that cannot
// be built from the configuration is a WARN and nil, as ssoProvidersClient.
func ssoDomainsClient(cfg AuthProxyConfig, on bool, workload *workloadtoken.Client, logger *slog.Logger) authprovision.SSODomains {
	if !on {
		return nil
	}
	if workload == nil {
		return ssoDomainsDown{}
	}
	core, err := authprovision.NewWorkloadCore(cfg.Upstream, workload, cfg.Timeout)
	if err != nil {
		// The error text is never logged: the URL and the transport are configuration that may carry credentials.
		reason := "the workload token transport is refused"
		if cfg.Upstream == nil {
			reason = "no auth-service URL"
		}
		logger.Warn("api sso domains: the auth-service client cannot be built from the configuration; the SSO domain proof routes are not registered (off)",
			slog.String("env", SSODomainProofsEnv), slog.String("reason", reason))
		return nil
	}
	return authprovision.NewSSODomainsClient(core)
}

// ssoDomainsDown is the client of a process that has no workload client: every call is a client fault.
type ssoDomainsDown struct{}

func (ssoDomainsDown) List(context.Context, authprovision.SSODomainListRequest) (json.RawMessage, error) {
	return nil, authprovision.ErrUnavailable
}

func (ssoDomainsDown) Issue(context.Context, uuid.UUID, uuid.UUID, json.RawMessage) (json.RawMessage, error) {
	return nil, authprovision.ErrUnavailable
}

func (ssoDomainsDown) Verify(context.Context, uuid.UUID, uuid.UUID, string) (json.RawMessage, error) {
	return nil, authprovision.ErrUnavailable
}

func (ssoDomainsDown) Delete(context.Context, uuid.UUID, uuid.UUID, string) error {
	return authprovision.ErrUnavailable
}
