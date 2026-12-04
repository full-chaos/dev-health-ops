package authapi

import (
	"context"
	"io"
	"time"

	"github.com/google/uuid"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/ssodomainproof"
)

// Red commit: the SSO domain proof routes' names only; SSODomainProofRoutes mounts nothing.

const (
	PatternSSODomainIssue  = "/internal/v1/sso/domains/issue"
	PatternSSODomainVerify = "/internal/v1/sso/domains/verify"
	PatternSSODomainList   = "/internal/v1/sso/domains/list"
	PatternSSODomainDelete = "/internal/v1/sso/domains/delete"
)

const (
	opSSODomainIssue  = "sso_domain_issue"
	opSSODomainVerify = "sso_domain_verify"
	opSSODomainList   = "sso_domain_list"
	opSSODomainDelete = "sso_domain_delete"
)

const (
	reasonSSODomainNotPublic       = "sso_domain_not_public"
	reasonSSODomainProofNotFound   = "sso_domain_proof_not_found"
	reasonSSODomainAlreadyVerified = "sso_domain_already_verified"
	reasonSSODomainClaimed         = "sso_domain_claimed"
	reasonSSODomainProofChanged    = "sso_domain_proof_changed"
)

const (
	outcomeVerified      = "verified"
	outcomeNotVerified   = "not_verified"
	outcomeIndeterminate = "indeterminate"
)

var ssoDomainPatterns = []string{PatternSSODomainIssue, PatternSSODomainVerify, PatternSSODomainList, PatternSSODomainDelete}

func SSODomainPatterns() []string { return append([]string(nil), ssoDomainPatterns...) }

func SSODomainRouteCount() int { return len(ssoDomainPatterns) }

func SSODomainRowsError(raw []byte) error {
	if raw == nil {
		raw = authv1.AuthServiceEndpointProfiles
	}
	return rowsExactFor(raw, ssoDomainPatterns, []string{workloadTokenClass})
}

var ssoDomainVerifyLimit = httpapi.Limit{}

type SSODomainProofs interface {
	Get(ctx context.Context, org uuid.UUID, domain string) (ssodomainproof.Proof, error)
	List(ctx context.Context, org uuid.UUID, limit, offset int64) ([]ssodomainproof.Proof, int64, error)
	Issue(ctx context.Context, org uuid.UUID, domain, tokenHash string, a ssodomainproof.Actor) (ssodomainproof.Proof, error)
	RecordCheck(ctx context.Context, org uuid.UUID, p ssodomainproof.Proof, res ssodomainproof.Result, a ssodomainproof.Actor) (ssodomainproof.Proof, error)
	Delete(ctx context.Context, org uuid.UUID, domain string, a ssodomainproof.Actor) error
}

type SSODomainProofDeps struct {
	Proofs   SSODomainProofs
	Resolver ssodomainproof.TXTResolver
	Random   io.Reader
	Limits   *Limits
	Now      func() time.Time
}

func SSODomainProofRoutes(deps ProvisioningDeps, proofs SSODomainProofDeps) ([]httpapi.Route, error) {
	return nil, nil
}

func wireTime(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
