package authprovision

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"unicode/utf8"

	"github.com/google/uuid"
)

// The SSO domain proof routes auth-service serves to go-api (AUTH_SSO_DOMAIN_PROOFS on both): go-api's own routes stand in
// front of them and pass the answer through. auth-service decides who may call (the actor rule), checks the domain and
// limits the verifies; go-api only names the session's organization and actor.
const (
	PathSSODomainIssue  = "/internal/v1/sso/domains/issue"
	PathSSODomainVerify = "/internal/v1/sso/domains/verify"
	PathSSODomainList   = "/internal/v1/sso/domains/list"
	PathSSODomainDelete = "/internal/v1/sso/domains/delete"
)

// SSODomainListRequest is a list; Limit and Offset are the query values as sent (nil: not sent), raw for auth-service to check.
type SSODomainListRequest struct {
	Org, Actor    uuid.UUID
	Limit, Offset json.RawMessage
}

// SSODomains is the client of the SSO domain proof routes. A refusal is a *Refused; any other failure is ErrUnavailable.
type SSODomains interface {
	List(ctx context.Context, in SSODomainListRequest) (json.RawMessage, error)
	Issue(ctx context.Context, org, actor uuid.UUID, domain json.RawMessage) (json.RawMessage, error)
	Verify(ctx context.Context, org, actor uuid.UUID, domain string) (json.RawMessage, error)
	Delete(ctx context.Context, org, actor uuid.UUID, domain string) error
}

// SSODomainsClient is SSODomains over the shared workload Core. Each answer is auth-service's body as sent (bounded by
// the Core); go-api reads nothing in it.
type SSODomainsClient struct{ core *Core }

var _ SSODomains = (*SSODomainsClient)(nil)

// NewSSODomainsClient returns the client over core.
func NewSSODomainsClient(core *Core) *SSODomainsClient { return &SSODomainsClient{core: core} }

// List returns auth-service's list answer.
func (c *SSODomainsClient) List(ctx context.Context, in SSODomainListRequest) (json.RawMessage, error) {
	request := ssoBase(in.Org, in.Actor)
	if in.Limit != nil {
		request["limit"] = in.Limit
	}
	if in.Offset != nil {
		request["offset"] = in.Offset
	}
	return c.answer(ctx, PathSSODomainList, request, http.StatusOK)
}

// Issue returns the record to publish; domain is the body's member as sent (nil: absent).
func (c *SSODomainsClient) Issue(ctx context.Context, org, actor uuid.UUID, domain json.RawMessage) (json.RawMessage, error) {
	request := ssoBase(org, actor)
	if domain != nil {
		request["domain"] = domain
	}
	return c.answer(ctx, PathSSODomainIssue, request, http.StatusOK)
}

// Verify returns the verify answer.
func (c *SSODomainsClient) Verify(ctx context.Context, org, actor uuid.UUID, domain string) (json.RawMessage, error) {
	request := ssoBase(org, actor)
	request["domain"] = domain
	return c.answer(ctx, PathSSODomainVerify, request, http.StatusOK)
}

// Delete removes the proof; auth-service answers 204 with no body.
func (c *SSODomainsClient) Delete(ctx context.Context, org, actor uuid.UUID, domain string) error {
	request := ssoBase(org, actor)
	request["domain"] = domain
	return c.core.PostExpecting(ctx, PathSSODomainDelete, request, nil, http.StatusNoContent)
}

// answer is auth-service's JSON answer. json.Unmarshal into a RawMessage keeps a byte that is not UTF-8 inside a string,
// so an answer that is not valid UTF-8 is checked here and is ErrUnavailable, as any other answer that is not JSON.
func (c *SSODomainsClient) answer(ctx context.Context, path string, request map[string]any, status int) (json.RawMessage, error) {
	var answer json.RawMessage
	if err := c.core.PostExpecting(ctx, path, request, &answer, status); err != nil {
		return nil, err
	}
	if !utf8.Valid(answer) {
		return nil, fmt.Errorf("%w: answer is not UTF-8", ErrUnavailable)
	}
	return answer, nil
}
