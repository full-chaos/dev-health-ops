package oidc

import (
	"context"
	"errors"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

// Endpoint kinds named in a refusal: a fixed word, never the URL.
const (
	endpointToken         = "token"
	endpointUserinfo      = "userinfo"
	endpointJWKS          = "jwks"
	endpointAuthorization = "authorization"
)

// errEndpointNotHTTPS is a metadata endpoint that is not an https URL. It names the endpoint kind only.
type errEndpointNotHTTPS struct{ kind string }

func (e *errEndpointNotHTTPS) Error() string { return "oidc: " + e.kind + " endpoint is non-https" }

var errNotHTTPS = errors.New("oidc: endpoint is non-https")

func (e *errEndpointNotHTTPS) Is(target error) bool { return target == errNotHTTPS }

// logEndpointRefusal writes the one line of an endpoint refusal: the endpoint kind and the word non-https, never the URL.
func (s *Service) logEndpointRefusal(ctx context.Context, providerID uuid.UUID, err error) {
	var refused *errEndpointNotHTTPS
	if errors.As(err, &refused) {
		s.cfg.Logger.WarnContext(ctx, "auth oidc: provider endpoint refused", "provider_id", providerID.String(),
			"endpoint", refused.kind, "reason", "non-https")
	}
}

// requireHTTPSEndpoint is the one rule for every metadata endpoint the client uses, from the discovery document or
// from the stored row: an https URL with a host and no userinfo. There is no other form: plain http is refused on every host.
func requireHTTPSEndpoint(kind, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Hostname() == "" || u.User != nil {
		return &errEndpointNotHTTPS{kind: kind}
	}
	return nil
}
