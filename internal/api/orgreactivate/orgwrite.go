package orgreactivate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
)

// The organization write routes on auth-service's API listener (AUTH_ORG_WRITES_OWNED): auth-service writes go-api's
// public.organizations row for them.
const (
	ProfilePath        = "/internal/v1/organizations/profile"
	OnboardingSkipPath = "/internal/v1/organizations/onboarding/skip-integration"
	AdminUpdatePath    = "/internal/v1/organizations/admin-update"
)

var (
	// ErrForbidden: auth-service refused the actor (403) under its own rule. The call changed nothing.
	ErrForbidden = errors.New("orgreactivate: auth-service refused the actor")
)

// OrgWriter writes go-api's organization row through auth-service. A nil field keeps the stored value; a nil error
// means the row holds the values (a no-op included).
type OrgWriter interface {
	Profile(ctx context.Context, orgID, actor uuid.UUID, name, description *string) error
	OnboardingSkip(ctx context.Context, orgID, actor uuid.UUID) error
	AdminUpdate(ctx context.Context, orgID, actor uuid.UUID, name, description *string, settings json.RawMessage) error
}

type profileRequest struct {
	OrganizationID   string          `json:"organization_id"`
	ActorPrincipalID string          `json:"actor_principal_id"`
	Name             *string         `json:"name,omitempty"`
	Description      *string         `json:"description,omitempty"`
	Settings         json.RawMessage `json:"settings,omitempty"`
}

type writeAnswer struct {
	OrganizationID string `json:"organization_id"`
}

// Profile writes the organization's name and description (go-api's PATCH /api/v1/orgs/me), acting as actor.
func (c *Client) Profile(ctx context.Context, orgID, actor uuid.UUID, name, description *string) error {
	return c.write(ctx, ProfilePath, orgID, profileRequest{OrganizationID: orgID.String(), ActorPrincipalID: actor.String(),
		Name: name, Description: description})
}

// OnboardingSkip stamps the organization's onboarding integration skip (go-api's onboarding skip), acting as actor.
func (c *Client) OnboardingSkip(ctx context.Context, orgID, actor uuid.UUID) error {
	return c.write(ctx, OnboardingSkipPath, orgID, profileRequest{OrganizationID: orgID.String(), ActorPrincipalID: actor.String()})
}

// AdminUpdate writes the organization's name, description and settings (go-api's platform admin PATCH), acting as the
// superuser actor. settings is the JSON object's text as go-api encodes it, nil to keep it.
func (c *Client) AdminUpdate(ctx context.Context, orgID, actor uuid.UUID, name, description *string, settings json.RawMessage) error {
	return c.write(ctx, AdminUpdatePath, orgID, profileRequest{OrganizationID: orgID.String(), ActorPrincipalID: actor.String(),
		Name: name, Description: description, Settings: settings})
}

// write posts one organization write. Only an answer that names orgID is success; a refusal is classed (forbidden,
// name, not found, other), never carrying the credential or the answer text.
func (c *Client) write(ctx context.Context, path string, orgID uuid.UUID, body profileRequest) error {
	var got writeAnswer
	err := c.core.Post(ctx, path, body, &got)
	var refused *authprovision.Refused
	switch {
	case errors.As(err, &refused):
		switch {
		case refused.Status == http.StatusForbidden:
			return fmt.Errorf("%w: status %d", ErrForbidden, refused.Status)
		case refused.Status == http.StatusUnprocessableEntity && refused.Reason == "name_invalid":
			return fmt.Errorf("%w: status %d", ErrNameInvalid, refused.Status)
		case refused.Status == http.StatusNotFound && refused.Reason == "organization_not_found":
			// A 404 with no such reason is a route that is not mounted (auth-service's switch is off): a refusal.
			return fmt.Errorf("%w: status %d", ErrNotFound, refused.Status)
		}
		return fmt.Errorf("%w: status %d", ErrRefused, refused.Status)
	case err != nil:
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	case got.OrganizationID != orgID.String():
		return fmt.Errorf("%w: answer is not the organization written", ErrUnavailable)
	}
	return nil
}
