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

// TierApplyPath is auth-service's tier intent route (AUTH_ORG_WRITES_OWNED).
const TierApplyPath = "/internal/v1/organizations/tier-apply"

// TierIntent is one go-api tier intent: the tier, the managed_by an admin intent sets (nil from Stripe), its source
// (stripe or admin) and its per-organization sequence. The go-api workload sends it; there is no actor.
type TierIntent struct {
	Tier      string
	ManagedBy *string
	Source    string
	IntentSeq int64
}

// TierApplied is auth-service's answer: applied false is a stale intent (a newer one is already applied).
type TierApplied struct {
	Applied, Changed bool
}

// TierApplier sends one tier intent to auth-service.
type TierApplier interface {
	TierApply(ctx context.Context, orgID uuid.UUID, in TierIntent) (TierApplied, error)
}

// TierRefusedError is a 4xx answer of the tier route. 400, 403 and 404 are permanent: the same intent is refused again.
type TierRefusedError struct {
	Status int
	Reason string
}

func (e *TierRefusedError) Error() string { return fmt.Sprintf("%s: status %d", ErrRefused, e.Status) }

// Unwrap is ErrRefused, and also ErrForbidden for 403 and ErrNotFound for 404 organization_not_found (a 404 with no such
// reason is a route that is not mounted).
func (e *TierRefusedError) Unwrap() []error {
	switch {
	case e.Status == http.StatusForbidden:
		return []error{ErrRefused, ErrForbidden}
	case e.Status == http.StatusNotFound && e.Reason == "organization_not_found":
		return []error{ErrRefused, ErrNotFound}
	}
	return []error{ErrRefused}
}

// Permanent says the route refuses the intent itself (400, 403, 404), so a retry cannot apply it.
func (e *TierRefusedError) Permanent() bool {
	return e.Status == http.StatusBadRequest || e.Status == http.StatusForbidden || e.Status == http.StatusNotFound
}

type tierApplyRequest struct {
	OrganizationID string  `json:"organization_id"`
	Tier           string  `json:"tier"`
	ManagedBy      *string `json:"managed_by,omitempty"`
	Source         string  `json:"source"`
	IntentSeq      int64   `json:"intent_seq"`
}

type tierApplyAnswer struct {
	OrganizationID string `json:"organization_id"`
	Applied        bool   `json:"applied"`
	Changed        bool   `json:"changed"`
}

// TierApply sends one tier intent. A 4xx is a *TierRefusedError; anything else that is not an answer naming orgID is
// ErrUnavailable. Neither carries the credential or the answer text.
func (c *Client) TierApply(ctx context.Context, orgID uuid.UUID, in TierIntent) (TierApplied, error) {
	var got tierApplyAnswer
	err := c.core.Post(ctx, TierApplyPath, tierApplyRequest{OrganizationID: orgID.String(), Tier: in.Tier, ManagedBy: in.ManagedBy,
		Source: in.Source, IntentSeq: in.IntentSeq}, &got)
	var refused *authprovision.Refused
	switch {
	case errors.As(err, &refused):
		return TierApplied{}, &TierRefusedError{Status: refused.Status, Reason: refused.Reason}
	case err != nil:
		return TierApplied{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	case got.OrganizationID != orgID.String():
		return TierApplied{}, fmt.Errorf("%w: answer is not the organization written", ErrUnavailable)
	}
	return TierApplied{Applied: got.Applied, Changed: got.Changed}, nil
}
