package admin

import (
	"context"
	"errors"
	"net/http"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
)

// updateOrganizationRow is the admin PATCH's own write: the whole row today, and only a tier change while auth-service
// owns the organization writes (AUTH_ORG_WRITES_OWNED), whose name, description, settings and is_active it wrote first.
func (h *handlers) updateOrganizationRow(ctx context.Context, orgID uuid.UUID, patch orgUpdate, authActive orgAuthStateFunc) (*organization, error) {
	if h.orgWriter != nil {
		return h.store.updateOrganizationTier(ctx, orgID, patch.Tier, h.tierIntents)
	}
	return h.store.updateOrganization(ctx, orgID, patch, authActive)
}

// unknownTier is true for a tier outside community, team and enterprise; a nil tier (a PATCH that names none) is not.
func unknownTier(tier *string) bool {
	if tier == nil {
		return false
	}
	_, known := licensing.TierRank(*tier)
	return !known
}

// refuseBody answers the admin org create and PATCH body refusals: 422 for a body shape error, else 400 for a tier
// outside the list, before any store or auth-service call. It sits in this file so orgs.go keeps its cited lines.
func refuseBody(w http.ResponseWriter, errs pybody.Errors) {
	if len(errs) > 0 {
		policy.WriteJSON(w, http.StatusUnprocessableEntity, pybody.Detail(errs), nil)
		return
	}
	policy.WriteDetail(w, http.StatusBadRequest, "Invalid tier", nil)
}

// adminUpdateInAuth sends the PATCH's name, description and settings to auth-service while it owns the organization
// writes (AUTH_ORG_WRITES_OWNED), before anything else is written: a refusal writes nothing. updateOrganization has
// refused a tier outside community, team and enterprise with 400 before this call. A PATCH that names none of them makes no call. It answers and returns false on any
// refusal: auth's actor refusal is go-api's superuser 403, an organization auth-service does not hold is 404, a name
// outside 1 to 255 characters is 422, anything else is 503.
func (h *handlers) adminUpdateInAuth(w http.ResponseWriter, r *http.Request, orgID uuid.UUID, patch orgUpdate) bool {
	if patch.Name == nil && patch.Description == nil && patch.Settings == nil {
		return true
	}
	ctx := r.Context()
	user := policy.UserFrom(ctx)
	if user == nil {
		policy.WriteInternal(w)
		return false
	}
	err := h.orgWriter.AdminUpdate(ctx, orgID, user.ID, patch.Name, patch.Description, patch.Settings)
	switch {
	case err == nil:
		return true
	case errors.Is(err, orgreactivate.ErrForbidden):
		policy.WriteDetail(w, http.StatusForbidden, "Superuser access required", nil)
	case errors.Is(err, orgreactivate.ErrNotFound):
		policy.WriteDetail(w, http.StatusNotFound, "Organization not found", nil)
	case errors.Is(err, orgreactivate.ErrNameInvalid):
		policy.WriteDetail(w, http.StatusUnprocessableEntity, "Organization name must be 1 to 255 characters", nil)
	default:
		h.logger.WarnContext(ctx, "admin: auth-service did not write the organization; nothing was written",
			"refused", errors.Is(err, orgreactivate.ErrRefused))
		policy.WriteDetail(w, http.StatusServiceUnavailable, policy.ErrorDetail(sessionissue.UnavailableText), nil)
	}
	return false
}

// answeredTierNotApplied answers 503 for errTierNotApplied: the tier change is recorded, and auth-service refused it.
func (h *handlers) answeredTierNotApplied(w http.ResponseWriter, r *http.Request, err error) bool {
	if !errors.Is(err, errTierNotApplied) {
		return false
	}
	h.logger.WarnContext(r.Context(), "admin: auth-service refused the tier intent; the change is recorded, not applied")
	policy.WriteDetail(w, http.StatusServiceUnavailable, tierNotAppliedText, nil)
	return true
}
