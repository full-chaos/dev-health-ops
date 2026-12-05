package orgs

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
)

// orgWriter is auth-service's organization write client (AUTH_ORG_WRITES_OWNED); nil leaves go-api the writer.
type orgWriter = orgreactivate.OrgWriter

// authUnavailableText is go-api's 503 text when auth-service is unavailable (sessionissue.UnavailableText).
const authUnavailableText = "Authentication service unavailable"

// updateOwnOrgWith is the PATCH /api/v1/orgs/me handler: go-api's own write (updateOwnOrg) without a writer, and the
// auth-service write while it owns the organization writes.
func (h handlers) updateOwnOrgWith(writer orgWriter) http.Handler {
	if writer == nil {
		return http.HandlerFunc(h.updateOwnOrg)
	}
	return http.HandlerFunc(ownedOrgHandlers{handlers: h, writer: writer}.updateOwnOrg)
}

type ownedOrgHandlers struct {
	handlers
	writer orgWriter
}

// updateOwnOrg is update_own_org while auth-service owns the organization writes: go-api's body rule and its role rule
// (an owner or admin of the caller's organization) run first, as in handlers.updateOwnOrg; then auth-service writes the
// name and the description under its own actor rule, and the answer is the row read after it. A body that names
// neither writes nothing. An auth refusal of the actor is go-api's 403; an organization auth-service does not hold is
// go-api's 404; any other answer, or none, is 503 with nothing written by go-api.
func (h ownedOrgHandlers) updateOwnOrg(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	body, _ := policy.BodyFrom(ctx)
	var problems pybody.Errors
	var name, description *string
	if object, ok := problems.Object(body); ok {
		if v, present := problems.OptionalString(object, "name", 1, 255); present {
			name = &v
		}
		if v, present := problems.OptionalString(object, "description", 0, 0); present {
			description = &v
		}
	}
	if len(problems) > 0 {
		writeJSON(w, http.StatusUnprocessableEntity, pybody.Detail(problems))
		return
	}
	user := policy.UserFrom(ctx)
	if user.OrgID == "" {
		policy.WriteDetail(w, http.StatusBadRequest, "No organization context", nil)
		return
	}
	orgID, okOrg := policy.ParsePyUUID(user.OrgID)
	if !okOrg {
		h.internal(w, r, "parse org id", errBadOrgID)
		return
	}
	var role *string
	err := h.pool.QueryRow(ctx, `SELECT role FROM memberships WHERE org_id = $1 AND user_id = $2`, orgID, user.ID).Scan(&role)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		h.internal(w, r, "load membership", err)
		return
	}
	if errors.Is(err, pgx.ErrNoRows) || role == nil || (*role != "admin" && *role != "owner") {
		policy.WriteDetail(w, http.StatusForbidden, updateOwnOrgDenied, nil)
		return
	}
	if name != nil || description != nil {
		if !h.writeProfile(w, r, orgID, user.ID, name, description) {
			return
		}
	}
	profile, err := h.loadOrg(ctx, h.pool, user.OrgID, false)
	if err != nil {
		h.internal(w, r, "load organization", err)
		return
	}
	if profile == nil {
		policy.WriteDetail(w, http.StatusNotFound, "Organization not found", nil)
		return
	}
	policy.WriteModel(w, http.StatusOK, profile.json(), nil)
}

// writeProfile sends the profile to auth-service; it answers and returns false on any refusal.
func (h ownedOrgHandlers) writeProfile(w http.ResponseWriter, r *http.Request, orgID, actor uuid.UUID, name, description *string) bool {
	err := h.writer.Profile(r.Context(), orgID, actor, name, description)
	switch {
	case err == nil:
		return true
	case errors.Is(err, orgreactivate.ErrForbidden):
		policy.WriteDetail(w, http.StatusForbidden, updateOwnOrgDenied, nil)
	case errors.Is(err, orgreactivate.ErrNotFound):
		policy.WriteDetail(w, http.StatusNotFound, "Organization not found", nil)
	default:
		h.logger.WarnContext(r.Context(), "orgs: auth-service did not write the organization profile; nothing was written",
			slog.Bool("refused", errors.Is(err, orgreactivate.ErrRefused)))
		policy.WriteDetail(w, http.StatusServiceUnavailable, policy.ErrorDetail(authUnavailableText), nil)
	}
	return false
}
