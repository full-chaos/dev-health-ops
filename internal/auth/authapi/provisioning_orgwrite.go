package authapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
)

// The organization write routes: go-api's organization profile PATCH and onboarding skip, written to go-api's
// public.organizations row by auth-service (AUTH_ORG_WRITES_OWNED, CHAOS-14763). They mount only with the switch and
// their endpoint-profile rows, on the provisioning routes' workload path.
const (
	PatternOrgProfile        = "/internal/v1/organizations/profile"
	PatternOrgOnboardingSkip = "/internal/v1/organizations/onboarding/skip-integration"
)

const (
	opOrgProfile        = "organization_profile"
	opOrgOnboardingSkip = "organization_onboarding_skip"
)

// reasonMembershipRequired refuses an onboarding skip by an actor that is no member of the organization (go-api's text).
const reasonMembershipRequired = "organization_membership_required"

// maxOrgWriteBody bounds an organization write body: go-api's description has no bound of its own.
const maxOrgWriteBody = 64 << 10

var orgWritePatterns = []string{PatternOrgProfile, PatternOrgOnboardingSkip}

// orgWriteOperations take the go-api workload token only.
var orgWriteOperations = map[string]bool{opOrgProfile: true, opOrgOnboardingSkip: true}

// OrgWritePatterns returns a copy of the organization write routes, for tests that plant their endpoint-profile rows.
func OrgWritePatterns() []string { return append([]string(nil), orgWritePatterns...) }

// OrgWriteRouteCount is the number of organization write routes.
func OrgWriteRouteCount() int { return len(orgWritePatterns) }

// OrgWriteRowsError is nil when the endpoint-profile document (nil: the embedded one) holds, for every organization write
// route, a row that admits exactly the go-api workload token; otherwise the *ProvisioningRowError of the first without.
func OrgWriteRowsError(raw []byte) error {
	if raw == nil {
		raw = authv1.AuthServiceEndpointProfiles
	}
	return rowsExactFor(raw, orgWritePatterns, []string{workloadTokenClass})
}

// OrgWriter is the organization's public row writer (*org.Store).
type OrgWriter interface {
	UpdateProfileAuthorized(ctx context.Context, id uuid.UUID, p org.Profile, ifRevision *int64, a org.Actor, authz org.Authorize) (org.StoredProfile, bool, error)
	SkipOnboardingIntegrationAuthorized(ctx context.Context, id uuid.UUID, a org.Actor, authz org.Authorize) (time.Time, bool, error)
}

type orgWriteHandlers struct {
	provisioningHandlers
	writer OrgWriter
}

// OrgWriteRoutes returns the organization write routes, or none (and no refusal) while any row is missing. deps needs
// Users, Reader, Organizations and Workload.
func OrgWriteRoutes(deps ProvisioningDeps, writer OrgWriter) ([]httpapi.Route, error) {
	if deps.Users == nil || deps.Reader == nil || deps.Organizations == nil || writer == nil {
		return nil, errors.New("authapi: the organization write routes need users, a reader, organizations and the organization writer")
	}
	if OrgWriteRowsError(deps.ProfileRows) != nil {
		return nil, nil
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	meter := deps.Meter
	if meter == nil {
		meter = otel.Meter("github.com/full-chaos/dev-health-ops/internal/auth/authapi")
	}
	rec, err := newRecorder(deps.Logger, meter)
	if err != nil {
		return nil, err
	}
	retired, err := meter.Int64Counter("auth.provisioning.retired_credential_refusals",
		metric.WithDescription("Provisioning route requests refused because they presented the retired session issuer credential, by operation."))
	if err != nil {
		return nil, err
	}
	h := orgWriteHandlers{provisioningHandlers: provisioningHandlers{ProvisioningDeps: deps, rec: rec, retiredRefusals: retired}, writer: writer}
	return []httpapi.Route{
		{Method: http.MethodPost, Pattern: PatternOrgProfile, Handler: http.HandlerFunc(h.orgProfile)},
		{Method: http.MethodPost, Pattern: PatternOrgOnboardingSkip, Handler: http.HandlerFunc(h.orgOnboardingSkip)},
	}, nil
}

type profileAnswer struct {
	OrganizationID string  `json:"organization_id"`
	Name           string  `json:"name"`
	Description    *string `json:"description"`
	Changed        bool    `json:"changed"`
}

type onboardingSkipAnswer struct {
	OrganizationID string `json:"organization_id"`
	SkippedAt      string `json:"onboarding_integration_skipped_at"`
	Changed        bool   `json:"changed"`
}

// orgProfile writes go-api's organization name and description: a superuser, or an owner or admin of the organization,
// read before anything else and again under the row lock. A name is go-api's rule (1 to 255 characters, as given); a
// member left out keeps the stored value; a write that changes nothing answers changed false and writes nothing.
func (h orgWriteHandlers) orgProfile(w http.ResponseWriter, r *http.Request) {
	body, caller, ok := h.admitUpTo(w, r, opOrgProfile, maxOrgWriteBody, "organization_id", "actor_principal_id", "name", "description", "if_revision")
	if !ok {
		return
	}
	orgID, err1 := body.uuid("organization_id")
	actor, err2 := body.uuid("actor_principal_id")
	name, err3 := body.optionalAnyText("name", maxOrgWriteBody)
	description, err4 := body.optionalAnyText("description", maxOrgWriteBody)
	ifRevision, err5 := body.optionalInt("if_revision", 0, maxIfRevision)
	if errors.Join(err1, err2, err3, err4, err5) != nil || (name == nil && description == nil) {
		h.rec.refuse(w, r, opOrgProfile, refusal{http.StatusBadRequest, reasonMalformed}, nil)
		return
	}
	if name != nil && org.ValidateProfileName(*name) != nil {
		h.rec.refuse(w, r, opOrgProfile, refusal{http.StatusUnprocessableEntity, reasonNameInvalid}, nil)
		return
	}
	if !h.precheck(w, r, opOrgProfile, actor, orgID, false) {
		return
	}
	ctx := r.Context()
	stored, changed, err := h.writer.UpdateProfileAuthorized(ctx, orgID, org.Profile{Name: name, Description: description}, ifRevision,
		org.Actor{PrincipalID: &actor, RequestID: requestid.Audit(ctx), Caller: caller},
		func(ctx context.Context, tx audit.TxOps, orgID uuid.UUID) error {
			_, err := h.actorRule(ctx, tx, actor, orgID, false)
			var refused errActorRefused
			if errors.As(err, &refused) {
				return org.ErrDenied
			}
			return err
		})
	if err != nil {
		answer := orgWriteRefusal(err, reasonAdminRequired)
		h.rec.refuse(w, r, opOrgProfile, answer, failure(answer, err))
		return
	}
	h.rec.record(ctx, opOrgProfile, "success", reasonAccepted, nil)
	writeJSON(w, http.StatusOK, profileAnswer{OrganizationID: orgID.String(), Name: stored.Name, Description: stored.Description, Changed: changed})
}

// orgOnboardingSkip stamps go-api's onboarding_integration_skipped_at once: the actor must be an active member of the
// organization (go-api's rule: any role, no superuser exception), read before anything else and again under the row lock.
// A repeat answers the first stamp with changed false and writes nothing.
func (h orgWriteHandlers) orgOnboardingSkip(w http.ResponseWriter, r *http.Request) {
	body, caller, ok := h.admit(w, r, opOrgOnboardingSkip, "organization_id", "actor_principal_id")
	if !ok {
		return
	}
	orgID, err1 := body.uuid("organization_id")
	actor, err2 := body.uuid("actor_principal_id")
	if errors.Join(err1, err2) != nil {
		h.rec.refuse(w, r, opOrgOnboardingSkip, refusal{http.StatusBadRequest, reasonMalformed}, nil)
		return
	}
	ctx := r.Context()
	var refused errActorRefused
	switch err := h.memberRule(ctx, h.Reader, actor, orgID); {
	case errors.As(err, &refused):
		h.rec.refuse(w, r, opOrgOnboardingSkip, refusal{http.StatusForbidden, refused.reason}, nil)
		return
	case err != nil:
		h.rec.refuse(w, r, opOrgOnboardingSkip, unavailable(reasonStoreUnavailable), err)
		return
	}
	if !h.ensureOrganization(w, r, opOrgOnboardingSkip, orgID) {
		return
	}
	at, changed, err := h.writer.SkipOnboardingIntegrationAuthorized(ctx, orgID,
		org.Actor{PrincipalID: &actor, RequestID: requestid.Audit(ctx), Caller: caller},
		func(ctx context.Context, tx audit.TxOps, orgID uuid.UUID) error {
			err := h.memberRule(ctx, tx, actor, orgID)
			var refused errActorRefused
			if errors.As(err, &refused) {
				return org.ErrDenied
			}
			return err
		})
	if err != nil {
		answer := orgWriteRefusal(err, reasonMembershipRequired)
		h.rec.refuse(w, r, opOrgOnboardingSkip, answer, failure(answer, err))
		return
	}
	h.rec.record(ctx, opOrgOnboardingSkip, "success", reasonAccepted, nil)
	writeJSON(w, http.StatusOK, onboardingSkipAnswer{OrganizationID: orgID.String(), SkippedAt: at.UTC().Format(time.RFC3339Nano), Changed: changed})
}

// memberRule is go-api's onboarding rule, read live on q: the actor is an active account with a membership row in the
// organization, whatever its role.
func (h orgWriteHandlers) memberRule(ctx context.Context, q session.Queryer, actor, orgID uuid.UUID) error {
	state, found, err := h.Users.StateOn(ctx, q, actor)
	if err != nil {
		return err
	}
	if !found || !state.IsActive {
		return errActorRefused{reasonDeactivated}
	}
	_, member, err := h.Users.RoleOn(ctx, q, actor, orgID)
	if err != nil {
		return err
	}
	if !member {
		return errActorRefused{reasonMembershipRequired}
	}
	return nil
}

// orgWriteRefusal maps a store error of an organization write to its answer; denied names the actor rule's refusal.
func orgWriteRefusal(err error, denied string) refusal {
	switch {
	case errors.Is(err, org.ErrDenied):
		return refusal{http.StatusForbidden, denied}
	case errors.Is(err, org.ErrNotFound):
		return refusal{http.StatusNotFound, reasonOrganizationNotFound}
	case errors.Is(err, org.ErrRevisionConflict):
		return refusal{http.StatusConflict, reasonStateChanged}
	case errors.Is(err, org.ErrProfileNameInvalid):
		return refusal{http.StatusUnprocessableEntity, reasonNameInvalid}
	case errors.Is(err, org.ErrProfileEmpty):
		return refusal{http.StatusBadRequest, reasonMalformed}
	}
	return unavailable(reasonStoreUnavailable)
}
