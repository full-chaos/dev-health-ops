package authapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/org"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
)

// The organization admin write routes: go-api's platform admin PATCH of an organization (name, description, settings)
// and its tier writes (Stripe webhooks and the admin PATCH), written to go-api's public.organizations row by
// auth-service (AUTH_ORG_WRITES_OWNED, CHAOS-14763). They mount only with the switch and their own endpoint-profile
// rows, apart from the profile and onboarding routes, on the provisioning routes' workload path.
const (
	PatternOrgAdminUpdate = "/internal/v1/organizations/admin-update"
	PatternOrgTierApply   = "/internal/v1/organizations/tier-apply"
)

const (
	opOrgAdminUpdate = "organization_admin_update"
	opOrgTierApply   = "organization_tier_apply"
)

var orgAdminWritePatterns = []string{PatternOrgAdminUpdate, PatternOrgTierApply}

// orgAdminWriteOperations take the go-api workload token only.
var orgAdminWriteOperations = map[string]bool{opOrgAdminUpdate: true, opOrgTierApply: true}

// OrgAdminWritePatterns returns a copy of the organization admin write routes, for tests that plant their rows.
func OrgAdminWritePatterns() []string { return append([]string(nil), orgAdminWritePatterns...) }

// OrgAdminWriteRouteCount is the number of organization admin write routes.
func OrgAdminWriteRouteCount() int { return len(orgAdminWritePatterns) }

// OrgAdminWriteRowsError is nil when the endpoint-profile document (nil: the embedded one) holds, for every
// organization admin write route, a row that admits exactly the go-api workload token; otherwise the
// *ProvisioningRowError of the first without.
func OrgAdminWriteRowsError(raw []byte) error {
	if raw == nil {
		raw = authv1.AuthServiceEndpointProfiles
	}
	return rowsExactFor(raw, orgAdminWritePatterns, []string{workloadTokenClass})
}

// OrgAdminWriter is the organization's public row admin writer (*org.Store).
type OrgAdminWriter interface {
	UpdateAdminAuthorized(ctx context.Context, id uuid.UUID, p org.AdminPatch, ifRevision *int64, a org.Actor, authz org.Authorize) (org.StoredAdmin, bool, error)
	ApplyTier(ctx context.Context, id uuid.UUID, in org.TierApply, a org.Actor) (org.StoredTier, bool, bool, error)
}

type orgAdminWriteHandlers struct {
	provisioningHandlers
	writer OrgAdminWriter
}

// OrgAdminWriteRoutes returns the organization admin write routes, or none (and no refusal) while any row is missing.
// deps needs Users, Reader, Organizations and Workload.
func OrgAdminWriteRoutes(deps ProvisioningDeps, writer OrgAdminWriter) ([]httpapi.Route, error) {
	if deps.Users == nil || deps.Reader == nil || deps.Organizations == nil || writer == nil {
		return nil, errors.New("authapi: the organization admin write routes need users, a reader, organizations and the organization writer")
	}
	if OrgAdminWriteRowsError(deps.ProfileRows) != nil {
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
	h := orgAdminWriteHandlers{provisioningHandlers: provisioningHandlers{ProvisioningDeps: deps, rec: rec, retiredRefusals: retired}, writer: writer}
	return []httpapi.Route{
		{Method: http.MethodPost, Pattern: PatternOrgAdminUpdate, Handler: http.HandlerFunc(h.orgAdminUpdate)},
		{Method: http.MethodPost, Pattern: PatternOrgTierApply, Handler: http.HandlerFunc(h.orgTierApply)},
	}, nil
}

type adminUpdateAnswer struct {
	OrganizationID string          `json:"organization_id"`
	Name           string          `json:"name"`
	Description    *string         `json:"description"`
	Settings       json.RawMessage `json:"settings"`
	Changed        bool            `json:"changed"`
}

type tierApplyAnswer struct {
	OrganizationID string `json:"organization_id"`
	Tier           string `json:"tier"`
	ManagedBy      string `json:"managed_by"`
	IntentSeq      int64  `json:"intent_seq"`
	Applied        bool   `json:"applied"`
	Changed        bool   `json:"changed"`
}

// orgAdminUpdate writes go-api's organization name, description and settings for a platform admin: the actor must be an
// active superuser (go-api's admin.orgs action; no membership needed), read before anything else and again under the
// row lock. A name is go-api's rule (1 to 255 characters, as given); settings is a JSON object, stored as go-api encodes
// it; a member left out keeps the stored value; a write that changes nothing answers changed false and writes nothing.
func (h orgAdminWriteHandlers) orgAdminUpdate(w http.ResponseWriter, r *http.Request) {
	body, caller, ok := h.admitUpTo(w, r, opOrgAdminUpdate, maxOrgWriteBody, "organization_id", "actor_principal_id", "name", "description", "settings", "if_revision")
	if !ok {
		return
	}
	orgID, err1 := body.uuid("organization_id")
	actor, err2 := body.uuid("actor_principal_id")
	name, err3 := body.optionalAnyText("name", maxOrgWriteBody)
	description, err4 := body.optionalAnyText("description", maxOrgWriteBody)
	ifRevision, err5 := body.optionalInt("if_revision", 0, maxIfRevision)
	settings, err6 := settingsText(body)
	if errors.Join(err1, err2, err3, err4, err5, err6) != nil || (name == nil && description == nil && settings == nil) {
		h.rec.refuse(w, r, opOrgAdminUpdate, refusal{http.StatusBadRequest, reasonMalformed}, nil)
		return
	}
	if name != nil && org.ValidateProfileName(*name) != nil {
		h.rec.refuse(w, r, opOrgAdminUpdate, refusal{http.StatusUnprocessableEntity, reasonNameInvalid}, nil)
		return
	}
	if !h.precheck(w, r, opOrgAdminUpdate, actor, orgID, false) {
		return
	}
	ctx := r.Context()
	stored, changed, err := h.writer.UpdateAdminAuthorized(ctx, orgID, org.AdminPatch{Name: name, Description: description, Settings: settings}, ifRevision,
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
		answer := orgWriteRefusal(err, reasonSuperuserRequired)
		h.rec.refuse(w, r, opOrgAdminUpdate, answer, failure(answer, err))
		return
	}
	h.rec.record(ctx, opOrgAdminUpdate, "success", reasonAccepted, nil)
	writeJSON(w, http.StatusOK, adminUpdateAnswer{OrganizationID: orgID.String(), Name: stored.Name, Description: stored.Description,
		Settings: json.RawMessage(stored.Settings), Changed: changed})
}

// orgTierApply applies one go-api tier intent: the caller is the go-api workload itself (a webhook or the admin PATCH
// behind it), so the body names no actor. A stale intent answers applied false and writes nothing.
func (h orgAdminWriteHandlers) orgTierApply(w http.ResponseWriter, r *http.Request) {
	body, caller, ok := h.admit(w, r, opOrgTierApply, "organization_id", "tier", "managed_by", "source", "intent_seq", "actor_principal_id")
	if !ok {
		return
	}
	orgID, err1 := body.uuid("organization_id")
	tier, err2 := body.text("tier", maxShortTextBytes)
	managedBy, err3 := body.optionalText("managed_by", maxShortTextBytes)
	source, err4 := body.text("source", maxShortTextBytes)
	seq, err5 := body.optionalInt("intent_seq", 1, math.MaxInt64)
	in := org.TierApply{Tier: tier, ManagedBy: managedBy, Source: source}
	if seq != nil {
		in.IntentSeq = *seq
	}
	if errors.Join(err1, err2, err3, err4, err5) != nil || seq == nil || org.ValidateTierApply(in) != nil {
		h.rec.refuse(w, r, opOrgTierApply, refusal{http.StatusBadRequest, reasonMalformed}, nil)
		return
	}
	if !h.ensureOrganization(w, r, opOrgTierApply, orgID) {
		return
	}
	ctx := r.Context()
	stored, applied, changed, err := h.writer.ApplyTier(ctx, orgID, in, org.Actor{RequestID: requestid.Audit(ctx), Caller: caller})
	if err != nil {
		answer := orgWriteRefusal(err, reasonMalformed)
		if errors.Is(err, org.ErrTierInvalid) {
			answer = refusal{http.StatusBadRequest, reasonMalformed}
		}
		h.rec.refuse(w, r, opOrgTierApply, answer, failure(answer, err))
		return
	}
	h.rec.record(ctx, opOrgTierApply, "success", reasonAccepted, nil)
	writeJSON(w, http.StatusOK, tierApplyAnswer{OrganizationID: orgID.String(), Tier: stored.Tier, ManagedBy: stored.ManagedBy,
		IntentSeq: stored.IntentSeq, Applied: applied, Changed: changed})
}

// settingsText reads an absent or null settings member as nil, else a JSON object encoded as go-api's admin PATCH
// encodes it (pyjson, Python's json.dumps), so the stored text is the same.
func settingsText(body strictObject) ([]byte, error) {
	if body.isNull("settings") {
		return nil, nil
	}
	value, err := pyjson.Decode(body["settings"])
	if err != nil {
		return nil, errProvisioningBody
	}
	object, ok := value.(*pyjson.Object)
	if !ok {
		return nil, errProvisioningBody
	}
	text, err := pyjson.Marshal(object)
	if err != nil {
		return nil, errProvisioningBody
	}
	return text, nil
}
