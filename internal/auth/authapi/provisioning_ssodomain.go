package authapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	authv1 "github.com/full-chaos/dev-health-ops/contracts/auth/v1"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/auth/ssodomainproof"
)

// The SSO domain proof routes (CHAOS-14499 step 2): an organization proves it holds a DNS domain by publishing a TXT
// record. issue returns the record to publish, verify checks it, list and delete manage the organization's proofs. They
// are dark: they mount only with AUTH_SSO_DOMAIN_PROOFS, AUTH_MEMBERSHIP_ROUTES, the shared limits and their
// endpoint-profile rows, which ship in a later change. No sign-in reads a proof yet.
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

// Refusal codes of the SSO domain proof routes. A refusal never names another organization.
const (
	reasonSSODomainNotPublic       = "sso_domain_not_public"
	reasonSSODomainProofNotFound   = "sso_domain_proof_not_found"
	reasonSSODomainAlreadyVerified = "sso_domain_already_verified"
	reasonSSODomainClaimed         = "sso_domain_claimed"
	reasonSSODomainProofChanged    = "sso_domain_proof_changed"
)

// The verify outcomes of an answer.
const (
	outcomeVerified      = "verified"
	outcomeNotVerified   = "not_verified"
	outcomeIndeterminate = "indeterminate"
)

var ssoDomainPatterns = []string{PatternSSODomainIssue, PatternSSODomainVerify, PatternSSODomainList, PatternSSODomainDelete}

// SSODomainPatterns returns a copy of the SSO domain proof routes, for tests that plant their endpoint-profile rows.
func SSODomainPatterns() []string { return append([]string(nil), ssoDomainPatterns...) }

// SSODomainRouteCount is the number of SSO domain proof routes.
func SSODomainRouteCount() int { return len(ssoDomainPatterns) }

// SSODomainRowsError is nil when the endpoint-profile document (nil: the embedded one) holds, for every SSO domain proof
// route, a row that admits exactly the go-api workload token; otherwise the *ProvisioningRowError of the first without.
func SSODomainRowsError(raw []byte) error {
	if raw == nil {
		raw = authv1.AuthServiceEndpointProfiles
	}
	return rowsExactFor(raw, ssoDomainPatterns, []string{workloadTokenClass})
}

// ssoDomainOperations take the go-api workload token only.
var ssoDomainOperations = map[string]bool{opSSODomainIssue: true, opSSODomainVerify: true, opSSODomainList: true, opSSODomainDelete: true}

// ssoDomainVerifyLimit is the verify budget of one organization: each verify is one outbound DNS lookup.
var ssoDomainVerifyLimit = httpapi.Limit{ID: "auth_svc_sso_domain_verify", Count: 10, Window: time.Hour}

const (
	maxSSODomainInput = 256
	maxSSODomainList  = 100
)

var (
	ssoDomainMembers     = []string{"organization_id", "actor_principal_id", "domain"}
	ssoDomainListMembers = []string{"organization_id", "actor_principal_id", "limit", "offset"}
)

// SSODomainProofs is the proof store (ssodomainproof.Store).
type SSODomainProofs interface {
	Get(ctx context.Context, org uuid.UUID, domain string) (ssodomainproof.Proof, error)
	List(ctx context.Context, org uuid.UUID, limit, offset int64) ([]ssodomainproof.Proof, int64, error)
	Issue(ctx context.Context, org uuid.UUID, domain, tokenHash string, a ssodomainproof.Actor) (ssodomainproof.Proof, error)
	RecordCheck(ctx context.Context, org uuid.UUID, p ssodomainproof.Proof, res ssodomainproof.Result, a ssodomainproof.Actor) (ssodomainproof.Proof, error)
	Delete(ctx context.Context, org uuid.UUID, domain string, a ssodomainproof.Actor) error
}

// SSODomainProofDeps are what the routes need beyond ProvisioningDeps: the store, the DNS resolver, the token source
// (crypto/rand in production), the shared limits and the clock (nil: time.Now).
type SSODomainProofDeps struct {
	Proofs   SSODomainProofs
	Resolver ssodomainproof.TXTResolver
	Random   io.Reader
	Limits   *Limits
	Now      func() time.Time
}

type ssoDomainHandlers struct {
	provisioningHandlers
	d       SSODomainProofDeps
	limiter *httpapi.KeyedLimiter
}

// SSODomainProofRoutes returns the SSO domain proof routes, or none (and no refusal) while any row is missing. deps
// needs Users, Reader and Organizations (the actor rule and the organization check); proofs needs every member but Now.
func SSODomainProofRoutes(deps ProvisioningDeps, proofs SSODomainProofDeps) ([]httpapi.Route, error) {
	if deps.Users == nil || deps.Reader == nil || deps.Organizations == nil || proofs.Proofs == nil || proofs.Resolver == nil || proofs.Random == nil {
		return nil, errors.New("authapi: the SSO domain proof routes need users, a reader, organizations, the proof store, a resolver and a random source")
	}
	if proofs.Limits == nil {
		return nil, errNoLimits
	}
	if SSODomainRowsError(deps.ProfileRows) != nil {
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
	if proofs.Now == nil {
		proofs.Now = time.Now
	}
	h := ssoDomainHandlers{provisioningHandlers: provisioningHandlers{ProvisioningDeps: deps, rec: rec, retiredRefusals: retired},
		d: proofs, limiter: proofs.Limits.limiter(ssoDomainVerifyLimit)}
	return []httpapi.Route{
		{Method: http.MethodPost, Pattern: PatternSSODomainIssue, Handler: http.HandlerFunc(h.issue)},
		{Method: http.MethodPost, Pattern: PatternSSODomainVerify, Handler: http.HandlerFunc(h.verify)},
		{Method: http.MethodPost, Pattern: PatternSSODomainList, Handler: http.HandlerFunc(h.list)},
		{Method: http.MethodPost, Pattern: PatternSSODomainDelete, Handler: http.HandlerFunc(h.remove)},
	}, nil
}

type ssoDomainProofAnswer struct {
	Domain     string  `json:"domain"`
	State      string  `json:"state"`
	CheckedAt  *string `json:"checked_at"`
	VerifiedAt *string `json:"verified_at"`
	ExpiresAt  string  `json:"expires_at"`
	CreatedAt  string  `json:"created_at"`
	UpdatedAt  string  `json:"updated_at"`
}

type ssoDomainIssueAnswer struct {
	Domain      string `json:"domain"`
	RecordName  string `json:"record_name"`
	RecordValue string `json:"record_value"`
	State       string `json:"state"`
	ExpiresAt   string `json:"expires_at"`
}

type ssoDomainVerifyAnswer struct {
	ssoDomainProofAnswer
	Outcome string  `json:"outcome"`
	Reason  *string `json:"reason"`
}

type ssoDomainListAnswer struct {
	Items  []ssoDomainProofAnswer `json:"items"`
	Total  int64                  `json:"total"`
	Limit  int64                  `json:"limit"`
	Offset int64                  `json:"offset"`
}

func wireTime(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func wireTimePtr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := wireTime(*t)
	return &s
}

func proofAnswer(p ssodomainproof.Proof) ssoDomainProofAnswer {
	return ssoDomainProofAnswer{Domain: p.Domain, State: p.State, CheckedAt: wireTimePtr(p.CheckedAt), VerifiedAt: wireTimePtr(p.VerifiedAt),
		ExpiresAt: wireTime(p.ExpiresAt), CreatedAt: wireTime(p.CreatedAt), UpdatedAt: wireTime(p.UpdatedAt)}
}

// admitDomain is the shared head of a route that names a domain: the workload token, the body, the domain's public-name
// rule (before any row is read) and the actor rule with the organization check. A refused actor learns nothing about
// the organization's proofs.
func (h ssoDomainHandlers) admitDomain(w http.ResponseWriter, r *http.Request, op string) (uuid.UUID, string, ssodomainproof.Actor, bool) {
	body, caller, ok := h.admit(w, r, op, ssoDomainMembers...)
	if !ok {
		return uuid.Nil, "", ssodomainproof.Actor{}, false
	}
	org, actor, err := ssoIDs(body)
	raw, err2 := body.text("domain", maxSSODomainInput)
	if errors.Join(err, err2) != nil {
		h.rec.refuse(w, r, op, refusal{http.StatusBadRequest, reasonMalformed}, nil)
		return uuid.Nil, "", ssodomainproof.Actor{}, false
	}
	domain, public := ssodomainproof.NormalizeDomain(raw)
	if !public {
		h.rec.refuse(w, r, op, refusal{http.StatusBadRequest, reasonSSODomainNotPublic}, nil)
		return uuid.Nil, "", ssodomainproof.Actor{}, false
	}
	if !h.precheck(w, r, op, actor, org, false) {
		return uuid.Nil, "", ssodomainproof.Actor{}, false
	}
	return org, domain, ssodomainproof.Actor{PrincipalID: &actor, RequestID: requestid.Audit(r.Context()), Caller: caller}, true
}

func (h ssoDomainHandlers) storeFailure(w http.ResponseWriter, r *http.Request, op string, err error) {
	answer := unavailable(reasonStoreUnavailable)
	switch {
	case errors.Is(err, ssodomainproof.ErrNotFound):
		answer = refusal{http.StatusNotFound, reasonSSODomainProofNotFound}
	case errors.Is(err, ssodomainproof.ErrAlreadyVerified):
		answer = refusal{http.StatusConflict, reasonSSODomainAlreadyVerified}
	case errors.Is(err, ssodomainproof.ErrClaimed):
		answer = refusal{http.StatusConflict, reasonSSODomainClaimed}
	case errors.Is(err, ssodomainproof.ErrChanged):
		answer = refusal{http.StatusConflict, reasonSSODomainProofChanged}
	}
	h.rec.refuse(w, r, op, answer, failure(answer, err))
}

// issue answers the record to publish. The token is in this answer only: the store keeps its digest.
func (h ssoDomainHandlers) issue(w http.ResponseWriter, r *http.Request) {
	org, domain, who, ok := h.admitDomain(w, r, opSSODomainIssue)
	if !ok {
		return
	}
	token, hash, err := ssodomainproof.NewToken(h.d.Random)
	if err != nil {
		h.rec.refuse(w, r, opSSODomainIssue, unavailable(reasonDependency), err)
		return
	}
	p, err := h.d.Proofs.Issue(r.Context(), org, domain, hash, who)
	if err != nil {
		h.storeFailure(w, r, opSSODomainIssue, err)
		return
	}
	h.rec.record(r.Context(), opSSODomainIssue, "success", reasonAccepted, nil)
	writeJSON(w, http.StatusOK, ssoDomainIssueAnswer{Domain: p.Domain, RecordName: ssodomainproof.RecordName(p.Domain),
		RecordValue: ssodomainproof.RecordValue(token), State: p.State, ExpiresAt: wireTime(p.ExpiresAt)})
}

// limitRefusal answers a refused or failed verify charge: 429 past the budget, 503 on any store error (never a pass).
func (h ssoDomainHandlers) limitRefusal(w http.ResponseWriter, r *http.Request, code httpapi.Code) {
	answer := unavailable(reasonDependency)
	if code == httpapi.CodeRateLimited {
		answer = refusal{http.StatusTooManyRequests, reasonRateLimited}
	}
	h.rec.refuse(w, r, opSSODomainVerify, answer, nil)
}

// verify checks the organization's proof of the domain now, within the organization's verify budget. A lookup that
// fails changes nothing and answers outcome indeterminate; its error text (which can name a resolver) is never in the
// answer or the log.
func (h ssoDomainHandlers) verify(w http.ResponseWriter, r *http.Request) {
	org, domain, who, ok := h.admitDomain(w, r, opSSODomainVerify)
	if !ok {
		return
	}
	if !admit(w, r, h.limitRefusal, PatternSSODomainVerify, charge{h.limiter, h.d.Limits.digest("organization", org.String())}) {
		return
	}
	ctx := r.Context()
	p, err := h.d.Proofs.Get(ctx, org, domain)
	if err != nil {
		h.storeFailure(w, r, opSSODomainVerify, err)
		return
	}
	now := h.d.Now().UTC()
	// A pending token lapses unseen at its expiry; a verified proof re-checks its record whatever its expiry.
	expiresAt := p.ExpiresAt
	if p.State == ssodomainproof.StateVerified {
		expiresAt = now.Add(ssodomainproof.VerifiedValidity)
	}
	res := ssodomainproof.Check(ctx, h.d.Resolver, ssodomainproof.DefaultRecord, p.Domain, p.TokenHash, expiresAt, now)
	if res.Outcome == ssodomainproof.Indeterminate {
		h.rec.logger.WarnContext(ctx, "sso domain proof check indeterminate; the proof keeps its state", "operation", opSSODomainVerify)
		h.rec.record(ctx, opSSODomainVerify, "success", outcomeIndeterminate, nil)
		writeJSON(w, http.StatusOK, ssoDomainVerifyAnswer{ssoDomainProofAnswer: proofAnswer(p), Outcome: outcomeIndeterminate})
		return
	}
	stored, err := h.d.Proofs.RecordCheck(ctx, org, p, res, who)
	if err != nil {
		h.storeFailure(w, r, opSSODomainVerify, err)
		return
	}
	answer := ssoDomainVerifyAnswer{ssoDomainProofAnswer: proofAnswer(stored), Outcome: outcomeVerified}
	if res.Outcome == ssodomainproof.NotVerified {
		reason := string(res.Reason)
		answer.Outcome, answer.Reason = outcomeNotVerified, &reason
	}
	h.rec.record(ctx, opSSODomainVerify, "success", answer.Outcome, nil)
	writeJSON(w, http.StatusOK, answer)
}

func (h ssoDomainHandlers) list(w http.ResponseWriter, r *http.Request) {
	body, _, ok := h.admit(w, r, opSSODomainList, ssoDomainListMembers...)
	if !ok {
		return
	}
	org, actor, err := ssoIDs(body)
	limit, err2 := body.optionalInt("limit", 1, maxSSODomainList)
	offset, err3 := body.optionalInt("offset", 0, 1<<31)
	if errors.Join(err, err2, err3) != nil {
		h.rec.refuse(w, r, opSSODomainList, refusal{http.StatusBadRequest, reasonMalformed}, nil)
		return
	}
	if !h.precheck(w, r, opSSODomainList, actor, org, false) {
		return
	}
	answer := ssoDomainListAnswer{Items: []ssoDomainProofAnswer{}, Limit: 50}
	if limit != nil {
		answer.Limit = *limit
	}
	if offset != nil {
		answer.Offset = *offset
	}
	items, total, err := h.d.Proofs.List(r.Context(), org, answer.Limit, answer.Offset)
	if err != nil {
		h.storeFailure(w, r, opSSODomainList, err)
		return
	}
	for _, p := range items {
		answer.Items = append(answer.Items, proofAnswer(p))
	}
	answer.Total = total
	h.rec.record(r.Context(), opSSODomainList, "success", reasonAccepted, nil)
	writeJSON(w, http.StatusOK, answer)
}

func (h ssoDomainHandlers) remove(w http.ResponseWriter, r *http.Request) {
	org, domain, who, ok := h.admitDomain(w, r, opSSODomainDelete)
	if !ok {
		return
	}
	if err := h.d.Proofs.Delete(r.Context(), org, domain, who); err != nil {
		h.storeFailure(w, r, opSSODomainDelete, err)
		return
	}
	h.rec.record(r.Context(), opSSODomainDelete, "success", reasonAccepted, nil)
	w.WriteHeader(http.StatusNoContent)
}
