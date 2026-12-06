package sso

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
)

// The SSO domain proof routes (AUTH_SSO_DOMAIN_PROOFS on go-api) stand in front of auth-service's: go-api checks the session,
// the SSO entitlement and the body's members, then passes the request and the answer through. auth-service is the one owner
// of the role rule, the domain rule and the verify limit, so go-api reads no role and holds no table of auth-service's reasons.

const (
	// domainsUnavailableReason is the named 503: auth-service cannot be reached, has not mounted its routes, or refused
	// go-api's own workload credential.
	domainsUnavailableReason = "sso_domain_proof_unavailable"
	domainsUnavailableText   = "SSO domain proofs are unavailable"
	domainsMalformedReason   = "malformed"
	// domainsRetryAfter is the named 503's Retry-After, the enforcer's (policy/enforce.go): the 503 is mostly a
	// configuration fault, so a short retry loop would gain nothing.
	domainsRetryAfter = "5"
)

// domainGate is the routes' 402: the process tier or the caller organization's SSO entitlement, as the provider routes.
func (h handlers) domainGate(w http.ResponseWriter, r *http.Request) bool {
	return h.providerGate(noInput)(w, r)
}

// domainScope is the session's organization and user; the organization is the token's, never the body's.
func (h handlers) domainScope(w http.ResponseWriter, r *http.Request) (org, actor uuid.UUID, ok bool) {
	caller := policy.UserFrom(r.Context())
	if caller == nil {
		policy.WriteInternal(w)
		return uuid.Nil, uuid.Nil, false
	}
	org, err := uuid.Parse(caller.OrgID)
	if err != nil {
		h.Logger.ErrorContext(r.Context(), "api sso domains: the session organization is not a UUID", "path", r.Pattern)
		policy.WriteInternal(w)
		return uuid.Nil, uuid.Nil, false
	}
	return org, caller.ID, true
}

func (h handlers) listDomains(w http.ResponseWriter, r *http.Request) {
	org, actor, ok := h.domainScope(w, r)
	if !ok {
		return
	}
	query := pybody.Query(r)
	request := authprovision.SSODomainListRequest{Org: org, Actor: actor,
		Limit: rawQueryValue(pybody.LastQueryValue(query, "limit")), Offset: rawQueryValue(pybody.LastQueryValue(query, "offset"))}
	raw, err := h.Domains.List(r.Context(), request)
	h.passThrough(w, r, "list", raw, err)
}

func (h handlers) issueDomain(w http.ResponseWriter, r *http.Request) {
	org, actor, ok := h.domainScope(w, r)
	if !ok {
		return
	}
	object := bodyObject(r)
	if object == nil {
		writeDomainRefusal(w, http.StatusBadRequest, domainsMalformedReason, nil)
		return
	}
	for _, name := range object.Keys() {
		if name != "domain" {
			writeDomainRefusal(w, http.StatusBadRequest, domainsMalformedReason, nil)
			return
		}
	}
	raw, err := h.Domains.Issue(r.Context(), org, actor, rawMember(object, "domain"))
	h.passThrough(w, r, "issue", raw, err)
}

func (h handlers) verifyDomain(w http.ResponseWriter, r *http.Request) {
	org, actor, ok := h.domainScope(w, r)
	if !ok {
		return
	}
	raw, err := h.Domains.Verify(r.Context(), org, actor, r.PathValue("domain"))
	h.passThrough(w, r, "verify", raw, err)
}

func (h handlers) deleteDomain(w http.ResponseWriter, r *http.Request) {
	org, actor, ok := h.domainScope(w, r)
	if !ok {
		return
	}
	if err := h.Domains.Delete(r.Context(), org, actor, r.PathValue("domain")); err != nil {
		h.domainFault(w, r, "delete", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// passThrough writes auth-service's 200 value (JSON the client checked) through json.Encoder, or the refusal: the bytes
// are compacted, with <, >, & escaped, and end in a newline, so the length is the encoder's, not auth-service's.
func (h handlers) passThrough(w http.ResponseWriter, r *http.Request, step string, raw json.RawMessage, err error) {
	if err != nil {
		h.domainFault(w, r, step, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(raw); err != nil {
		h.Logger.WarnContext(r.Context(), "api sso domains: writing the answer failed", "path", r.Pattern, "step", step, "error", err.Error())
	}
}

// domainFault passes an auth-service refusal through with its status and reason_code (a 429 keeps its Retry-After). A 401
// (go-api's own workload credential), a refusal with no reason_code (auth-service's mux 404 while its routes are not
// mounted), a 5xx or a transport fault is the named 503, never a 404 a user would read as "no proof".
func (h handlers) domainFault(w http.ResponseWriter, r *http.Request, step string, err error) {
	var refused *authprovision.Refused
	if errors.As(err, &refused) && refused.Status != http.StatusUnauthorized && refused.Reason != "" {
		var extra http.Header
		if refused.Status == http.StatusTooManyRequests && refused.RetryAfter > 0 {
			extra = http.Header{"Retry-After": {strconv.FormatInt(int64(refused.RetryAfter.Seconds()), 10)}}
		}
		writeDomainRefusal(w, refused.Status, refused.Reason, extra)
		return
	}
	h.Logger.WarnContext(r.Context(), "api sso domains: auth-service call failed", "path", r.Pattern, "step", step, "error", err.Error())
	detail := policy.ErrorDetail(domainsUnavailableText)
	detail.Set("reason_code", domainsUnavailableReason)
	policy.WriteDetail(w, http.StatusServiceUnavailable, detail, http.Header{"Retry-After": {domainsRetryAfter}})
}

func writeDomainRefusal(w http.ResponseWriter, status int, reason string, extra http.Header) {
	detail := policy.ErrorDetail(http.StatusText(status))
	detail.Set("reason_code", reason)
	policy.WriteDetail(w, status, detail, extra)
}

// rawQueryValue is a query value for auth-service to check: a JSON number as written, any other text as a JSON string, nil
// when the query does not name it.
func rawQueryValue(value *string) json.RawMessage {
	if value == nil {
		return nil
	}
	var number json.Number
	if err := json.Unmarshal([]byte(*value), &number); err == nil {
		return json.RawMessage(*value)
	}
	raw, _ := json.Marshal(*value)
	return raw
}
