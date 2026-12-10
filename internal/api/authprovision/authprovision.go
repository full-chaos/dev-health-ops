// Package authprovision is go-api's client of auth-service's provisioning
// routes (memberships, invites, organization deprovision), used behind
// AUTH_PROXY_ORG_PROVISIONING. It presents the go-api workload token only (the
// service credential holding memberships:write is retired). Core is the one
// transport; orgreactivate's client is built on it too.
package authprovision

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"time"

	"github.com/full-chaos/dev-health-go/workloadtoken"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/httpguard"
)

// The provisioning routes on auth-service's API listener.
const (
	PathMembershipAdd      = "/internal/v1/memberships/add"
	PathMembershipRole     = "/internal/v1/memberships/role"
	PathMembershipRemove   = "/internal/v1/memberships/remove"
	PathMembershipTransfer = "/internal/v1/memberships/transfer"
	PathInviteCreate       = "/internal/v1/invites/create"
	PathInviteAccept       = "/internal/v1/invites/accept"
	PathOrgDeprovision     = "/internal/v1/organizations/deprovision"
	PathOrgOnboard         = "/internal/v1/organizations/onboard"
	PathOrgCreate          = "/internal/v1/organizations/create"
)

// WorkloadAudience is the audience of the workload token auth-service accepts
// on its provisioning routes.
const WorkloadAudience = "auth-service"

const (
	maxAnswerBytes = 64 << 10
	defaultTimeout = 10 * time.Second
	// maxRetryAfter bounds the Refused.RetryAfter a 429 can carry here; a caller bounds its own wait below it.
	maxRetryAfter = time.Hour
	// maxRequestMetadataBytes is the routes' bound on request_metadata.
	maxRequestMetadataBytes = 2048
)

var (
	// ErrRefused: auth-service answered with a refusal (any 4xx). The call
	// changed nothing. The error is a *Refused.
	ErrRefused = errors.New("authprovision: auth-service refused the request")
	// ErrUnavailable: the route was unreachable or slow, answered 5xx or
	// anything else that is not the answer the request asked for.
	ErrUnavailable = errors.New("authprovision: auth-service provisioning route unavailable")
)

// Refused is a 4xx answer: its status and its error.v1 reason_code ("" when
// the answer named none, or named something that is not a plain code).
// RetryAfter is a 429's Retry-After in whole seconds (at most maxRetryAfter),
// zero on any other answer or when the header is not delta-seconds: a caller that waits uses it.
// RetryAfterHeader is the same header exactly as auth-service sent it when it is a valid RFC 9110 value
// (delta-seconds, or an HTTP-date in any of the three forms), "" on any other answer or when the value is not
// valid: a caller that forwards the 429 writes it as it is.
type Refused struct {
	Status           int
	Reason           string
	RetryAfter       time.Duration
	RetryAfterHeader string
}

func (r *Refused) Error() string {
	return fmt.Sprintf("%s: status %d reason %q", ErrRefused, r.Status, r.Reason)
}

func (r *Refused) Is(target error) bool { return target == ErrRefused }

// ReasonOf is the reason code of a refusal, "" for any other error.
func ReasonOf(err error) string {
	var refused *Refused
	if errors.As(err, &refused) {
		return refused.Reason
	}
	return ""
}

var reasonPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{2,63}$`)

// Core posts JSON to one auth-service with the go-api workload token: no
// environment proxy, no redirect followed, a bounded answer, and no credential
// or answer text in any error. The token is set by the workload client's
// transport; Post sets no Authorization header.
type Core struct {
	base url.URL
	http *http.Client
}

// NewWorkloadCore builds a Core that presents the workload token of workload
// (audience WorkloadAudience) to base. The token is never held here: the
// workload client sets it, and a call with no usable token fails as
// ErrUnavailable with nothing sent. There is no session credential to fall
// back to.
func NewWorkloadCore(base *url.URL, workload *workloadtoken.Client, timeout time.Duration) (*Core, error) {
	if base == nil {
		return nil, errors.New("authprovision: no auth-service URL")
	}
	if workload == nil {
		return nil, errors.New("authprovision: no workload token client")
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	origin := url.URL{Scheme: base.Scheme, Host: base.Host}
	client, err := workload.HTTPClient(httpguard.SharedTransport(), origin.String(), WorkloadAudience)
	if err != nil {
		return nil, fmt.Errorf("authprovision: workload token transport: %w", err)
	}
	client.Timeout = timeout
	return &Core{base: origin, http: httpguard.NoRedirects(client)}, nil
}

// HTTP is the Core's client (its redirect policy is checked by tests).
func (c *Core) HTTP() *http.Client { return c.http }

// Post sends request to path and decodes a 200 answer into answer. A 4xx is a
// *Refused; anything else that is not a 200 with a JSON body is
// ErrUnavailable. Neither error carries the answer's text.
func (c *Core) Post(ctx context.Context, path string, request, answer any) error {
	return c.PostExpecting(ctx, path, request, answer, http.StatusOK)
}

// PostExpecting is Post for a route whose success answer is exactly one of statuses (the SSO provider routes answer 201 to
// a create and 204, with no body, to a delete); any other status, 200 included, is ErrUnavailable. A nil answer expects
// no body: a body, however small, is ErrUnavailable.
func (c *Core) PostExpecting(ctx context.Context, path string, request, answer any, statuses ...int) error {
	raw, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("%w: encoding the request", ErrUnavailable)
	}
	endpoint := c.base
	endpoint.Path = path
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("%w: building the request", ErrUnavailable)
	}
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Accept", "application/json")
	response, err := c.http.Do(out)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, errors.Unwrap(err))
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes+1))
	switch {
	case err != nil:
		return fmt.Errorf("%w: reading the answer", ErrUnavailable)
	case response.StatusCode >= 400 && response.StatusCode < 500:
		return &Refused{Status: response.StatusCode, Reason: reasonIn(body), RetryAfter: retryAfterIn(response), RetryAfterHeader: retryAfterHeaderIn(response)}
	case !slices.Contains(statuses, response.StatusCode):
		return fmt.Errorf("%w: status %d", ErrUnavailable, response.StatusCode)
	case len(body) > maxAnswerBytes:
		return fmt.Errorf("%w: answer over %d bytes", ErrUnavailable, maxAnswerBytes)
	}
	if answer == nil {
		if len(body) != 0 {
			return fmt.Errorf("%w: a body where none is expected", ErrUnavailable)
		}
		return nil
	}
	if err := json.Unmarshal(body, answer); err != nil {
		return fmt.Errorf("%w: answer is not JSON", ErrUnavailable)
	}
	return nil
}

// retryAfterIn reads a 429's Retry-After as delta-seconds only (RFC 9110 10.2.3); an HTTP-date, a sign or any
// other form is zero.
func retryAfterIn(response *http.Response) time.Duration {
	value := response.Header.Get("Retry-After")
	if response.StatusCode != http.StatusTooManyRequests || value == "" {
		return 0
	}
	var seconds int64
	for _, c := range value {
		if c < '0' || c > '9' {
			return 0
		}
		if seconds = seconds*10 + int64(c-'0'); seconds > int64(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
	}
	return time.Duration(seconds) * time.Second
}

// retryAfterHeaderIn is a 429's Retry-After as received when it is a valid RFC 9110 10.2.3 value: delta-seconds (1*DIGIT,
// so "0" and "003" are valid) or an HTTP-date (IMF-fixdate, or the obsolete rfc850-date and asctime-date of 5.6.7). Any
// other value, and any other status, is "". The value is not clamped and not rewritten.
func retryAfterHeaderIn(response *http.Response) string {
	value := response.Header.Get("Retry-After")
	if response.StatusCode != http.StatusTooManyRequests || value == "" {
		return ""
	}
	digits := true
	for _, c := range value {
		if c < '0' || c > '9' {
			digits = false
			break
		}
	}
	if digits {
		return value
	}
	if _, err := http.ParseTime(value); err != nil {
		return ""
	}
	return value
}

func reasonIn(body []byte) string {
	var doc struct {
		ReasonCode string `json:"reason_code"`
	}
	if len(body) > maxAnswerBytes || json.Unmarshal(body, &doc) != nil || !reasonPattern.MatchString(doc.ReasonCode) {
		return ""
	}
	return doc.ReasonCode
}

// Membership is a membership answer.
type Membership struct {
	ID, OrgID, PrincipalID uuid.UUID
	Role, Status           string
}

// InviteRequest is an invite create.
type InviteRequest struct {
	OrgID           uuid.UUID
	Email, Role     string
	TTL             time.Duration
	Actor           uuid.UUID
	Description     string
	RequestMetadata json.RawMessage
}

// Invite is a created invite: its token is answered once.
type Invite struct {
	ID        uuid.UUID
	Token     string
	ExpiresAt time.Time
}

// AcceptRequest is an invite accept by PrincipalID.
type AcceptRequest struct {
	Token           string
	PrincipalID     uuid.UUID
	Description     string
	RequestMetadata json.RawMessage
}

// Accepted is an accepted invite.
type Accepted struct {
	InviteID, OrgID, MembershipID uuid.UUID
	Role                          string
}

// OnboardRequest is the first organization of PrincipalID.
type OnboardRequest struct {
	PrincipalID     uuid.UUID
	Name            string
	Description     string
	RequestMetadata json.RawMessage
}

// CreateOrganizationRequest is an organization a superuser creates. Owner nil
// creates it with no member.
type CreateOrganizationRequest struct {
	Actor           uuid.UUID
	Slug, Name      string
	Description     *string
	Settings        json.RawMessage
	Tier, ManagedBy string
	Owner           *uuid.UUID
}

// Born is a created organization.
type Born struct {
	OrgID        uuid.UUID
	MembershipID *uuid.UUID
}

// Provisioner is the provisioning routes as go-api calls them.
type Provisioner interface {
	AddMember(ctx context.Context, org, principal, actor uuid.UUID, role string, invitedBy *uuid.UUID) (Membership, error)
	ChangeRole(ctx context.Context, org, principal, actor uuid.UUID, role string) (Membership, error)
	RemoveMember(ctx context.Context, org, principal, actor uuid.UUID) error
	TransferOwnership(ctx context.Context, org, from, to, actor uuid.UUID) error
	CreateInvite(ctx context.Context, in InviteRequest) (Invite, error)
	AcceptInvite(ctx context.Context, in AcceptRequest) (Accepted, error)
	Deprovision(ctx context.Context, org, actor uuid.UUID) error
	OnboardOrganization(ctx context.Context, in OnboardRequest) (Born, error)
	CreateOrganization(ctx context.Context, in CreateOrganizationRequest) (Born, error)
}

// Client calls the provisioning routes of one auth-service.
type Client struct{ core *Core }

var _ Provisioner = (*Client)(nil)

// NewWorkload builds a Client that presents the workload token of workload
// (see NewWorkloadCore).
func NewWorkload(base *url.URL, workload *workloadtoken.Client, timeout time.Duration) (*Client, error) {
	core, err := NewWorkloadCore(base, workload, timeout)
	if err != nil {
		return nil, err
	}
	return &Client{core: core}, nil
}

type routeMembership struct {
	MembershipID   string  `json:"membership_id"`
	OrganizationID string  `json:"organization_id"`
	PrincipalID    string  `json:"principal_id"`
	Role           *string `json:"role"`
	Status         string  `json:"status"`
}

// membership checks that the answer names org and principal in status (and,
// when role is set, with that role).
func (a routeMembership) membership(org, principal uuid.UUID, status, role string) (Membership, error) {
	id, err := uuid.Parse(a.MembershipID)
	if err != nil || a.OrganizationID != org.String() || a.PrincipalID != principal.String() || a.Status != status ||
		(role != "" && (a.Role == nil || *a.Role != role)) {
		return Membership{}, fmt.Errorf("%w: answer is not the requested membership", ErrUnavailable)
	}
	out := Membership{ID: id, OrgID: org, PrincipalID: principal, Status: a.Status}
	if a.Role != nil {
		out.Role = *a.Role
	}
	return out, nil
}

// AddMember adds principal to org with role, acting as actor.
func (c *Client) AddMember(ctx context.Context, org, principal, actor uuid.UUID, role string, invitedBy *uuid.UUID) (Membership, error) {
	request := map[string]any{"organization_id": org.String(), "principal_id": principal.String(), "actor_principal_id": actor.String(), "role": role}
	if invitedBy != nil {
		request["invited_by_principal_id"] = invitedBy.String()
	}
	var answer routeMembership
	if err := c.core.Post(ctx, PathMembershipAdd, request, &answer); err != nil {
		return Membership{}, err
	}
	return answer.membership(org, principal, "active", role)
}

// ChangeRole sets principal's role in org, acting as actor.
func (c *Client) ChangeRole(ctx context.Context, org, principal, actor uuid.UUID, role string) (Membership, error) {
	request := map[string]any{"organization_id": org.String(), "principal_id": principal.String(), "actor_principal_id": actor.String(), "role": role}
	var answer routeMembership
	if err := c.core.Post(ctx, PathMembershipRole, request, &answer); err != nil {
		return Membership{}, err
	}
	return answer.membership(org, principal, "active", role)
}

// RemoveMember removes principal from org, acting as actor.
func (c *Client) RemoveMember(ctx context.Context, org, principal, actor uuid.UUID) error {
	request := map[string]any{"organization_id": org.String(), "principal_id": principal.String(), "actor_principal_id": actor.String()}
	var answer routeMembership
	if err := c.core.Post(ctx, PathMembershipRemove, request, &answer); err != nil {
		return err
	}
	_, err := answer.membership(org, principal, "removed", "")
	return err
}

// TransferOwnership moves org's ownership from one member to another, acting
// as actor.
func (c *Client) TransferOwnership(ctx context.Context, org, from, to, actor uuid.UUID) error {
	request := map[string]any{"organization_id": org.String(), "from_principal_id": from.String(), "to_principal_id": to.String(),
		"actor_principal_id": actor.String()}
	var answer struct {
		OrganizationID   string `json:"organization_id"`
		FromPrincipalID  string `json:"from_principal_id"`
		OwnerPrincipalID string `json:"owner_principal_id"`
	}
	if err := c.core.Post(ctx, PathMembershipTransfer, request, &answer); err != nil {
		return err
	}
	if answer.OrganizationID != org.String() || answer.FromPrincipalID != from.String() || answer.OwnerPrincipalID != to.String() {
		return fmt.Errorf("%w: answer is not the requested transfer", ErrUnavailable)
	}
	return nil
}

// CreateInvite mints an invite. An empty description and request metadata
// over the route's bound are left out (the route refuses an empty text as
// malformed; auth-service then records its default).
func (c *Client) CreateInvite(ctx context.Context, in InviteRequest) (Invite, error) {
	request := map[string]any{"organization_id": in.OrgID.String(), "email": in.Email, "role": in.Role,
		"ttl_seconds": int64(in.TTL / time.Second), "actor_principal_id": in.Actor.String()}
	if in.Description != "" {
		request["description"] = in.Description
	}
	if len(in.RequestMetadata) > 0 && len(in.RequestMetadata) <= maxRequestMetadataBytes {
		request["request_metadata"] = in.RequestMetadata
	}
	var answer struct {
		InviteID  string `json:"invite_id"`
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := c.core.Post(ctx, PathInviteCreate, request, &answer); err != nil {
		return Invite{}, err
	}
	id, err1 := uuid.Parse(answer.InviteID)
	expires, err2 := time.Parse(time.RFC3339Nano, answer.ExpiresAt)
	if err1 != nil || err2 != nil || answer.Token == "" {
		return Invite{}, fmt.Errorf("%w: answer is not a created invite", ErrUnavailable)
	}
	return Invite{ID: id, Token: answer.Token, ExpiresAt: expires.UTC()}, nil
}

// AcceptInvite accepts the invite of a token for in.PrincipalID.
func (c *Client) AcceptInvite(ctx context.Context, in AcceptRequest) (Accepted, error) {
	request := map[string]any{"token": in.Token, "principal_id": in.PrincipalID.String()}
	if in.Description != "" {
		request["description"] = in.Description
	}
	if len(in.RequestMetadata) > 0 && len(in.RequestMetadata) <= maxRequestMetadataBytes {
		request["request_metadata"] = in.RequestMetadata
	}
	var answer struct {
		InviteID       string `json:"invite_id"`
		OrganizationID string `json:"organization_id"`
		MembershipID   string `json:"membership_id"`
		Role           string `json:"role"`
	}
	if err := c.core.Post(ctx, PathInviteAccept, request, &answer); err != nil {
		return Accepted{}, err
	}
	invite, err1 := uuid.Parse(answer.InviteID)
	org, err2 := uuid.Parse(answer.OrganizationID)
	membership, err3 := uuid.Parse(answer.MembershipID)
	if errors.Join(err1, err2, err3) != nil || answer.Role == "" {
		return Accepted{}, fmt.Errorf("%w: answer is not an accepted invite", ErrUnavailable)
	}
	return Accepted{InviteID: invite, OrgID: org, MembershipID: membership, Role: answer.Role}, nil
}

// Deprovision ends org's memberships and invites and suspends it, acting as
// the superuser actor. A repeat is a 200 that changes nothing.
func (c *Client) Deprovision(ctx context.Context, org, actor uuid.UUID) error {
	request := map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String()}
	var answer struct {
		OrganizationID string `json:"organization_id"`
	}
	if err := c.core.Post(ctx, PathOrgDeprovision, request, &answer); err != nil {
		return err
	}
	if answer.OrganizationID != org.String() {
		return fmt.Errorf("%w: answer is not the organization", ErrUnavailable)
	}
	return nil
}

type routeBorn struct {
	OrganizationID string  `json:"organization_id"`
	MembershipID   *string `json:"membership_id"`
}

func (a routeBorn) born() (Born, error) {
	org, err := uuid.Parse(a.OrganizationID)
	if err != nil {
		return Born{}, fmt.Errorf("%w: answer is not a created organization", ErrUnavailable)
	}
	out := Born{OrgID: org}
	if a.MembershipID != nil {
		id, err := uuid.Parse(*a.MembershipID)
		if err != nil {
			return Born{}, fmt.Errorf("%w: answer is not a created organization", ErrUnavailable)
		}
		out.MembershipID = &id
	}
	return out, nil
}

// OnboardOrganization creates PrincipalID's first organization, owned by it.
func (c *Client) OnboardOrganization(ctx context.Context, in OnboardRequest) (Born, error) {
	request := map[string]any{"principal_id": in.PrincipalID.String(), "organization_name": in.Name}
	if in.Description != "" {
		request["description"] = in.Description
	}
	if len(in.RequestMetadata) > 0 && len(in.RequestMetadata) <= maxRequestMetadataBytes {
		request["request_metadata"] = in.RequestMetadata
	}
	var answer routeBorn
	if err := c.core.Post(ctx, PathOrgOnboard, request, &answer); err != nil {
		return Born{}, err
	}
	return answer.born()
}

// CreateOrganization creates an organization, acting as the superuser Actor.
func (c *Client) CreateOrganization(ctx context.Context, in CreateOrganizationRequest) (Born, error) {
	request := map[string]any{"actor_principal_id": in.Actor.String(), "organization_name": in.Name, "slug": in.Slug,
		"tier": in.Tier, "managed_by": in.ManagedBy}
	if in.Description != nil {
		request["organization_description"] = *in.Description
	}
	if len(in.Settings) > 0 {
		request["settings"] = in.Settings
	}
	if in.Owner != nil {
		request["owner_principal_id"] = in.Owner.String()
	}
	var answer routeBorn
	if err := c.core.Post(ctx, PathOrgCreate, request, &answer); err != nil {
		return Born{}, err
	}
	return answer.born()
}
