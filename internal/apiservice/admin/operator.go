package admin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// Operator is the operator-verb surface of the admin area: what
// `dev-hops admin users|orgs` did through UserService, OrganizationService and
// MembershipService, over the same pgStore the routes use. It adds no route and
// changes none; the CLI (internal/adminops) is its only caller. Each method runs
// one Python session as one transaction, so a refused step leaves nothing behind.
type Operator struct {
	Pool *pgxpool.Pool
	// db replaces Pool in a unit test that runs without a database.
	db pgDB
	// Now is injectable for tests; nil means time.Now.
	Now func() time.Time
	// Logger receives the organization delete telemetry; nil discards it.
	Logger *slog.Logger
	// PlatformRolesOwned is AUTH_PLATFORM_ROLES_OWNED: the users reads take
	// is_superuser from the auth platform roles in AuthSchema.
	PlatformRolesOwned bool
	// AuthSchema is AUTH_DATABASE_SCHEMA (empty: "auth").
	AuthSchema string
	// OrgProvisioning is AUTH_PROXY_ORG_PROVISIONING: an organization create
	// would write go-api's rows only, so it refuses with ErrOrgProvisioningOn.
	OrgProvisioning bool
	// Provisioner is the client of auth-service's provisioning routes. Every
	// membership change and real organization delete goes through it, whatever
	// the switch says; nil refuses them with ErrNoProvisioner.
	Provisioner authprovision.Provisioner
	// readGrants replaces the org deletion's ClickHouse grant read in a test.
	readGrants func(context.Context, driver.Conn) ([]string, error)
	// readRefreshStates replaces the org deletion's refresh-state read in a test.
	readRefreshStates func(context.Context, driver.Conn, []string) (uint64, error)
}

func (o Operator) logger() *slog.Logger {
	if o.Logger != nil {
		return o.Logger
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// OperatorError is a refusal the operator reads: its Message is the text the
// Python verb printed after "Error: ".
type OperatorError struct{ Message string }

func (err *OperatorError) Error() string { return err.Message }

// ErrOrgProvisioningOn refuses an organization create while
// AUTH_PROXY_ORG_PROVISIONING is on: done here, it would write go-api's rows
// only and leave auth-service's apart.
var ErrOrgProvisioningOn = &OperatorError{Message: "AUTH_PROXY_ORG_PROVISIONING is on: organization creates go through the admin API, which sends them to the authentication service; this command would change go-api's rows only."}

var (
	errOrgIDExists     = &OperatorError{Message: "Organization id already exists"}
	errOrgIDWasDeleted = &OperatorError{Message: "Organization id was deleted before and cannot be reused"}
)

func refuse(format string, args ...any) error {
	return &OperatorError{Message: fmt.Sprintf(format, args...)}
}

// User is one user as the verbs print it.
type User struct {
	ID          uuid.UUID
	Email       string
	Username    *string
	IsSuperuser bool
	IsActive    bool
}

// Organization is one organization as the verbs print it.
type Organization struct {
	ID       uuid.UUID
	Slug     string
	Name     string
	Tier     string
	IsActive bool
}

func userView(user *fullUser) *User {
	return &User{ID: user.ID, Email: user.Email, Username: user.Username, IsSuperuser: user.IsSuperuser, IsActive: user.IsActive}
}

func orgView(org *organization) *Organization {
	return &Organization{ID: org.ID, Slug: org.Slug, Name: org.Name, Tier: org.Tier, IsActive: org.IsActive}
}

func (o Operator) store(db pgDB) pgStore {
	return pgStore{Pool: db, Now: o.Now, PlatformRolesOwned: o.PlatformRolesOwned, AuthSchema: o.AuthSchema}
}

// inTransaction runs fn over one transaction: committed when it returns nil,
// rolled back otherwise.
func (o Operator) inTransaction(ctx context.Context, fn func(store pgStore) error) error {
	var begin pgDB = o.Pool
	if o.db != nil {
		begin = o.db
	}
	tx, err := begin.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := fn(o.store(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ListUsers is UserService.list_all: newest first.
func (o Operator) ListUsers(ctx context.Context, limit int, includeInactive bool) ([]*User, error) {
	users, err := o.store(o.Pool).listAllUsers(ctx, listUsersFilter{Limit: limit, ActiveOnly: !includeInactive})
	if err != nil {
		return nil, err
	}
	out := make([]*User, len(users))
	for index, user := range users {
		out[index] = userView(user)
	}
	return out, nil
}

// UpdateUserInput is `admin users update`: a nil field is not given.
type UpdateUserInput struct {
	// The user: exactly one of ID, Email, Username is used, in that order.
	ID, Email, Username *string

	NewEmail, NewUsername, FullName    *string
	Password                           *string
	Active, Verified, Superuser        *bool
	MembershipOrg, Role, RemoveFromOrg *string
	// Actor is the user (id or email) that acts for a membership change: an
	// active owner or admin of the organization, or a superuser.
	Actor *string
}

func (in UpdateUserInput) hasProfileChange() bool {
	return in.NewEmail != nil || in.NewUsername != nil || in.FullName != nil ||
		in.Active != nil || in.Verified != nil || in.Superuser != nil
}

// WritesUsers reports whether the update changes a public.users column: a
// profile field or the password. A membership-only update writes none.
func (in UpdateUserInput) WritesUsers() bool {
	return in.hasProfileChange() || in.Password != nil
}

// UpdateUserResult is what an update did.
type UpdateUserResult struct {
	Email   string
	ID      uuid.UUID
	Changes []string
}

func pyBool(value bool) string {
	if value {
		return "True"
	}
	return "False"
}

// resolveOrg is the verb's _resolve_org: by slug, else by id (an id that is not
// a uuid is no organization).
func resolveOrg(ctx context.Context, store pgStore, identifier string) (*organization, error) {
	org, err := store.orgBySlug(ctx, identifier)
	if err != nil || org != nil {
		return org, err
	}
	id, err := pyUUID(identifier)
	if err != nil {
		return nil, nil
	}
	return store.orgByID(ctx, id)
}

// pyUUID is uuid.UUID(text) in Python (see internal/backfillrun for the same
// rule): "urn:" and "uuid:" dropped, braces trimmed, every hyphen dropped, 32 hex
// digits.
func pyUUID(text string) (uuid.UUID, error) {
	digits := strings.ReplaceAll(strings.ReplaceAll(text, "urn:", ""), "uuid:", "")
	digits = strings.ReplaceAll(strings.Trim(digits, "{}"), "-", "")
	if len(digits) != 32 {
		return uuid.Nil, errors.New("badly formed hexadecimal UUID string")
	}
	for _, character := range digits {
		if !strings.ContainsRune("0123456789abcdefABCDEF", character) {
			return uuid.Nil, errors.New("badly formed hexadecimal UUID string")
		}
	}
	digits = strings.ToLower(digits)
	return uuid.Parse(digits[0:8] + "-" + digits[8:12] + "-" + digits[12:16] + "-" + digits[16:20] + "-" + digits[20:])
}

// findUser is the lookup of the user verbs: by id, else email, else username (the first one given and
// non-empty). No identifier, a malformed id and an unknown user are refusals.
func findUser(ctx context.Context, store pgStore, id, email, username *string) (*fullUser, error) {
	var user *fullUser
	var err error
	switch {
	case id != nil && *id != "":
		parsed, parseErr := pyUUID(*id)
		if parseErr != nil {
			return nil, refuse("%s", parseErr.Error())
		}
		user, err = store.fullUserByID(ctx, parsed)
	case email != nil && *email != "":
		user, err = store.userByEmail(ctx, *email)
	case username != nil && *username != "":
		user, err = store.userByUsername(ctx, *username)
	default:
		return nil, refuse("Identify the user with --id, --email, or --username.")
	}
	if err != nil {
		return nil, err
	}
	if user == nil {
		return nil, refuse("User not found.")
	}
	return user, nil
}

// UpdateUser is the `admin users update` session for a membership change: auth-service owns users, so an update
// that writes a public.users column refuses with ErrUsersOwned before any database work. The membership step goes
// through the provisioning route.
func (o Operator) UpdateUser(ctx context.Context, in UpdateUserInput) (*UpdateUserResult, error) {
	if in.WritesUsers() {
		return nil, ErrUsersOwned
	}
	membershipWrite := in.MembershipOrg != nil || in.RemoveFromOrg != nil
	if in.MembershipOrg != nil && in.RemoveFromOrg != nil {
		return nil, ErrOneMembershipStep
	}
	if membershipWrite {
		if err := o.requireProvisioning(deref(in.Actor)); err != nil {
			return nil, err
		}
	}
	if !membershipWrite {
		return nil, refuse("No updates specified. Provide at least one field to update.")
	}
	if in.Role != nil && in.MembershipOrg == nil {
		return nil, refuse("--role requires --org.")
	}
	var plan membershipPlan
	var userID uuid.UUID
	var shown *UpdateUserResult
	err := o.inTransaction(ctx, func(store pgStore) error {
		user, err := findUser(ctx, store, in.ID, in.Email, in.Username)
		if err != nil {
			return err
		}
		userID, shown = user.ID, &UpdateUserResult{Email: user.Email, ID: user.ID}
		if plan.actor, err = resolveActorOn(ctx, store, strings.TrimSpace(deref(in.Actor))); err != nil {
			return err
		}
		return planMembershipChanges(ctx, store, user.ID, in, &plan)
	})
	if err != nil {
		return nil, err
	}
	if shown.Changes, err = o.applyMembershipPlan(ctx, plan, userID); err != nil {
		return nil, err
	}
	return shown, nil
}

// CreateOrgInput is `admin orgs create`.
type CreateOrgInput struct {
	ID          *string // a chosen id; nil mints one
	Name        string
	Slug        *string
	Description *string
	Tier        string
	OwnerEmail  *string
}

// CreateOrgResult is what a create made.
type CreateOrgResult struct {
	Org        *Organization
	OwnerEmail string
}

// validateOrganizationName is validate_organization_name.
func validateOrganizationName(name string) (string, error) {
	normalized := pythonparity.Strip(name)
	if normalized == "" {
		return "", refuse("Workspace name is required")
	}
	if utf8.RuneCountInString(normalized) > 100 {
		return "", refuse("Workspace name must be 100 characters or fewer")
	}
	return normalized, nil
}

// CreateOrg is OrganizationService.create with the owner looked up first: the
// slug is the name's slug unless given, and an existing slug gets a random
// eight-hex-digit suffix; a paid tier is managed "manual", community "stripe".
func (o Operator) CreateOrg(ctx context.Context, in CreateOrgInput) (*CreateOrgResult, error) {
	if o.OrgProvisioning {
		return nil, ErrOrgProvisioningOn
	}
	orgID := uuid.New()
	if in.ID != nil {
		given, err := pyUUID(*in.ID)
		if err != nil {
			return nil, refuse("Invalid organization id")
		}
		orgID = given
	}
	var result *CreateOrgResult
	err := o.inTransaction(ctx, func(store pgStore) error {
		var ownerID *uuid.UUID
		ownerEmail := ""
		if in.OwnerEmail != nil && *in.OwnerEmail != "" {
			owner, err := store.userByEmail(ctx, *in.OwnerEmail)
			if err != nil {
				return err
			}
			if owner == nil {
				return refuse("User with email %s not found", *in.OwnerEmail)
			}
			ownerID, ownerEmail = &owner.ID, *in.OwnerEmail
		}
		name, err := validateOrganizationName(in.Name)
		if err != nil {
			return err
		}
		if in.ID != nil {
			if existing, err := store.orgByID(ctx, orgID); err != nil {
				return err
			} else if existing != nil {
				return errOrgIDExists
			}
			if deleted, err := store.orgIDWasDeleted(ctx, orgID); err != nil {
				return err
			} else if deleted {
				return errOrgIDWasDeleted
			}
		}
		slug := ""
		if in.Slug != nil {
			slug = *in.Slug
		}
		explicitSlug := slug != ""
		if slug == "" {
			slug = slugify(name)
		}
		if existing, err := store.orgBySlug(ctx, slug); err != nil {
			return err
		} else if existing != nil {
			if in.ID != nil && explicitSlug {
				return refuse("Organization slug already exists")
			}
			suffix := make([]byte, 4)
			if _, err := rand.Read(suffix); err != nil {
				return err
			}
			slug = slug + "-" + hex.EncodeToString(suffix)
		}
		managedBy := "stripe"
		if in.Tier != "community" {
			managedBy = "manual"
		}
		org := &organization{ID: orgID, Slug: slug, Name: name, Description: in.Description,
			Settings: []byte("{}"), Tier: in.Tier, ManagedBy: managedBy, IsActive: true}
		if err := store.insertOrganizationTx(ctx, store.Pool, org); err != nil {
			if in.ID != nil && isOrganizationPKViolation(err) {
				return errOrgIDExists
			}
			return err
		}
		if ownerID != nil {
			if _, err := store.insertMembershipTx(ctx, store.Pool, org.ID, *ownerID, "owner", nil); err != nil {
				return err
			}
		}
		result = &CreateOrgResult{Org: orgView(org), OwnerEmail: ownerEmail}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ListOrgs is OrganizationService.list_all: newest first.
func (o Operator) ListOrgs(ctx context.Context, limit int, includeInactive bool) ([]*Organization, error) {
	orgs, err := o.store(o.Pool).listOrganizations(ctx, limit, 0, !includeInactive)
	if err != nil {
		return nil, err
	}
	out := make([]*Organization, len(orgs))
	for index, org := range orgs {
		out[index] = orgView(org)
	}
	return out, nil
}

var _ = pgx.ErrNoRows

// DeleteOrgConfig is what an organization deletion needs beyond the database,
// as the API service builds it for the DELETE /orgs/{id} route: the ClickHouse
// DSN of the analytics purge ("" leaves a warning in the result), the settings
// decryptor and PagerDuty client identity of the OAuth revoke, and the client
// it revokes with (nil means a client that follows no redirect, 10 s timeout).
type DeleteOrgConfig struct {
	ClickHouseDSN string
	Decryptor     providerfoundation.FernetDecryptor
	PagerDuty     providerfoundation.PagerDutyRevokeConfig
	HTTPDoer      providerfoundation.HTTPDoer
	// Actor is the user (id or email) that acts for a real delete: an active
	// superuser, as auth-service's deprovision route requires.
	Actor string
	// ACROrgRevoker revokes the organization's acr credentials before the purge (ACR_REVOKE_*); nil is the no_client
	// case: the delete goes on with one ERROR line and one count.
	ACROrgRevoker OrgCredentialRevoker
}

// orgDeleteHandlers is the handler set one delete runs. A real delete asks
// auth-service first, through the provisioner; a dry run asks nothing.
func (o Operator) orgDeleteHandlers(config DeleteOrgConfig, httpDoer providerfoundation.HTTPDoer, dryRun bool) *handlers {
	var db pgDB = o.Pool
	if o.db != nil {
		db = o.db
	}
	h := &handlers{
		store:             o.store(db),
		logger:            o.logger(),
		clickHouseDSN:     config.ClickHouseDSN,
		decryptor:         config.Decryptor,
		pagerDuty:         config.PagerDuty,
		httpDoer:          httpDoer,
		readGrants:        o.readGrants,
		readRefreshStates: o.readRefreshStates,
		acrOrgRevoker:     config.ACROrgRevoker,
		authTablesReduced: o.OrgProvisioning,
	}
	if !dryRun {
		h.orgDeletionSource = orgDeletionSourceCLI
		h.orgDeletionActor = new(uuid.UUID)
		h.orgProvision = actorProvisioner{Provisioner: o.Provisioner, actor: config.Actor, resolve: o.resolveActor, resolved: h.orgDeletionActor}
	}
	return h
}

// DeleteOrg is OrganizationDeletionService.delete as `admin orgs delete` runs
// it, and the same code as the DELETE /orgs/{id} route: the org's Postgres rows
// and ClickHouse rows are counted and (not a dry run) deleted. A malformed id is
// a refusal; any other failure is returned as it is.
func (o Operator) DeleteOrg(ctx context.Context, orgID string, dryRun bool, config DeleteOrgConfig) (map[string]any, error) {
	orgUUID, err := pyUUID(orgID)
	if err != nil {
		return nil, refuse("Invalid organization id")
	}
	if !dryRun {
		if err := o.requireProvisioning(config.Actor); err != nil {
			return nil, err
		}
		// The actor is read when the deprovision call is made, after the
		// ClickHouse checks: a refused delete touches no Postgres row.
		ctx = policy.WithUser(ctx, &policy.User{})
	}
	httpDoer := revokeDoer(config.HTTPDoer)
	h := o.orgDeleteHandlers(config, httpDoer, dryRun)
	result, err := h.deleteOrganizationData(ctx, orgUUID, dryRun)
	if err != nil {
		var refused *orgDeletionRefusedError
		if errors.As(err, &refused) {
			return nil, refuse("%s", orgDeletionRefusedDetail)
		}
		var authErr *orgDeletionAuthError
		if errors.As(err, &authErr) {
			return nil, provisionError(authErr.err, "")
		}
		var incomplete *orgDeletionIncompleteError
		if errors.As(err, &incomplete) {
			return nil, refuse("%s", orgDeletionIncompleteDetail)
		}
		if errors.Is(err, errOrgDeletionRevocationInFlight) {
			return nil, refuse("%s", orgDeletionRevocationInFlightDetail)
		}
		if errors.Is(err, errOrgDeletionMembershipsRemain) {
			return nil, refuse("%s", orgDeletionMembershipsRemainDetail)
		}
		if errors.Is(err, errOrgDeletionACRRevoke) {
			return nil, refuse("%s", orgDeletionACRRevokeAnswer(err))
		}
		return nil, err
	}
	plain, _ := plainJSON(result.json()).(map[string]any)
	return plain, nil
}

// plainJSON turns a pyjson value into the plain maps and slices encoding/json
// writes (with its keys sorted, as json.dumps(sort_keys=True) does).
func plainJSON(value pyjson.Value) any {
	switch typed := value.(type) {
	case *pyjson.Object:
		out := make(map[string]any, typed.Len())
		for _, key := range typed.Keys() {
			item, _ := typed.Get(key)
			out[key] = plainJSON(item)
		}
		return out
	case []pyjson.Value:
		out := make([]any, len(typed))
		for index, item := range typed {
			out[index] = plainJSON(item)
		}
		return out
	}
	return value
}

// LLMSettingsConfig is what the BYO LLM settings verbs need beyond the database:
// the settings decryptor (the API key is stored encrypted).
type LLMSettingsConfig struct {
	Decryptor providerfoundation.FernetDecryptor
}

// LLMSettingsInput is `admin llm-settings set`: Model, APIKey and BaseURL nil
// when not given.
type LLMSettingsInput struct {
	Provider       string
	Model, BaseURL *string
	APIKey         *string `json:"-"`
}

func (o Operator) llmHandlers(config LLMSettingsConfig) *handlers {
	return &handlers{store: o.store(o.Pool), decryptor: config.Decryptor,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// llmError turns what the shared LLM settings functions return into what the
// verb prints: a refusal is its message, any other failure is returned as it is.
func llmError(refusal *llmRefusal, err error) error {
	if refusal != nil {
		return &OperatorError{Message: refusal.message()}
	}
	return err
}

// llmSettingsDocument is get_llm_settings_response's model_dump: every field,
// None as null, before the caller sorts and indents it.
func llmSettingsDocument(response *pyjson.Object) map[string]any {
	document := map[string]any{"provider": nil, "model": nil, "api_key": nil, "base_url": nil, "concurrency": nil}
	for _, key := range response.Keys() {
		value, _ := response.Get(key)
		if number, ok := value.(pyjson.Int); ok {
			document[key] = json.Number(number.String())
			continue
		}
		document[key] = value
	}
	return document
}

// GetLLMSettings is `admin llm-settings get`: the org's BYO LLM settings with
// the API key masked. The organization must exist and hold the BYO LLM tier.
func (o Operator) GetLLMSettings(ctx context.Context, orgID string, config LLMSettingsConfig) (map[string]any, error) {
	h := o.llmHandlers(config)
	if refusal, err := h.byoLLMAccess(ctx, orgID, false); refusal != nil || err != nil {
		return nil, llmError(refusal, err)
	}
	response, err := h.llmSettingsResponse(ctx, h.store.Pool, orgID)
	if err != nil {
		return nil, err
	}
	return llmSettingsDocument(response), nil
}

// SetLLMSettings is `admin llm-settings set`: an empty provider is refused, then
// the same access gate and upsert as the PUT route (no budget, no concurrency: the
// verb has neither), so a BYO provider without a model is refused as the route
// does. Any failure after the input checks reads "failed to update
// LLM settings" (Python's catch-all), the refusals their own message.
func (o Operator) SetLLMSettings(ctx context.Context, orgID string, in LLMSettingsInput, config LLMSettingsConfig) (map[string]any, error) {
	provider := pythonparity.Strip(in.Provider)
	if provider == "" {
		return nil, refuse("invalid LLM settings input: provider must not be empty")
	}
	h := o.llmHandlers(config)
	org, refusal, err := h.byoLLMAccessOrg(ctx, orgID, false)
	if refusal == nil && err == nil {
		var out *pyjson.Object
		out, refusal, err = h.applyLLMSettings(ctx, org, llmUpsert{provider: provider, model: in.Model, apiKey: in.APIKey, baseURL: in.BaseURL, requireModel: true})
		if refusal == nil && err == nil {
			return llmSettingsDocument(out), nil
		}
	}
	if refusal != nil {
		return nil, llmError(refusal, nil)
	}
	return nil, &llmFailure{message: "failed to update LLM settings", cause: err}
}

// llmFailure is a failure Python reports by a fixed text; the cause is kept for
// the operator's log.
type llmFailure struct {
	message string
	cause   error
}

func (e *llmFailure) Error() string { return e.message }

// FixedText is the text Python prints for the failure.
func (e *llmFailure) FixedText() string { return e.message }
func (e *llmFailure) Unwrap() error     { return e.cause }

// DeleteLLMSettings is `admin llm-settings delete`: cleanup access (the tier and
// the feature flag are not checked, so stored credentials stay removable), then
// every llm key of the org is deleted; none existing is a refusal.
func (o Operator) DeleteLLMSettings(ctx context.Context, orgID string, config LLMSettingsConfig) error {
	h := o.llmHandlers(config)
	refusal, err := h.byoLLMAccess(ctx, orgID, true)
	if refusal == nil && err == nil {
		var credentials int
		credentials, err = h.deleteLLMSettingsRows(ctx, orgID)
		if err == nil {
			if credentials == 0 {
				return refuse("LLM settings not found")
			}
			return nil
		}
	}
	if refusal != nil {
		return llmError(refusal, nil)
	}
	return &llmFailure{message: "failed to delete LLM settings", cause: err}
}
