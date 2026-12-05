// Package usersbackfill copies public.users into auth.principals, auth.users
// and auth.external_identities: public.users is the source. The users-backfill
// verb, the seed tool, always runs it insert-only (CHAOS-13382). It reports
// counts only; no id, address or verifier reaches a log, an error or the report.
package usersbackfill

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity/saml"
)

// Row is the part of one public.users row the backfill reads.
type Row struct {
	ID             uuid.UUID
	Email          string
	FullName       *string
	PasswordHash   *string
	Active         bool
	Verified       bool
	AuthProvider   *string
	AuthProviderID *string
	Superuser      bool
	TokenVersion   int64
	LastLoginAt    *time.Time
	// SSOProviderID is users.sso_provider_id; SSOProviderProtocol is the protocol of that provider row (nil when the
	// account is unbound or the row is gone).
	SSOProviderID       *uuid.UUID
	SSOProviderProtocol *string
	// SAMLNameIDFormat and SAMLSPNameQualifier are users.saml_nameid_format and users.saml_sp_name_qualifier: NULL until
	// the account signs in through go-api SAML after the columns exist.
	SAMLNameIDFormat, SAMLSPNameQualifier *string
	// SelfHostedGitLab: a gitlab account of a self-hosted GitLab instance, read from the provider config: bound to a
	// self-hosted oauth_gitlab provider row, or unbound with exactly one active candidate row that is self-hosted.
	// Its numeric id is the instance's, never a gitlab.com subject, so it carries no gitlab.com social key.
	SelfHostedGitLab bool
}

// Skip classes. A skipped user is counted, not written, and fails the run.
const (
	SkipUnknownHashFormat   = "unknown_hash_format"
	SkipEmailCollision      = "email_collision"
	SkipIdentityConflict    = "identity_conflict"
	SkipProviderAlreadyLink = "provider_already_linked"
	SkipInvalidIdentity     = "invalid_identity"
	SkipStoreError          = "store_error"
)

// Source pages public.users in id order. A nil after starts at the first row,
// so the all-zero id is an ordinary key.
type Source interface {
	Page(ctx context.Context, after *uuid.UUID, limit int) ([]Row, error)
}

// Sink writes one user. *identity.Store satisfies it.
type Sink interface {
	BackfillUser(ctx context.Context, t identity.BackfillTarget, dryRun bool) (identity.BackfillResult, error)
}

// Report is the outcome of a run.
type Report struct {
	DryRun           bool
	Seen             int
	Inserted         int
	Updated          int
	Unchanged        int
	IdentityLinked   int
	IdentityNotCarry int
	DisplayNameDrift int
	LastLoginDrift   int
	RoleGranted      int
	RoleRevoked      int
	// RoleSkippedOwned counts users whose platform role differs from
	// is_superuser and was left alone because platform roles are owned.
	RoleSkippedOwned int
	// ExpiredGranted are the ids of expired assignments a person granted to a
	// superuser; the backfill leaves them and reports them.
	ExpiredGranted []uuid.UUID
	Skipped        map[string]int

	// IdentityRelinkPending counts the not-carried SSO accounts the owned store re-links at their first sign-in
	// (identity.IsSSORelinkable).
	IdentityRelinkPending int
	// SSOSubjectUnverifiable counts the not-carried SAML accounts readiness cannot waive: their stored NameID
	// parts are missing (never signed in) or do not key, e.g. a transient NameID (SubjectUnverifiable); each holds the
	// users-owned guard until it has an identity.
	SSOSubjectUnverifiable int
	// InsertOnly is Options.InsertOnly; Kept counts the existing users it left as they are.
	InsertOnly bool
	Kept       int
}

// SkippedTotal is the number of users that were not written.
func (r Report) SkippedTotal() int {
	n := 0
	for _, c := range r.Skipped {
		n += c
	}
	return n
}

// Lines renders the report as stable key=value lines.
func (r Report) Lines() []string {
	mode := "write"
	if r.InsertOnly {
		mode = "insert-only"
	}
	if r.DryRun {
		mode = "dry-run"
	}
	lines := []string{
		"mode=" + mode,
		fmt.Sprintf("seen=%d", r.Seen),
		fmt.Sprintf("inserted=%d", r.Inserted),
		fmt.Sprintf("updated=%d", r.Updated),
		fmt.Sprintf("unchanged=%d", r.Unchanged),
	}
	if r.InsertOnly {
		// Only an insert-only run has the line: the default run's report is as before.
		lines = append(lines, fmt.Sprintf("kept=%d", r.Kept))
	}
	lines = append(lines,
		fmt.Sprintf("identity_linked=%d", r.IdentityLinked),
		fmt.Sprintf("identity_not_carried=%d", r.IdentityNotCarry),
		fmt.Sprintf("identity_relink_pending=%d", r.IdentityRelinkPending),
		fmt.Sprintf("sso_subject_unverifiable=%d", r.SSOSubjectUnverifiable),
		fmt.Sprintf("display_name_drift=%d", r.DisplayNameDrift),
		fmt.Sprintf("last_login_drift=%d", r.LastLoginDrift),
		fmt.Sprintf("platform_role_granted=%d", r.RoleGranted),
		fmt.Sprintf("platform_role_revoked=%d", r.RoleRevoked),
		fmt.Sprintf("platform_role_skipped_owned=%d", r.RoleSkippedOwned),
		fmt.Sprintf("platform_role_expired_granted=%d", len(r.ExpiredGranted)),
	)
	expired := make([]string, 0, len(r.ExpiredGranted))
	for _, id := range r.ExpiredGranted {
		expired = append(expired, id.String())
	}
	sort.Strings(expired)
	for _, id := range expired {
		lines = append(lines, "platform_role_expired_granted.assignment="+id)
	}
	lines = append(lines, fmt.Sprintf("skipped=%d", r.SkippedTotal()))
	classes := make([]string, 0, len(r.Skipped))
	for c := range r.Skipped {
		classes = append(classes, c)
	}
	sort.Strings(classes)
	for _, c := range classes {
		lines = append(lines, fmt.Sprintf("skipped.%s=%d", c, r.Skipped[c]))
	}
	return lines
}

// Options configures Run.
type Options struct {
	DryRun    bool
	BatchSize int
	// PlatformRolesOwned is AUTH_PLATFORM_ROLES_OWNED: the platform role leg
	// writes nothing and counts each difference.
	PlatformRolesOwned bool
	// InsertOnly creates the auth users that are missing and never changes an
	// existing one (identity.BackfillTarget.InsertOnly). The verb always sets it.
	InsertOnly bool
}

// Run copies every user. Per-user failures are counted by class and the run
// continues; a failure of the source, or a cancelled context, stops it.
func Run(ctx context.Context, src Source, sink Sink, opts Options) (Report, error) {
	batch := opts.BatchSize
	if batch <= 0 {
		batch = 500
	}
	rep := Report{DryRun: opts.DryRun, InsertOnly: opts.InsertOnly, Skipped: map[string]int{}}
	var after *uuid.UUID
	for {
		rows, err := src.Page(ctx, after, batch)
		if err != nil {
			return rep, errors.New("usersbackfill: reading public.users failed")
		}
		if len(rows) == 0 {
			return rep, nil
		}
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return rep, err
			}
			rep.Seen++
			target, class, notCarried := Map(row)
			if class != "" {
				rep.Skipped[class]++
				continue
			}
			if notCarried {
				rep.IdentityNotCarry++
				if Relinkable(row) {
					rep.IdentityRelinkPending++
				}
				if SubjectUnverifiable(row) {
					rep.SSOSubjectUnverifiable++
				}
			}
			target.PlatformRolesOwned = opts.PlatformRolesOwned
			target.InsertOnly = opts.InsertOnly
			res, err := sink.BackfillUser(ctx, target, opts.DryRun)
			if err != nil {
				rep.Skipped[classify(err)]++
				continue
			}
			switch {
			case res.Kept:
				rep.Kept++
			case res.Inserted:
				rep.Inserted++
			case res.Updated:
				rep.Updated++
			default:
				rep.Unchanged++
			}
			if res.IdentityLinked {
				rep.IdentityLinked++
			}
			if res.DisplayNameDrift {
				rep.DisplayNameDrift++
			}
			if res.LastLoginDrift {
				rep.LastLoginDrift++
			}
			if res.RoleGranted {
				rep.RoleGranted++
			}
			if res.RoleRevoked {
				rep.RoleRevoked++
			}
			if res.RoleSkipped {
				rep.RoleSkippedOwned++
			}
			if res.RoleExpiredGranted != nil {
				rep.ExpiredGranted = append(rep.ExpiredGranted, *res.RoleExpiredGranted)
			}
		}
		last := rows[len(rows)-1].ID
		after = &last
	}
}

func classify(err error) string {
	switch {
	case errors.Is(err, identity.ErrEmailCollision):
		return SkipEmailCollision
	case errors.Is(err, identity.ErrIdentityConflict):
		return SkipIdentityConflict
	case errors.Is(err, identity.ErrProviderAlreadyLinked):
		return SkipProviderAlreadyLink
	default:
		return SkipStoreError
	}
}

// Map turns a row into a write target. class is a skip class (empty when the
// row is writable); notCarried is set when the user's provider identity is not
// copied (any provider outside the social set, whose issuer is fixed).
func Map(row Row) (target identity.BackfillTarget, class string, notCarried bool) {
	target = identity.BackfillTarget{ID: row.ID, Email: row.Email, Active: row.Active, Verified: row.Verified,
		Superuser: row.Superuser, TokenVersion: row.TokenVersion, LastLoginAt: row.LastLoginAt}
	if row.FullName != nil {
		target.DisplayName = *row.FullName
	}
	// A service-provider row never carries a password into the auth schema (identity.IsServiceProvider).
	if row.PasswordHash != nil && !identity.IsServiceProvider(row.AuthProvider) {
		if !isBcrypt(*row.PasswordHash) {
			return target, SkipUnknownHashFormat, false
		}
		target.PasswordHash = row.PasswordHash
	}
	key, class, notCarried := mapIdentity(row)
	target.Identity = key
	return target, class, notCarried
}

// mapIdentity is the identity half of Map: the social provider identity a row
// carries, a skip class when it is not valid, or notCarried for a provider
// outside the social set. It does not look at the password hash.
func mapIdentity(row Row) (key *identity.ExternalKey, class string, notCarried bool) {
	provider, subject := "", ""
	if row.AuthProvider != nil {
		provider = *row.AuthProvider
	}
	if row.AuthProviderID != nil {
		subject = *row.AuthProviderID
	}
	switch {
	case provider == "" || provider == "local":
	case row.SelfHostedGitLab && identity.Provider(provider) == identity.ProviderGitLab:
		notCarried = true
	case identity.Provider(provider).IsSocial():
		issuer, _ := identity.SocialIssuer(identity.Provider(provider))
		k := identity.ExternalKey{Issuer: issuer, Provider: identity.Provider(provider), Subject: subject}
		if k.Validate() != nil {
			return nil, SkipInvalidIdentity, false
		}
		key = &k
	case IsPlaceholder(row):
		notCarried = true
	default:
		notCarried = true
	}
	return key, "", notCarried
}

// IsPlaceholder is a non-interactive service placeholder row: the one definition the users-owned guard uses to
// leave it out of its identity count (identity.IsServicePlaceholder). It is still reported as not carried.
func IsPlaceholder(row Row) bool {
	return identity.IsServicePlaceholder(row.ID, row.AuthProvider, row.PasswordHash, row.AuthProviderID)
}

// Relinkable is an SSO account the owned store re-links at its first sign-in: the one definition the users-owned guard
// uses to leave it out of its identity count. An OIDC account is waived by identity.IsSSORelinkable; a bound SAML
// account is waived when its stored NameID parts key it under saml.SubjectFromStored, the runtime rule. It is still
// reported as not carried.
func Relinkable(row Row) bool {
	return identity.IsSSORelinkable(row.AuthProvider, row.AuthProviderID, row.SSOProviderID, row.SSOProviderProtocol) ||
		samlKeyable(row)
}

// SubjectUnverifiable is the sso_subject_unverifiable bucket (identity.IsSSOSubjectUnverifiable): a bound SAML account
// readiness does not waive because its NameID parts were never stored, or do not key (a transient NameID).
func SubjectUnverifiable(row Row) bool {
	return identity.IsSSOSubjectUnverifiable(row.AuthProvider, row.AuthProviderID, row.SSOProviderID, row.SSOProviderProtocol) &&
		!samlKeyable(row)
}

func samlKeyable(row Row) bool {
	if !identity.IsSSOSubjectUnverifiable(row.AuthProvider, row.AuthProviderID, row.SSOProviderID, row.SSOProviderProtocol) {
		return false
	}
	_, err := saml.SubjectFromStored(*row.AuthProviderID, row.SAMLNameIDFormat, row.SAMLSPNameQualifier)
	return err == nil
}

func isBcrypt(hash string) bool {
	for _, prefix := range []string{"$2a$", "$2b$", "$2y$"} {
		if strings.HasPrefix(hash, prefix) {
			return identity.ValidBcryptHash(hash)
		}
	}
	return false
}
