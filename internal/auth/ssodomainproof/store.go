package ssodomainproof

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// The states of a proof (the table's CHECK).
const (
	StatePending  = "pending"
	StateVerified = "verified"
)

// The audit event types of the store's writes.
const (
	EventIssued   = "auth.sso_domain_proof.issued"
	EventChecked  = "auth.sso_domain_proof.checked"
	EventVerified = "auth.sso_domain_proof.verified"
	EventLapsed   = "auth.sso_domain_proof.lapsed"
	EventDeleted  = "auth.sso_domain_proof.deleted"
)

// verifiedDomainKey is migration 0061's unique partial index: at most one verified proof per domain, over every
// organization.
const verifiedDomainKey = "sso_domain_proofs_verified_domain_key"

var (
	// ErrNotFound is a domain with no proof in the organization (a proof of another organization is the same).
	ErrNotFound = errors.New("ssodomainproof: no proof for the domain in the organization")
	// ErrAlreadyVerified is an issue for a domain whose proof in the organization is verified and current.
	ErrAlreadyVerified = errors.New("ssodomainproof: the domain is verified and current in the organization")
	// ErrClaimed is a check that would verify a domain another organization holds a verified proof for.
	ErrClaimed = errors.New("ssodomainproof: another organization holds a verified proof for the domain")
	// ErrChanged is a write that lost a race: the proof changed between its read and its write.
	ErrChanged = errors.New("ssodomainproof: the proof changed while it was written")
	// ErrStore is a store fault.
	ErrStore = errors.New("ssodomainproof: store fault")
)

// Proof is one auth.sso_domain_proofs row. The token is never held, only its digest.
type Proof struct {
	ID, OrganizationID              uuid.UUID
	Domain, TokenHash, State        string
	CheckedAt, VerifiedAt           *time.Time
	ExpiresAt, CreatedAt, UpdatedAt time.Time
}

// Current reports whether the proof counts at now: verified and not lapsed.
func (p Proof) Current(now time.Time) bool {
	return p.State == StateVerified && now.Before(p.ExpiresAt)
}

// Actor names who a write acts for and the credential it came with; the audit row carries both.
type Actor struct {
	PrincipalID *uuid.UUID
	RequestID   *string
	Caller      audit.Caller
}

// Store reads and writes auth.sso_domain_proofs. Every write is one audit.Commit (the table's commit guard) with its own
// audit row and no outbox event. Every read and write is keyed by the organization, so a proof of another organization
// reads as no proof.
type Store struct {
	Pool   *pgxpool.Pool
	Schema authschema.ValidatedIdentifier
	Now    func() time.Time
}

func (s Store) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

const columns = `id::text, organization_id::text, domain, token_hash, state, checked_at, verified_at, expires_at, created_at, updated_at`

func scan(row pgx.Row) (Proof, error) {
	var p Proof
	var id, org string
	if err := row.Scan(&id, &org, &p.Domain, &p.TokenHash, &p.State, &p.CheckedAt, &p.VerifiedAt, &p.ExpiresAt, &p.CreatedAt, &p.UpdatedAt); err != nil {
		return Proof{}, err
	}
	var err1, err2 error
	p.ID, err1 = uuid.Parse(id)
	p.OrganizationID, err2 = uuid.Parse(org)
	return p, errors.Join(err1, err2)
}

func fault(err error) error {
	switch {
	case err == nil, errors.Is(err, ErrNotFound), errors.Is(err, ErrAlreadyVerified), errors.Is(err, ErrClaimed), errors.Is(err, ErrChanged):
		return err
	}
	return fmt.Errorf("%w: %w", ErrStore, err)
}

func claimed(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == verifiedDomainKey
}

func (s Store) auditEvent(eventType string, org, id uuid.UUID, a Actor) audit.AuditEvent {
	attributes := map[string]any{"target_id": id.String()}
	a.Caller.Annotate(attributes)
	orgID := org.String()
	event := audit.AuditEvent{EventType: eventType, Outcome: audit.OutcomeAllowed, OrganizationID: &orgID, Attributes: attributes, RequestID: a.RequestID}
	if a.PrincipalID != nil {
		actor := a.PrincipalID.String()
		event.ActorPrincipalID = &actor
	}
	return event
}

var refusals = []error{ErrNotFound, ErrAlreadyVerified, ErrClaimed, ErrChanged}

// Get is the organization's proof for domain.
func (s Store) Get(ctx context.Context, org uuid.UUID, domain string) (Proof, error) {
	q := authschema.Quote(s.Schema)
	p, err := scan(s.Pool.QueryRow(ctx, `SELECT `+columns+` FROM `+q+`.sso_domain_proofs WHERE organization_id = $1 AND domain = $2`, org, domain))
	if errors.Is(err, pgx.ErrNoRows) {
		return Proof{}, ErrNotFound
	}
	return p, fault(err)
}

// List is the organization's proofs by domain, and their total.
func (s Store) List(ctx context.Context, org uuid.UUID, limit, offset int64) ([]Proof, int64, error) {
	q := authschema.Quote(s.Schema)
	var total int64
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM `+q+`.sso_domain_proofs WHERE organization_id = $1`, org).Scan(&total); err != nil {
		return nil, 0, fault(err)
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+columns+` FROM `+q+`.sso_domain_proofs WHERE organization_id = $1 ORDER BY domain LIMIT $2 OFFSET $3`, org, limit, offset)
	if err != nil {
		return nil, 0, fault(err)
	}
	defer rows.Close()
	proofs := []Proof{}
	for rows.Next() {
		p, err := scan(rows)
		if err != nil {
			return nil, 0, fault(err)
		}
		proofs = append(proofs, p)
	}
	return proofs, total, fault(rows.Err())
}

// Issue starts a proof for domain with a new token digest: a new pending row, or the organization's row made pending
// again with the new digest and a new pending window. A verified, current proof is not replaced (ErrAlreadyVerified):
// its owner deletes it first.
func (s Store) Issue(ctx context.Context, org uuid.UUID, domain, tokenHash string, a Actor) (Proof, error) {
	now := s.now()
	expires := now.Add(PendingWindow)
	existing, err := s.Get(ctx, org, domain)
	switch {
	case errors.Is(err, ErrNotFound):
		return s.insert(ctx, org, domain, tokenHash, now, expires, a)
	case err != nil:
		return Proof{}, err
	case existing.Current(now):
		return Proof{}, ErrAlreadyVerified
	}
	q := authschema.Quote(s.Schema)
	var out Proof
	err = audit.Commit(ctx, s.Pool, s.Schema, audit.Mutation{
		Audit: s.auditEvent(EventIssued, org, existing.ID, a),
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			p, err := scan(tx.QueryRow(ctx, `UPDATE `+q+`.sso_domain_proofs
	SET token_hash = $3, state = 'pending', checked_at = NULL, verified_at = NULL, expires_at = $4, updated_at = $5
	WHERE id = $1 AND organization_id = $2 AND NOT (state = 'verified' AND expires_at > $5)
	RETURNING `+columns, existing.ID, org, tokenHash, expires, now))
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrChanged
			}
			out = p
			return err
		},
		OffStream: audit.OffStreamSSODomainProof,
		Refusals:  refusals,
	})
	return out, fault(err)
}

func (s Store) insert(ctx context.Context, org uuid.UUID, domain, tokenHash string, now, expires time.Time, a Actor) (Proof, error) {
	q := authschema.Quote(s.Schema)
	id := uuid.New()
	var out Proof
	err := audit.Commit(ctx, s.Pool, s.Schema, audit.Mutation{
		Audit: s.auditEvent(EventIssued, org, id, a),
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			p, err := scan(tx.QueryRow(ctx, `INSERT INTO `+q+`.sso_domain_proofs
	(id, organization_id, domain, token_hash, state, expires_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, 'pending', $5, $6, $6)
ON CONFLICT (organization_id, domain) DO NOTHING
RETURNING `+columns, id, org, domain, tokenHash, expires, now))
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrChanged
			}
			out = p
			return err
		},
		OffStream: audit.OffStreamSSODomainProof,
		Refusals:  refusals,
	})
	return out, fault(err)
}

// RecordCheck writes the result of a completed check of p (Verified or NotVerified; an Indeterminate result is never
// written). Verified first lapses any other organization's expired verified claim of the domain, then makes the proof
// verified for VerifiedValidity; NotVerified moves only checked_at of a pending proof and lapses a verified one back to
// pending with a new pending window. The write holds only while the row still has p's digest and state (else
// ErrChanged). A verify of a domain another organization holds verified and current is ErrClaimed.
func (s Store) RecordCheck(ctx context.Context, org uuid.UUID, p Proof, res Result, a Actor) (Proof, error) {
	now := s.now()
	event, state, verifiedAt, expires := EventChecked, p.State, p.VerifiedAt, p.ExpiresAt
	switch {
	case res.Outcome == Verified:
		event, state, verifiedAt, expires = EventVerified, StateVerified, &now, now.Add(VerifiedValidity)
	case res.Outcome == NotVerified && p.State == StateVerified:
		event, state, verifiedAt, expires = EventLapsed, StatePending, nil, now.Add(PendingWindow)
	case res.Outcome != NotVerified:
		return Proof{}, fmt.Errorf("%w: an indeterminate check is not recorded", ErrStore)
	}
	q := authschema.Quote(s.Schema)
	var out Proof
	err := audit.Commit(ctx, s.Pool, s.Schema, audit.Mutation{
		Audit: s.auditEvent(event, org, p.ID, a),
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			if res.Outcome == Verified {
				if err := s.lapseExpiredClaims(ctx, tx, org, p.Domain, now, a); err != nil {
					return err
				}
			}
			row, err := scan(tx.QueryRow(ctx, `UPDATE `+q+`.sso_domain_proofs
	SET state = $5, verified_at = $6, checked_at = $7, expires_at = $8, updated_at = $7
	WHERE id = $1 AND organization_id = $2 AND token_hash = $3 AND state = $4
	RETURNING `+columns, p.ID, org, p.TokenHash, p.State, state, verifiedAt, now, expires))
			switch {
			case claimed(err):
				return ErrClaimed
			case errors.Is(err, pgx.ErrNoRows):
				return ErrChanged
			}
			out = row
			return err
		},
		OffStream: audit.OffStreamSSODomainProof,
		Refusals:  refusals,
	})
	return out, fault(err)
}

// lapseExpiredClaims moves every other organization's verified proof of domain whose validity has ended back to pending,
// each with its own lapsed audit row (organization = the claim's), in the verify's transaction: an expired claim no
// longer holds the domain (migration 0061's index sees only verified rows).
func (s Store) lapseExpiredClaims(ctx context.Context, tx audit.TxOps, org uuid.UUID, domain string, now time.Time, a Actor) error {
	q := authschema.Quote(s.Schema)
	rows, err := tx.Query(ctx, `UPDATE `+q+`.sso_domain_proofs
	SET state = 'pending', verified_at = NULL, expires_at = $4, updated_at = $3
	WHERE domain = $1 AND organization_id <> $2 AND state = 'verified' AND expires_at <= $3
	RETURNING id::text, organization_id::text`, domain, org, now, now.Add(PendingWindow))
	if err != nil {
		return err
	}
	var events []audit.AuditEvent
	for rows.Next() {
		var id, owner string
		if err := rows.Scan(&id, &owner); err != nil {
			rows.Close()
			return err
		}
		claimID, err1 := uuid.Parse(id)
		claimOrg, err2 := uuid.Parse(owner)
		if err := errors.Join(err1, err2); err != nil {
			rows.Close()
			return err
		}
		events = append(events, s.auditEvent(EventLapsed, claimOrg, claimID, a))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(events) == 0 {
		return nil
	}
	return tx.AddAudit(events...)
}

// Delete removes the organization's proof for domain.
func (s Store) Delete(ctx context.Context, org uuid.UUID, domain string, a Actor) error {
	existing, err := s.Get(ctx, org, domain)
	if err != nil {
		return err
	}
	q := authschema.Quote(s.Schema)
	err = audit.Commit(ctx, s.Pool, s.Schema, audit.Mutation{
		Audit: s.auditEvent(EventDeleted, org, existing.ID, a),
		Apply: func(ctx context.Context, tx audit.TxOps) error {
			tag, err := tx.Exec(ctx, `DELETE FROM `+q+`.sso_domain_proofs WHERE id = $1 AND organization_id = $2`, existing.ID, org)
			if err == nil && tag.RowsAffected() == 0 {
				return ErrNotFound
			}
			return err
		},
		OffStream: audit.OffStreamSSODomainProof,
		Refusals:  refusals,
	})
	return fault(err)
}
