package ssodomainproof

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// Red commit: the store's shape only; every method refuses.

const (
	StatePending  = "pending"
	StateVerified = "verified"
)

const (
	EventIssued   = "auth.sso_domain_proof.issued"
	EventChecked  = "auth.sso_domain_proof.checked"
	EventVerified = "auth.sso_domain_proof.verified"
	EventLapsed   = "auth.sso_domain_proof.lapsed"
	EventDeleted  = "auth.sso_domain_proof.deleted"
)

var (
	ErrNotFound        = errors.New("ssodomainproof: no proof for the domain in the organization")
	ErrAlreadyVerified = errors.New("ssodomainproof: the domain is verified and current in the organization")
	ErrClaimed         = errors.New("ssodomainproof: another organization holds a verified proof for the domain")
	ErrChanged         = errors.New("ssodomainproof: the proof changed while it was written")
	ErrStore           = errors.New("ssodomainproof: store fault")
)

type Proof struct {
	ID, OrganizationID              uuid.UUID
	Domain, TokenHash, State        string
	CheckedAt, VerifiedAt           *time.Time
	ExpiresAt, CreatedAt, UpdatedAt time.Time
}

func (p Proof) Current(now time.Time) bool { return false }

type Actor struct {
	PrincipalID *uuid.UUID
	RequestID   *string
	Caller      audit.Caller
}

type Store struct {
	Pool   *pgxpool.Pool
	Schema authschema.ValidatedIdentifier
	Now    func() time.Time
}

func fault(err error) error { return err }

func (s Store) auditEvent(eventType string, org, id uuid.UUID, a Actor) audit.AuditEvent {
	return audit.AuditEvent{EventType: eventType}
}

func (s Store) Get(ctx context.Context, org uuid.UUID, domain string) (Proof, error) {
	return Proof{}, ErrStore
}

func (s Store) List(ctx context.Context, org uuid.UUID, limit, offset int64) ([]Proof, int64, error) {
	return nil, 0, ErrStore
}

func (s Store) Issue(ctx context.Context, org uuid.UUID, domain, tokenHash string, a Actor) (Proof, error) {
	return Proof{}, ErrStore
}

func (s Store) RecordCheck(ctx context.Context, org uuid.UUID, p Proof, res Result, a Actor) (Proof, error) {
	return Proof{}, ErrStore
}

func (s Store) Delete(ctx context.Context, org uuid.UUID, domain string, a Actor) error {
	return ErrStore
}
