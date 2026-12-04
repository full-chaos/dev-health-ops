// Package ssodomainproof checks a DNS TXT proof of domain ownership (part of CHAOS-14499). It is
// dark: nothing calls it, and it makes no DNS lookup unless Check is called with a resolver. The
// record name and value come from the caller (Record), never from a default here: the
// user-facing copy is an open owner question. See docs/contribute/architecture/auth-control-plane-database.md (sso_domain_proofs).
package ssodomainproof

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"time"
)

const (
	// LookupTimeout bounds one DNS lookup.
	LookupTimeout = 5 * time.Second
	// MaxRecords is the number of TXT strings of one answer that are examined.
	MaxRecords = 16
	// MaxRecordBytes is the longest TXT string that is examined.
	MaxRecordBytes = 512

	maxDomainBytes = 253
	maxLabelBytes  = 63
)

// TXTResolver is the one DNS seam. Tests inject a fake.
type TXTResolver interface {
	LookupTXT(ctx context.Context, name string) ([]string, error)
}

// Record says where the proof is published and what it looks like. The caller chooses both.
type Record struct {
	NamePrefix  string // the lookup name is NamePrefix + "." + domain + "." (rooted)
	ValuePrefix string // a TXT value is ValuePrefix + token
}

// Outcome is the result class of one check.
type Outcome int

const (
	// Indeterminate: the lookup or the input failed. The caller keeps its old state.
	Indeterminate Outcome = iota
	Verified
	NotVerified
)

// Reason explains a NotVerified outcome.
type Reason string

const (
	ReasonNone     Reason = ""
	ReasonNoRecord Reason = "no_record"
	ReasonMismatch Reason = "mismatch"
	ReasonExpired  Reason = "expired"
	ReasonBadName  Reason = "bad_domain"
)

// Result of Check. Err is set when Outcome is Indeterminate.
type Result struct {
	Outcome Outcome
	Reason  Reason
	Err     error
}

var (
	hashShape   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	labelShape  = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)
	tldHasAlpha = regexp.MustCompile(`[a-z]`)

	// A name under one of these is not a public name.
	nonPublicSuffixes = []string{"local", "localhost", "localdomain", "internal", "intranet", "lan", "home", "corp", "arpa"}
)

// ProductionResolver is the net.Resolver adapter. It holds no state and resolves nothing until used.
type ProductionResolver struct{}

// NewProductionResolver returns the adapter.
func NewProductionResolver() *ProductionResolver { return &ProductionResolver{} }

// LookupTXT looks up name with the Go resolver.
func (*ProductionResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	return (&net.Resolver{PreferGo: true}).LookupTXT(ctx, name)
}

// Check looks up the proof of domain. tokenHash is the stored lowercase hex SHA-256 of the token; the
// token itself is never held. domain must already be in lower case, without a trailing dot.
func Check(ctx context.Context, res TXTResolver, rec Record, domain, tokenHash string, expiresAt, now time.Time) Result {
	return checkTimeout(ctx, res, rec, domain, tokenHash, expiresAt, now, LookupTimeout)
}

func checkTimeout(ctx context.Context, res TXTResolver, rec Record, domain, tokenHash string, expiresAt, now time.Time, timeout time.Duration) Result {
	if rec.NamePrefix == "" || rec.ValuePrefix == "" {
		return Result{Outcome: Indeterminate, Err: errors.New("ssodomainproof: record name and value prefix are required")}
	}
	if !hashShape.MatchString(tokenHash) {
		return Result{Outcome: Indeterminate, Err: errors.New("ssodomainproof: stored token hash is not lowercase hex SHA-256")}
	}
	if !now.Before(expiresAt) {
		return Result{Outcome: NotVerified, Reason: ReasonExpired}
	}
	if !publicName(domain) {
		return Result{Outcome: NotVerified, Reason: ReasonBadName}
	}

	lookupCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// The trailing dot roots the name: the resolver then tries no search-list suffix (k8s ndots:5).
	answers, err := res.LookupTXT(lookupCtx, rec.NamePrefix+"."+domain+".")
	if err != nil {
		var dnsErr *net.DNSError
		if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
			return Result{Outcome: NotVerified, Reason: ReasonNoRecord}
		}
		return Result{Outcome: Indeterminate, Err: fmt.Errorf("ssodomainproof: lookup: %w", err)}
	}
	if len(answers) == 0 {
		return Result{Outcome: NotVerified, Reason: ReasonNoRecord}
	}
	if len(answers) > MaxRecords {
		answers = answers[:MaxRecords]
	}
	want := []byte(tokenHash)
	for _, value := range answers {
		if len(value) > MaxRecordBytes || !strings.HasPrefix(value, rec.ValuePrefix) {
			continue
		}
		sum := sha256.Sum256([]byte(strings.TrimPrefix(value, rec.ValuePrefix)))
		got := []byte(hex.EncodeToString(sum[:]))
		if subtle.ConstantTimeCompare(got, want) == 1 {
			return Result{Outcome: Verified}
		}
	}
	return Result{Outcome: NotVerified, Reason: ReasonMismatch}
}

// publicName reports whether domain is a syntactically public DNS name: lower-case LDH labels, at least
// two of them, a top label with a letter (so no IP literal), and not under a local-use suffix.
func publicName(domain string) bool {
	if domain == "" || len(domain) > maxDomainBytes {
		return false
	}
	labels := strings.Split(domain, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if len(label) > maxLabelBytes || !labelShape.MatchString(label) {
			return false
		}
	}
	top := labels[len(labels)-1]
	if !tldHasAlpha.MatchString(top) {
		return false
	}
	for _, suffix := range nonPublicSuffixes {
		if domain == suffix || strings.HasSuffix(domain, "."+suffix) {
			return false
		}
	}
	return true
}
