package ssodomainproof

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"time"
)

// The record an administrator publishes (owner default recorded on CHAOS-14894): the TXT name is
// RecordNamePrefix + "." + domain and its value RecordValuePrefix + token. The underscore label never names a host, and
// the value prefix lets the record sit beside other TXT values (SPF and the like).
const (
	RecordNamePrefix  = "_devhealth-sso"
	RecordValuePrefix = "devhealth-sso="
)

// DefaultRecord is the record Check looks for.
var DefaultRecord = Record{NamePrefix: RecordNamePrefix, ValuePrefix: RecordValuePrefix}

// A pending token lapses unseen after PendingWindow; a verified proof counts for VerifiedValidity from its last
// successful check, and a check that finds the record gone lapses it at once.
const (
	PendingWindow    = 7 * 24 * time.Hour
	VerifiedValidity = 365 * 24 * time.Hour
)

const tokenBytes = 32

// RecordName is the TXT name of domain's proof, as an administrator writes it (not rooted).
func RecordName(domain string) string { return RecordNamePrefix + "." + domain }

// RecordValue is the TXT value of token.
func RecordValue(token string) string { return RecordValuePrefix + token }

// NewToken is a stub of the red commit: it makes no token.
func NewToken(random io.Reader) (token, hash string, err error) {
	return "", "", errors.New("ssodomainproof: not implemented")
}

// HashToken is the stored digest of token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
