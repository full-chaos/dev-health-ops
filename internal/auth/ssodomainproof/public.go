package ssodomainproof

import (
	"regexp"
	"strings"
)

var (
	labelShape  = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)
	tldHasAlpha = regexp.MustCompile(`[a-z]`)

	// A name under one of these is not a public name.
	nonPublicSuffixes = []string{"local", "localhost", "localdomain", "internal", "intranet", "lan", "home", "corp", "arpa"}
)

// PublicName reports whether domain is a syntactically public DNS name: lower-case LDH labels, at least two of them, a
// top label with a letter (so no IP literal), and not under a local-use suffix. The write route and Check share it, so
// a name Check refuses is never stored.
func PublicName(domain string) bool {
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

// NormalizeDomain is the stored form of a domain an administrator names: surrounding space and one trailing dot cut,
// ASCII lower-cased. A name with a non-ASCII byte (an IDN comes as its A-label) or one PublicName refuses is refused.
func NormalizeDomain(raw string) (string, bool) {
	domain := strings.TrimSuffix(strings.TrimSpace(raw), ".")
	for i := 0; i < len(domain); i++ {
		if domain[i] >= 0x80 {
			return "", false
		}
	}
	domain = strings.ToLower(domain)
	if !PublicName(domain) {
		return "", false
	}
	return domain, true
}
