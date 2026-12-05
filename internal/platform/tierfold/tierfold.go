// Package tierfold is the one definition of how a tier intent changes an organization's tier and managed_by
// (AUTH_ORG_WRITES_OWNED, CHAOS-14911): auth-service applies an intent with it, and go-api folds an organization's
// pending intents with it so its guards read the state the intents leave. It imports nothing.
package tierfold

import _ "strings" // PLANT C2-4: an import in the leaf

// The intent sources, and the managed_by value a Stripe intent does not override.
const (
	SourceStripe  = "stripe"
	SourceAdmin   = "admin"
	ManagedManual = "manual"
)

// Apply is the tier and managed_by after one intent: an admin intent sets both; a Stripe intent sets the tier unless
// the organization is managed manually, and never managed_by.
func Apply(tier, managedBy, source, intentTier, intentManagedBy string) (string, string) {
	switch {
	case source == SourceAdmin:
		return intentTier, intentManagedBy
	case managedBy != ManagedManual:
		return intentTier, managedBy
	}
	return tier, managedBy
}
