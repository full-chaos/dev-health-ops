package licensing

// CHAOS-14804 (parent CHAOS-12292): ask_dev replaces the retired agent_context_runtime feature. Every path that stores a
// grant under a caller's feature key (the Stripe sync of bundle features, a new bundle, an override grant by key) stores
// ask_dev when it is given the retired key, so a grant written after the grant copy cannot bring the retired key back.
const (
	retiredACRFeatureKey = "agent_context_runtime"
	askDevFeatureKey     = "ask_dev"
)

// CanonicalFeatureKey is the key a grant is stored under: ask_dev for the retired agent_context_runtime, every other key
// as given.
func CanonicalFeatureKey(key string) string {
	if key == retiredACRFeatureKey {
		return askDevFeatureKey
	}
	return key
}

// IsRetiredFeatureKey reports whether key is the retired agent_context_runtime
// feature: no answer serves a decision for it (CHAOS-14806), though its stored
// rows and license JSON keys stay until the delete migration.
func IsRetiredFeatureKey(key string) bool {
	return key == retiredACRFeatureKey
}

// CanonicalFeatureKeys maps every key of keys through CanonicalFeatureKey, in order. A key list that holds no retired
// key comes back as the same slice.
func CanonicalFeatureKeys(keys []string) []string {
	for i, key := range keys {
		if CanonicalFeatureKey(key) == key {
			continue
		}
		mapped := make([]string, len(keys))
		copy(mapped, keys[:i])
		for j := i; j < len(keys); j++ {
			mapped[j] = CanonicalFeatureKey(keys[j])
		}
		return mapped
	}
	return keys
}
