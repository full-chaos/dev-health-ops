package logging

import (
	"errors"
	"sync"
	"sync/atomic"
)

// ErrNoDrawKept is the answer of DrawKept when every draw would be changed by the redactor.
var ErrNoDrawKept = errors.New("logging: no drawn id survives log redaction")

// DrawKept calls mint, at most draws times, until RedactKeyedText keeps the id whole under key: a random id can look
// like a credential, and a redacted id in a log line names nothing.
func DrawKept(key string, draws int, mint func() (string, error)) (string, error) {
	for range draws {
		id, err := mint()
		if err != nil {
			return "", err
		}
		if RedactKeyedText(key, id) == id {
			return id, nil
		}
	}
	return "", ErrNoDrawKept
}

// RedactKeyedText is the redaction of one flat text attribute: a protected key hides the whole value, any other value
// goes through RedactText and is bounded. The log handler (attrRedactor.replace) and the span exporter's scrub both
// call it, so a rule exists once.
func RedactKeyedText(key, value string) (result string) {
	defer func() {
		if recover() != nil {
			result = redactionFailed
		}
	}()
	if protectedKeyCached(key) {
		return redacted
	}
	return bound(RedactText(value))
}

// KeyProtected reports whether key names a protected value (ProtectedKey, with the handler's per-key verdict cache).
func KeyProtected(key string) bool { return protectedKeyCached(key) }

// RedactedKeyName replaces an attribute key whose text the redactor would change (a credential or user data built into
// the key). Its value is hidden. Any number of such keys at one level collapse to one entry, so the set of keys that
// reach a log line or a span stays bounded.
const RedactedKeyName = "redacted.key"

// RedactedGroupName names a group whose name would be RedactedKeyName while a leaf placeholder holds that name at the
// same level. Reserved like RedactedKeyName.
const RedactedGroupName = "redacted.group"

var (
	cleanKeys     sync.Map
	cleanKeyCount atomic.Int64
)

const maxCleanKeys = 4096

// KeyClean reports whether the redactor leaves key text unchanged. The placeholder name itself is reserved and never clean,
// so a user key with that name cannot be told apart from, or overwrite, a placeholder. A verdict is remembered per distinct clean key (bounded);
// a key that changed is never stored, so a stream of credential keys cannot grow the cache.
func KeyClean(key string) bool {
	if key == "" {
		return true
	}
	if key == RedactedKeyName || key == RedactedGroupName {
		return false
	}
	if _, ok := cleanKeys.Load(key); ok {
		return true
	}
	if RedactText(key) != key {
		return false
	}
	if cleanKeyCount.Add(1) > maxCleanKeys {
		cleanKeyCount.Add(-1)
	} else if _, loaded := cleanKeys.LoadOrStore(key, struct{}{}); loaded {
		cleanKeyCount.Add(-1)
	}
	return true
}
