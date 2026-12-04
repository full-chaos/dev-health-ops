package authapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/hkdf"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/auth/clientaddr"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// The limited routes' fixed-window limits. Every id carries the auth_svc_
// prefix: the shared store's ACL login for this service is limited to
// "dho:rl:auth_svc_*" keys and never reaches go-api's counters, so a request
// that passes go-api's limiter and then this one is counted once in each.
var (
	loginIPLimit      = httpapi.Limit{ID: "auth_svc_login_ip", Count: 20, Window: 15 * time.Minute}
	loginAccountLimit = httpapi.Limit{ID: "auth_svc_login_ip_account", Count: 10, Window: 15 * time.Minute}
	verifyLimit       = httpapi.Limit{ID: "auth_svc_verify", Count: 10, Window: time.Hour}
	resendLimit       = httpapi.Limit{ID: "auth_svc_resend_verification", Count: 3, Window: time.Hour}
	forgotLimit       = httpapi.Limit{ID: "auth_svc_forgot_password", Count: 3, Window: time.Hour}
	// resendIPLimit and forgotIPLimit cap the mail one client address can
	// start across ALL addresses it names (go-api has only the per-account
	// budget above, so one address can spray mail at many mailboxes). 20 an
	// hour: an account asks for 3, a shared address (an office, a household)
	// rarely needs more than a handful of recoveries in an hour, and the cap
	// bounds the spray at 20 mails an hour per address.
	resendIPLimit       = httpapi.Limit{ID: "auth_svc_resend_verification_ip", Count: 20, Window: time.Hour}
	forgotIPLimit       = httpapi.Limit{ID: "auth_svc_forgot_password_ip", Count: 20, Window: time.Hour}
	resetIPLimit        = httpapi.Limit{ID: "auth_svc_reset_ip", Count: 20, Window: time.Hour}
	resetTokenLimit     = httpapi.Limit{ID: "auth_svc_reset_ip_token", Count: 5, Window: time.Hour}
	changePasswordLimit = httpapi.Limit{ID: "auth_svc_change_password", Count: 5, Window: time.Hour}
	socialLinkLimit     = httpapi.Limit{ID: "auth_svc_social_link_ip_principal", Count: 10, Window: time.Hour}
	// refreshLimit and refreshAddrLimit are go-api's auth_refresh and auth_refresh_addr budgets for the compatibility
	// refresh route: 10 per 15 minutes per refresh credential, 100 per 15 minutes per client address (CHAOS-8441).
	refreshLimit     = httpapi.Limit{ID: "auth_svc_refresh", Count: 10, Window: 15 * time.Minute}
	refreshAddrLimit = httpapi.Limit{ID: "auth_svc_refresh_addr", Count: 100, Window: 15 * time.Minute}
	// The OAuth authorize budgets (D0 section 4). go-api's aggregate charges the per
	// address budgets outside body processing; these need the parsed request.
	oauthClientLimit    = httpapi.Limit{ID: "auth_svc_oauth_authorize_client", Count: 60, Window: time.Minute}
	oauthPrincipalLimit = httpapi.Limit{ID: "auth_svc_oauth_authorize_principal", Count: 20, Window: time.Minute}
)

// rateLimitKeyInfo is the HKDF info of the key that digests identifiers in the
// counter keys. The derived key is used nowhere else and never leaves this
// package: not logged, not exported, not part of any value.
const rateLimitKeyInfo = "dev-health/auth-service/ratelimit-key/v1"

// minRateLimitSecretBytes is authconfig's floor for AUTH_RATE_LIMIT_KEY.
const minRateLimitSecretBytes = 32

// Limits is what a limited route counts with: the shared counter store and the
// key that digests an e-mail, a link secret or a principal id before it is
// part of a counter key. The key is HKDF-SHA256 of the secret NewLimits is
// given (NewSessionLimits: AUTH_RATE_LIMIT_KEY, else AUTH_SESSION_SUCCESSOR_KEY);
// rotating that secret resets the buckets.
type Limits struct {
	store httpapi.CounterStore
	key   []byte
}

// NewLimits returns the limits over store, keyed from secret. A nil store or a
// secret under authconfig's 32-byte floor is refused.
func NewLimits(store httpapi.CounterStore, secret string) (*Limits, error) {
	if store == nil {
		return nil, errors.New("authapi: the limits need a counter store")
	}
	if len(secret) < minRateLimitSecretBytes {
		return nil, errors.New("authapi: the limits need a key of at least 32 bytes")
	}
	key := make([]byte, sha256.Size)
	if _, err := io.ReadFull(hkdf.New(sha256.New, []byte(secret), nil, []byte(rateLimitKeyInfo)), key); err != nil {
		return nil, err
	}
	return &Limits{store: store, key: key}, nil
}

// NewSessionLimits returns the limits over store keyed from rateKey
// (AUTH_RATE_LIMIT_KEY) or, when it is empty, from successorKey
// (AUTH_SESSION_SUCCESSOR_KEY). Either way the key is the HKDF subkey under
// rateLimitKeyInfo, never the secret itself, and the successor key's own use
// (session.successorLabel) is a different derivation.
func NewSessionLimits(store httpapi.CounterStore, rateKey, successorKey string) (*Limits, error) {
	if rateKey != "" {
		return NewLimits(store, rateKey)
	}
	return NewLimits(store, successorKey)
}

// LimitIDs are the ids of every limiter the service counts, in the table's
// order: the label values of dev_health_api_rate_limit_store_errors_total, which
// the alert rules select by their auth_svc_ prefix.
func LimitIDs() []string {
	limits := []httpapi.Limit{
		loginIPLimit, loginAccountLimit, verifyLimit, resendLimit, resendIPLimit, forgotLimit, forgotIPLimit,
		resetIPLimit, resetTokenLimit, changePasswordLimit, socialLinkLimit, refreshLimit, refreshAddrLimit, registerIPLimit, validateLimit,
		switchOrgLimit, ssoDomainVerifyLimit,
	}
	ids := make([]string, len(limits))
	for i, limit := range limits {
		ids[i] = limit.ID
	}
	return ids
}

// errNoLimits refuses a limited route built without limits: an in-process
// counter is per replica and so no limit at all.
var errNoLimits = errors.New("authapi: a limited route needs the shared limits (a counter store and the session signing secret)")

// digest is HMAC-SHA256 of value under the derived key, in a domain of its own
// (an e-mail and a link secret never collide), cut to 128 bits, in hex.
func (l *Limits) digest(domain, value string) string {
	mac := hmac.New(sha256.New, l.key)
	mac.Write([]byte(domain))
	mac.Write([]byte{0})
	mac.Write([]byte(value))
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

// limiter is the limiter of limit over the store, with its store-error series
// declared at zero.
func (l *Limits) limiter(limit httpapi.Limit) *httpapi.KeyedLimiter {
	limiter := httpapi.NewKeyedLimiter(l.store, limit)
	limiter.Declare()
	return limiter
}

// charge is one hit on one limiter under one caller key.
type charge struct {
	limiter *httpapi.KeyedLimiter
	key     string
}

// scopeCodes is the closed set of counter scopes admit accepts, each with the
// neutral code the store keys on. A route outside it is refused, never counted.
var scopeCodes = map[string]string{
	PatternCompatLogin:     "s01",
	PatternCompatRefresh:   "s04",
	PatternCompatValidate:  "s07",
	PatternCompatSwitchOrg: "s08",
	PatternResetPassword:   "s02",
	socialLinkRoute:        "s03",
	oauthAuthorizeScope:    "s05",
	oauthDecideScope:       "s06",
	PatternSSODomainVerify: "s09",
}

// admit counts each charge in order and reports whether the request may go
// on. The first refusal answers 429 and stops (the later limiters do not
// count it); a store error stops, never a pass: a dependency failure (see
// httpapi.DependencyFailure) answers 503, any other error the generic 500.
// The refusal names no limit and no key. route is the fixed route name the
// counter is scoped to, never the request path, so a path parameter cannot
// multiply the budget.
func admit(w http.ResponseWriter, r *http.Request, write httpapi.ErrorWriter, route string, charges ...charge) bool {
	scope, known := scopeCodes[route]
	if !known {
		write(w, r, httpapi.CodeInternal)
		return false
	}
	for _, c := range charges {
		allowed, err := c.limiter.AllowCounted(r.Context(), c.key, scope)
		if err != nil {
			if httpapi.DependencyFailure(err) {
				write(w, r, httpapi.CodeUnavailable)
			} else {
				write(w, r, httpapi.CodeInternal)
			}
			return false
		}
		if !allowed {
			write(w, r, httpapi.CodeRateLimited)
			return false
		}
	}
	return true
}

// refundFunc gives back the charges one request took, at most once.
type refundFunc func(ctx context.Context)

// refundTimeout bounds the refund calls of one request: they run on a context
// the client cannot cancel, so a stuck store must not hold the answer.
const refundTimeout = time.Second

// admitRefundable is admit for a route that gives its charges back when it
// fails before the work the limit guards (CHAOS-12737). It counts as admit does;
// the refund it returns lowers each counter it raised by one, once, and
// never touches a hit that was refused. A store that cannot refund, or a
// refund that fails, keeps the charge (the strict side) and logs one WARN line
// naming the limit and the error class, never a key, an address or an e-mail.
// A store error on a later charge refunds the earlier ones before the answer.
func admitRefundable(w http.ResponseWriter, r *http.Request, write httpapi.ErrorWriter, route string, logger *slog.Logger, charges ...charge) (refundFunc, bool) {
	scope, known := scopeCodes[route]
	if !known {
		write(w, r, httpapi.CodeInternal)
		return nil, false
	}
	var taken []charge
	var once sync.Once
	refund := func(ctx context.Context) {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), refundTimeout)
			defer cancel()
			for _, c := range taken {
				if err := c.limiter.Refund(ctx, c.key, scope); err != nil {
					logger.WarnContext(ctx, "login limiter refund failed; the charge stays",
						slog.String("limit", c.limiter.ID()), logging.ErrorAttr(err))
				}
			}
		})
	}
	for _, c := range charges {
		allowed, err := c.limiter.AllowCounted(r.Context(), c.key, scope)
		if err != nil {
			refund(r.Context())
			if httpapi.DependencyFailure(err) {
				write(w, r, httpapi.CodeUnavailable)
			} else {
				write(w, r, httpapi.CodeInternal)
			}
			return nil, false
		}
		if !allowed {
			write(w, r, httpapi.CodeRateLimited)
			return nil, false
		}
		taken = append(taken, c)
	}
	return refund, true
}

// goAPIRefusal is the refusal of a route go-api also serves (/api/v1/auth/*):
// go-api's own bytes, apiservice.WriteError's, so a client cannot tell which
// plane answered. A rate limit is 429 {"detail":{"message":"Rate limit
// exceeded. Please try again later."}} with no Retry-After; a store error is
// the unhandled-error 500 {"detail":"Internal Server Error"} carrying the
// unhandled-error marker, or, for a dependency failure, the 503 of
// unavailableCompat, which carries Retry-After: 1. The /v1 routes answer the service's own envelope
// (httpapi.WriteError) instead.
func goAPIRefusal(w http.ResponseWriter, _ *http.Request, code httpapi.Code) {
	status, body := http.StatusInternalServerError, `{"detail":"Internal Server Error"}`
	switch code {
	case httpapi.CodeRateLimited:
		status, body = http.StatusTooManyRequests, `{"detail":{"message":"Rate limit exceeded. Please try again later."}}`
	case httpapi.CodeUnavailable:
		status, body = http.StatusServiceUnavailable, `{"detail":{"message":"`+textAuthUnavailable+`"}}`
		w.Header().Set("Retry-After", "1")
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	if status == http.StatusInternalServerError {
		w.Header().Set(policy.UnhandledErrorHeader, "1")
	}
	w.WriteHeader(status)
	// A fixed body with a declared Content-Type (the api adds nosniff); it holds no
	// request data, so there is nothing for an HTML escape to protect (go-api's
	// writeFixedBody does the same).
	_, _ = io.Copy(w, strings.NewReader(body))
}

// refreshLimitRefusal is goAPIRefusal with Retry-After on a 429: the longer window of the two refresh limits, in
// seconds, an upper bound (a counter expires at most one window after its first hit). The body is unchanged.
func refreshLimitRefusal(w http.ResponseWriter, r *http.Request, code httpapi.Code) {
	if code == httpapi.CodeRateLimited {
		window := max(refreshLimit.Window, refreshAddrLimit.Window)
		w.Header().Set("Retry-After", strconv.Itoa(int(window/time.Second)))
	}
	goAPIRefusal(w, r, code)
}

// refreshKey is the refresh credential's digest: only the exact credential selects its bucket.
func (l *Limits) refreshKey(token string) string { return l.digest("refresh-credential", token) }

// clientKey is the caller address the limits key on (clientaddr resolves it:
// the socket peer, or the right-most untrusted X-Forwarded-For hop a trusted proxy sent).
//
// An IPv6 client is keyed by its /64: a host holds a whole /64 and can rotate
// through it, so the address alone would hand it a fresh bucket per request.
func clientKey(r *http.Request) string {
	text := clientaddr.Text(r.Context())
	if text == nil || *text == "" {
		return "unknown"
	}
	addr, err := netip.ParseAddr(*text)
	if err != nil || !addr.Is6() || addr.Is4In6() {
		return *text
	}
	prefix, err := addr.Prefix(64)
	if err != nil {
		return *text
	}
	return prefix.String()
}

// accountKey is the client address and the digest of the normalized e-mail,
// "unknown" without one.
func (l *Limits) accountKey(r *http.Request, email string) string {
	account := "unknown"
	// The address is normalized as the flows normalize it (NFC local part,
	// lower-cased domain, display-name form reduced, Python lower and strip),
	// so every spelling of one mailbox lands in one bucket.
	normalized, err := identity.NormalizeEmail(email)
	if err != nil {
		normalized = pythonparity.Lower(pythonparity.Strip(email))
	}
	if normalized != "" {
		account = l.digest("email", normalized)
	}
	return clientKey(r) + ":" + account
}

// secretKey is the client address and the digest of a link secret.
func (l *Limits) secretKey(r *http.Request, secret string) string {
	return clientKey(r) + ":" + l.digest("link-secret", secret)
}

// principalKey is the client address and the digest of a principal id.
func (l *Limits) principalKey(r *http.Request, principal string) string {
	return clientKey(r) + ":" + l.digest("principal", principal)
}

// v1Refusal is the limiter's ErrorWriter on a /v1 route: a counter-store
// failure is the service's own 503 (error.v1, retryable), any other refusal
// the transport envelope.
func v1Refusal(w http.ResponseWriter, r *http.Request, code httpapi.Code) {
	if code != httpapi.CodeUnavailable {
		httpapi.WriteError(w, r, code)
		return
	}
	retry := retryAfterSeconds
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusServiceUnavailable, errorDocument{
		SchemaVersion: contracts.ErrorSurface, Status: http.StatusServiceUnavailable, ReasonCode: reasonDependency,
		RequestID: requestid.Wire(r.Context()), OccurredAt: contracts.Timestamp{Time: time.Now().UTC()},
		RetryAfterSeconds: &retry,
	})
}
