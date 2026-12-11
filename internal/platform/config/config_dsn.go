package config

import (
	"fmt"
	"net"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/jackc/pgx/v5/pgconn"
)

func validateName(kind, value string) error {
	if value == "" {
		return fmt.Errorf("%s must not be empty", kind)
	}
	for _, char := range value {
		if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '-' {
			continue
		}
		return fmt.Errorf("%s must contain only lowercase letters, digits, and hyphens", kind)
	}
	return nil
}

// clickHouseHTTPScheme returns "http" or "https" for a DSN that clickhouse-go would open over its HTTP protocol, else
// "". That path ignores rows.Err() on batches, so a service should use clickhouse://; this is hygiene, not a start
// refusal (D6465). CLIs resolve their sink through ResolveDSN and are not bound by this.
func clickHouseHTTPScheme(value secrets.Value) string {
	if !value.Configured() {
		return ""
	}
	if parsed, ok := parseClickHouseDSN(value.Reveal()); ok {
		if scheme := strings.ToLower(parsed.Scheme); scheme == "http" || scheme == "https" {
			return scheme
		}
	}
	return ""
}

// validateClickHouseServiceURI accepts what clickhouse-go ParseDSN accepts, address lists included, and every form
// that url.Parse accepted before. An http or https DSN needs a usable host in every address; a native DSN with an
// unusable address still loads and is reported by ObserveNonNativeClickHouse (D6465).
func validateClickHouseServiceURI(key string, value secrets.Value) error {
	if !value.Configured() {
		return nil
	}
	parsed, ok := parseClickHouseDSN(value.Reveal())
	if !ok {
		return fmt.Errorf("%s must be a valid supported URI", key)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if parsed.Host == "" || !slices.Contains([]string{"clickhouse", "http", "https"}, scheme) {
		return fmt.Errorf("%s must be a valid supported URI", key)
	}
	if (scheme == "http" || scheme == "https") && !httpAuthorityAccepted(value.Reveal(), parsed) {
		return fmt.Errorf("%s must be a valid supported URI", key)
	}
	return nil
}

func validateURI(key string, value secrets.Value, schemes ...string) error {
	if !value.Configured() {
		return nil
	}
	parsed, err := url.Parse(value.Reveal())
	if err != nil || parsed == nil {
		return fmt.Errorf("%s must be a valid supported URI", key)
	}
	scheme := strings.ToLower(parsed.Scheme)
	locationPresent := parsed.Host != "" || (scheme == "unix" && parsed.Path != "")
	if scheme == "" || !locationPresent || !slices.Contains(schemes, scheme) {
		return fmt.Errorf("%s must be a valid supported URI", key)
	}
	return nil
}

// ComponentSpec names the env vars that together describe one DSN's
// connection components -- CHAOS-5560's alternative to a single pre-built
// URI, which requires the assembler (a compose file, a shell script) to
// URL-encode every credential component correctly. It never does.
type ComponentSpec struct {
	HostKey, PortKey, DefaultPort string
	// UserKey and PasswordKey also accept a `_FILE` suffix, exactly like
	// secrets.Resolve's own KEY/KEY_FILE convention (ResolveDSNFromComponents
	// resolves both through secrets.Resolve) -- tagged `dsnKey:"file"` so
	// componentKeys' reflection sweep knows to check both forms without a
	// second, hand-maintained list naming them again.
	UserKey, PasswordKey string `dsnKey:"file"`
	DBKey, DefaultDB     string
	// DBKeyShared marks DBKey as shared across sibling connections -- true
	// only for the three Postgres specs below, which all read the same
	// DEV_HEALTH_PG_DB. componentKeys excludes DBKey from its sweep when
	// this is set, since a shared field's mere presence says nothing about
	// which one connection, if any, is moving to components; every OTHER
	// component key, including a connection-specific DB name (ClickHouse's
	// or migrate's own), has no such ambiguity and stays in the sweep.
	DBKeyShared bool
	Scheme      string
	// SecureKey, when the spec names one, is the optional TLS switch of the
	// component form: "true" adds secure=true to the assembled DSN, "false"
	// or unset leaves the DSN exactly as without the key, any other value is
	// refused. ClickHouse Cloud's native port needs TLS, and the component
	// form is the one that carries a password with reserved characters.
	SecureKey string
}

// componentKeys returns every env var name this spec's component form can
// read from -- host/port/user/password/db, and the `_FILE` variant of any
// field tagged `dsnKey:"file"` -- derived from the struct's own fields via
// reflection, never a second hand-maintained list -- a hand-picked slice
// naming the fields explicitly would omit DBKey (for connections where it
// is NOT shared) and both `_FILE` forms unless updated by hand every
// time a field is added; deriving the set from the struct itself means
// adding a field to ComponentSpec later automatically joins the sweep.
func (spec ComponentSpec) componentKeys() []string {
	return spec.sweepKeys(true, true)
}

// componentKeyNames answers a different question from componentKeys: not
// "which keys may TRIGGER the component form" but "which settings fed the
// DSN that was just built", for naming in a diagnostic. So a shared DBKey
// is included (it genuinely reached the driver, whatever its presence
// says about intent) and the `_FILE` spellings are left out (an operator
// reading an error wants the setting, not both ways to spell it).
func (spec ComponentSpec) componentKeyNames() []string {
	return spec.sweepKeys(false, false)
}

func (spec ComponentSpec) sweepKeys(skipSharedDB, withFileForms bool) []string {
	var keys []string
	v := reflect.ValueOf(spec)
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		if !strings.HasSuffix(field.Name, "Key") {
			continue
		}
		value, ok := v.Field(i).Interface().(string)
		if !ok || value == "" {
			continue
		}
		if skipSharedDB && field.Name == "DBKey" && spec.DBKeyShared {
			continue
		}
		keys = append(keys, value)
		if withFileForms && field.Tag.Get("dsnKey") == "file" {
			keys = append(keys, value+"_FILE")
		}
	}
	return keys
}

// setComponentKeys reports which of spec's component keys are ACTUALLY set
// in lookup's environment -- the runtime counterpart to componentKeys'
// static enumeration, and (like componentKeys) derived from the struct's
// own fields via reflection rather than a second hand-maintained list.
//
// Never TrimSpace an identifier or a secret: a presence check that trims
// every value before testing it for emptiness would make a password
// consisting only of whitespace -- non-empty, and therefore Configured()
// to secrets.Resolve, which deliberately never trims a secret's
// meaningful content -- invisible here, letting a raw URI and that
// whitespace-only component coexist unflagged. Presence for
// HostKey/PortKey/DBKey is a plain, UNTRIMMED
// non-empty lookup (an identifier's whitespace is never used to decide
// whether it is "really" set, matching ResolveDSNFromComponents' own
// explicit-refusal handling of it above); presence for UserKey/PasswordKey
// (tagged `dsnKey:"file"`) is secrets.Resolve's own Configured() result --
// the exact predicate ResolveDSNFromComponents itself uses, including its
// transparent `_FILE` handling, so this can never drift from it again.
func (spec ComponentSpec) setComponentKeys(lookup secrets.LookupEnv) (keys []string, err error) {
	v := reflect.ValueOf(spec)
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		if !strings.HasSuffix(field.Name, "Key") {
			continue
		}
		key, ok := v.Field(i).Interface().(string)
		if !ok || key == "" {
			continue
		}
		if field.Name == "DBKey" && spec.DBKeyShared {
			continue
		}
		if field.Tag.Get("dsnKey") == "file" {
			resolved, _, resolveErr := secrets.Resolve(key, lookup)
			if resolveErr != nil {
				return nil, resolveErr
			}
			if !resolved.Configured() {
				continue
			}
			if _, direct := lookup(key); direct {
				keys = append(keys, key)
			} else {
				keys = append(keys, key+"_FILE")
			}
			continue
		}
		if value, present := lookup(key); present && value != "" {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

// DomainDatabaseSpec, QueueDatabaseSpec, CoordinatorDatabaseSpec, and
// ClickHouseSpec are the canonical component definitions for CHAOS-5560's
// four Load()-resolved DSNs, exported so every caller that needs one of
// these connections shares the exact same field names and defaults:
// internal/workersctl once read
// POSTGRES_URI/WORKER_DATABASE_URI/COORDINATOR_DATABASE_URI/CLICKHOUSE_URI
// directly instead of going through Load(), which meant it could not use
// the component form at all; it now calls ResolveDSN with these same specs
// rather than re-declaring (and risking drifting from) its own copy.
var (
	DomainDatabaseSpec = ComponentSpec{
		HostKey: "DEV_HEALTH_PG_DOMAIN_HOST", PortKey: "DEV_HEALTH_PG_DOMAIN_PORT", DefaultPort: "5432",
		UserKey: "DEV_HEALTH_PG_DOMAIN_USER", PasswordKey: "DEV_HEALTH_PG_DOMAIN_PASSWORD",
		DBKey: "DEV_HEALTH_PG_DB", DefaultDB: "postgres", DBKeyShared: true, Scheme: "postgresql",
	}
	QueueDatabaseSpec = ComponentSpec{
		HostKey: "DEV_HEALTH_PG_QUEUE_HOST", PortKey: "DEV_HEALTH_PG_QUEUE_PORT", DefaultPort: "5432",
		UserKey: "DEV_HEALTH_PG_QUEUE_USER", PasswordKey: "DEV_HEALTH_PG_QUEUE_PASSWORD",
		DBKey: "DEV_HEALTH_PG_DB", DefaultDB: "postgres", DBKeyShared: true, Scheme: "postgresql",
	}
	CoordinatorDatabaseSpec = ComponentSpec{
		HostKey: "DEV_HEALTH_PG_COORDINATOR_HOST", PortKey: "DEV_HEALTH_PG_COORDINATOR_PORT", DefaultPort: "5432",
		UserKey: "DEV_HEALTH_PG_COORDINATOR_USER", PasswordKey: "DEV_HEALTH_PG_COORDINATOR_PASSWORD",
		DBKey: "DEV_HEALTH_PG_DB", DefaultDB: "postgres", DBKeyShared: true, Scheme: "postgresql",
	}
	// APIDatabaseSpec is the dho api Service's own component form (CHAOS-6269).
	// Same DBKeyShared convention as the three River specs above: one
	// database, many logins.
	APIDatabaseSpec = ComponentSpec{
		HostKey: "DEV_HEALTH_PG_API_HOST", PortKey: "DEV_HEALTH_PG_API_PORT", DefaultPort: "5432",
		UserKey: "DEV_HEALTH_PG_API_USER", PasswordKey: "DEV_HEALTH_PG_API_PASSWORD",
		DBKey: "DEV_HEALTH_PG_DB", DefaultDB: "postgres", DBKeyShared: true, Scheme: "postgresql",
	}
	ClickHouseSpec = ComponentSpec{
		HostKey: "DEV_HEALTH_CH_HOST", PortKey: "DEV_HEALTH_CH_PORT", DefaultPort: "9000",
		UserKey: "DEV_HEALTH_CH_USER", PasswordKey: "DEV_HEALTH_CH_PASSWORD",
		DBKey: "DEV_HEALTH_CH_DB", DefaultDB: "default", Scheme: "clickhouse",
		SecureKey: "DEV_HEALTH_CH_SECURE",
	}
	// APIClickHouseSpec is the dho api Service's own ClickHouse component
	// form (CHAOS-6310), the ClickHouse analog of APIDatabaseSpec: a
	// dedicated login, its own database key. DBKeyShared is deliberately
	// left false, unlike the Postgres specs above -- see ResolveDSN's own
	// doc comment: DBKey sharing is correct for the Postgres River trio
	// (genuinely one physical database, many role logins) but wrong for
	// ClickHouse, where each connection's database is its own field.
	APIClickHouseSpec = ComponentSpec{
		HostKey: "DEV_HEALTH_CH_API_HOST", PortKey: "DEV_HEALTH_CH_API_PORT", DefaultPort: "9000",
		UserKey: "DEV_HEALTH_CH_API_USER", PasswordKey: "DEV_HEALTH_CH_API_PASSWORD",
		DBKey: "DEV_HEALTH_CH_API_DB", DefaultDB: "default", Scheme: "clickhouse",
	}
)

// ResolveDSNFromComponents builds a DSN from spec's component env vars.
// used is false (built is the zero Value, never an error) when the host var
// is unset or blank. It never looks at any pre-built-URI env var itself --
// ResolveDSN is the caller that decides which of the two forms a given
// environment is allowed to use at all.
//
// There is no DSN grammar in this package. Assembly is stdlib net/url
// alone -- url.URL, url.UserPassword and net.JoinHostPort each
// percent-encode a component correctly for the position it occupies --
// and the sole judge of whether the result is usable is the driver that
// will consume it, so the assembled string is round-tripped through that
// driver's OWN parser and refused only where the driver refuses it.
//
// Hand-written host and port grammar here refused, one at a time, a
// succession of values both drivers accept: an absolute hostname's
// trailing dot, an underscore in a label, a non-ASCII label, a name at
// the 253-byte limit, a database or credential carrying a reserved
// character. Each was a separate discovery because a grammar can only
// ever approximate the parser it stands in front of. Deleting it removes
// the whole class: what the driver accepts is what this accepts.
func ResolveDSNFromComponents(lookup secrets.LookupEnv, spec ComponentSpec) (built secrets.Value, used bool, err error) {
	host := firstOrEmpty(lookup(spec.HostKey))
	if host == "" {
		return secrets.Value{}, false, nil
	}
	// rawOrDefault, not envOrDefault: envOrDefault's presence check trims
	// before testing for emptiness, so a whitespace-bearing PORT or DB
	// would be silently replaced by the default instead of reaching the
	// driver as the operator wrote it.
	port := rawOrDefault(lookup, spec.PortKey, spec.DefaultPort)
	if port == "" {
		return secrets.Value{}, true, fmt.Errorf("%s is set, so %s must not be empty", spec.HostKey, spec.PortKey)
	}
	db := rawOrDefault(lookup, spec.DBKey, spec.DefaultDB)
	if db == "" {
		return secrets.Value{}, true, fmt.Errorf("%s is set, so %s must not be empty", spec.HostKey, spec.DBKey)
	}
	user, _, resolveErr := secrets.Resolve(spec.UserKey, lookup)
	if resolveErr != nil {
		return secrets.Value{}, true, resolveErr
	}
	password, _, resolveErr := secrets.Resolve(spec.PasswordKey, lookup)
	if resolveErr != nil {
		return secrets.Value{}, true, resolveErr
	}
	if password.Configured() && !user.Configured() {
		return secrets.Value{}, true, fmt.Errorf("%s is set without %s", spec.PasswordKey, spec.UserKey)
	}
	secure, secureErr := componentSecure(lookup, spec)
	if secureErr != nil {
		return secrets.Value{}, true, secureErr
	}
	target := &url.URL{
		Scheme: spec.Scheme,
		Host:   net.JoinHostPort(host, port),
		Path:   "/" + db,
	}
	if secure {
		target.RawQuery = "secure=true"
	}
	if user.Configured() {
		if password.Configured() {
			target.User = url.UserPassword(user.Reveal(), password.Reveal())
		} else {
			target.User = url.User(user.Reveal())
		}
	}
	assembled := target.String()
	if driverErr := acceptedByDriver(spec, assembled, componentValues{
		host: host, port: port, database: db, user: user, password: password, secure: secure,
	}); driverErr != nil {
		return secrets.Value{}, true, driverErr
	}
	return secrets.NewValue(assembled), true, nil
}

// componentValues carries what the operator configured, so the driver's
// parsed result can be compared back against it field by field.
type componentValues struct {
	host, port, database string
	user, password       secrets.Value
	secure               bool
}

// componentSecure reads spec's optional TLS switch. Only the exact words
// "true" and "false" are taken: the value decides whether the login goes
// over TLS, so a typo must not quietly mean plaintext.
func componentSecure(lookup secrets.LookupEnv, spec ComponentSpec) (bool, error) {
	if spec.SecureKey == "" {
		return false, nil
	}
	value, present := lookup(spec.SecureKey)
	if !present || value == "" {
		return false, nil
	}
	switch value {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	// The value is not quoted: a misplaced credential must not reach the error.
	return false, fmt.Errorf("%s must be true or false; the value set is neither (not printed)", spec.SecureKey)
}

// parsedDSN is what a driver made of an assembled DSN: the identity it
// will actually connect with, plus how many endpoints it resolved to.
type parsedDSN struct {
	host, port, user, password, database string
	endpoints                            int
	secure                               bool
}

// acceptedByDriver is the component form's only validation: hand the
// assembled DSN to the driver that will consume it, and refuse exactly
// what that driver refuses.
//
// The single-endpoint rule is checked on the driver's PARSED result,
// never on the raw input. Both pgx and clickhouse-go read a comma inside
// the host field as a multi-host list -- a convention net/url knows
// nothing about, which is why "127.0.0.1,evil.invalid" once round-tripped
// through url.Parse untouched while the live driver still reached the
// second host. Only the parsed config says how many endpoints the driver
// actually ended up with.
func acceptedByDriver(spec ComponentSpec, assembled string, configured componentValues) error {
	control, known := canonicalDSN[spec.Scheme]
	if !known {
		return fmt.Errorf("%s: no driver parser is registered for scheme %q", spec.HostKey, spec.Scheme)
	}
	parsed, parseErr := parseWithDriver(spec.Scheme, assembled)
	if parseErr != nil {
		// pgconn reads the ambient PG* environment while parsing
		// (PGSSLROOTCERT, PGCONNECT_TIMEOUT and friends), so a DSN built
		// from perfectly good components is refused when one of those is
		// broken, and an operator told only about the component settings
		// goes to the wrong file. A canonical known-good DSN of the same
		// scheme is parsed as a control to detect that.
		//
		// A failed control says the environment is broken. It says
		// NOTHING about whether the components are also broken, so it
		// must never be used to declare them innocent: with a bad
		// PGCONNECT_TIMEOUT and a bad port set together, the old wording
		// named the port in its own error text and exonerated it in the
		// same sentence. Both faults are reported and neither is
		// excused.
		if _, controlErr := parseWithDriver(spec.Scheme, control); controlErr != nil {
			return fmt.Errorf(
				"%s: the %s driver refused the assembled DSN: %s -- and it also refuses a known-good DSN in this process's environment (%s), so the environment is broken too and either or both may need fixing",
				strings.Join(spec.componentKeyNames(), ", "), spec.Scheme,
				redactDriverError(assembled, parseErr), redactDriverError(control, controlErr),
			)
		}
		return componentDriverError(spec, assembled, parseErr)
	}
	if parsed.endpoints != 1 {
		return componentEndpointError(spec)
	}
	return identicalAfterRoundTrip(spec, configured, parsed)
}

// identicalAfterRoundTrip is the difference between "the driver accepted
// it" and "the driver will use it". Acceptance alone is not enough: a
// database named "/app" assembles into a URL path of "//app", which
// pgconn parses back as "app" -- accepted, single endpoint, and connected
// to a DIFFERENT existing database than the one configured, with nothing
// anywhere saying so.
//
// So every component is compared against what the driver parsed, not just
// the ones a reviewer happened to probe. A component the assembly cannot
// carry losslessly is refused, naming the setting and both forms of the
// identifier -- neither of which is a credential; the password is compared
// but never quoted.
func identicalAfterRoundTrip(spec ComponentSpec, configured componentValues, parsed parsedDSN) error {
	for _, field := range []struct {
		key            string
		want, got      string
		compare, quote bool
	}{
		{key: spec.HostKey, want: configured.host, got: parsed.host, compare: true, quote: true},
		{key: spec.PortKey, want: configured.port, got: parsed.port, compare: true, quote: true},
		{key: spec.DBKey, want: configured.database, got: parsed.database, compare: true, quote: true},
		{key: spec.UserKey, want: configured.user.Reveal(), got: parsed.user, compare: configured.user.Configured(), quote: true},
		{key: spec.PasswordKey, want: configured.password.Reveal(), got: parsed.password, compare: configured.password.Configured(), quote: false},
		{key: spec.SecureKey, want: strconv.FormatBool(configured.secure), got: strconv.FormatBool(parsed.secure), compare: spec.SecureKey != "", quote: true},
	} {
		if !field.compare || field.want == field.got {
			continue
		}
		if field.quote {
			return fmt.Errorf(
				"%s is %q, but the %s driver reads the assembled DSN as %q -- the component form cannot carry this value unchanged, so it is refused rather than silently connecting to something else",
				field.key, field.want, spec.Scheme, field.got,
			)
		}
		return fmt.Errorf(
			"%s does not survive assembly unchanged: the %s driver reads a different value back out of the DSN, so it is refused rather than silently authenticating with something else",
			field.key, spec.Scheme,
		)
	}
	return nil
}

// canonicalDSN is a known-good DSN per supported scheme, used only as the
// control in acceptedByDriver. Its membership is also what says a scheme
// has a driver parser at all, so adding one here and to parseWithDriver
// is the whole of adding a scheme.
var canonicalDSN = map[string]string{
	"postgresql": "postgresql://user:password@127.0.0.1:5432/database",
	"clickhouse": "clickhouse://user:password@127.0.0.1:9000/database",
}

// parseWithDriver hands dsn to the driver that will consume it and reports
// how many distinct endpoints that driver resolved it to. Scheme dispatch
// lives here and nowhere else.
//
// pgconn carries at least one Fallbacks entry even for a single-host DSN:
// that is pgx's own sslmode negotiation retry against the SAME endpoint,
// not a second one. Only a fallback naming a different host or port is
// another endpoint.
func parseWithDriver(scheme, dsn string) (parsedDSN, error) {
	switch scheme {
	case "postgresql":
		cfg, parseErr := pgconn.ParseConfig(dsn)
		if parseErr != nil {
			return parsedDSN{}, parseErr
		}
		parsed := parsedDSN{
			host:      cfg.Host,
			port:      strconv.FormatUint(uint64(cfg.Port), 10),
			user:      cfg.User,
			password:  cfg.Password,
			database:  cfg.Database,
			endpoints: 1,
		}
		for _, fallback := range cfg.Fallbacks {
			if fallback.Host != cfg.Host || fallback.Port != cfg.Port {
				parsed.endpoints++
			}
		}
		return parsed, nil
	case "clickhouse":
		options, parseErr := clickhouse.ParseDSN(dsn)
		if parseErr != nil {
			return parsedDSN{}, parseErr
		}
		parsed := parsedDSN{
			user:      options.Auth.Username,
			password:  options.Auth.Password,
			database:  options.Auth.Database,
			endpoints: len(options.Addr),
			secure:    options.TLS != nil,
		}
		if parsed.endpoints == 1 {
			// SplitHostPort also unwraps the brackets net.JoinHostPort
			// put around an IPv6 literal, so host compares against the
			// bare form the operator configured.
			host, port, splitErr := net.SplitHostPort(options.Addr[0])
			if splitErr != nil {
				return parsedDSN{}, splitErr
			}
			parsed.host, parsed.port = host, port
		}
		return parsed, nil
	}
	return parsedDSN{}, fmt.Errorf("no driver parser is registered for scheme %q", scheme)
}

// redactDriverError scrubs a driver's own message three ways before it is
// surfaced, because a DSN parser's error routinely quotes the DSN back:
// the assembled string is replaced literally (clickhouse-go echoes it
// verbatim, credentials included), pgx's own parse error already masks the
// password before it arrives, and logging.RedactText runs last as the
// shared defense-in-depth pass that also catches a partially-quoted DSN.
// What survives is the offending token the driver names -- a host or port
// fragment, the same non-secret identifier class this package already
// publishes at Info -- never a credential.
func redactDriverError(assembled string, driverErr error) string {
	return logging.RedactText(strings.ReplaceAll(driverErr.Error(), assembled, "[REDACTED]"))
}

// componentDriverError reports the driver's own refusal under the NAMES of
// the settings that produced it.
func componentDriverError(spec ComponentSpec, assembled string, driverErr error) error {
	return fmt.Errorf(
		"%s: the %s driver refused the assembled DSN: %s",
		strings.Join(spec.componentKeyNames(), ", "), spec.Scheme, redactDriverError(assembled, driverErr),
	)
}

// componentEndpointError refuses a component set the driver resolved to
// more than one endpoint. The component form names exactly one; multi-host
// stays available through the pre-built URI form, where each driver's own
// multi-host syntax is untouched.
func componentEndpointError(spec ComponentSpec) error {
	return fmt.Errorf(
		"%s: together resolve to more than one endpoint -- the component form configures exactly one; use the pre-built URI form for a multi-host DSN",
		strings.Join(spec.componentKeyNames(), ", "),
	)
}

// ResolveDSN resolves one DSN as EITHER a pre-built URI (rawKey, and its
// rawKey_FILE variant, exactly as secrets.Resolve already handles) OR a set
// of discrete components (spec) -- never both, and never one silently
// overriding the other.
//
// Letting one form win over the other by precedence is unsafe either
// direction: whichever form loses is still sitting in the environment,
// with nothing to say whether that was a deliberate override or a stale
// leftover from an earlier config generation -- and a deploy manifest
// that already defaults the "losing" var (as
// deploy/docker-compose/compose.go-workers.yml (deleted, CHAOS-6950) does for POSTGRES_HOST)
// makes the ambiguity permanent, not occasional. Setting both is refused
// outright, naming both keys in one message, checked before rawKey's own
// KEY/KEY_FILE exclusivity rule ever runs (a caller with both a stale
// rawKey_FILE mount AND a HOST var is refused for the real reason, not an
// unrelated file-conflict message). Setting neither returns
// configured=false, unchanged from calling secrets.Resolve(rawKey, lookup)
// directly -- every existing "%s is required" caller keeps working exactly
// as before this function existed.
//
// The exclusivity check inspects every per-connection component field
// (host/port/user/password), not just HostKey: a non-host component set
// alongside a pre-built URI must not be silently ignored just because
// ResolveDSNFromComponents itself never activates without a host.
//
// The trigger set is spec.componentKeys() -- derived from the struct's
// own fields via reflection, never a hand-picked slice naming them again
// -- which covers every key correctly, DBKey included wherever it is not
// marked shared (DBKeyShared is correct for the three Postgres specs,
// where DBKey is genuinely shared -- it would be wrong for ClickHouse
// and migrate, where it is not), and both `_FILE` forms of any field
// resolved through secrets.Resolve.
//
// The mutual-exclusion check for the RAW form uses the SAME predicate
// secrets.Resolve applies before it ever reads a `_FILE`, never a bare
// env-var presence test: present-and-non-empty for the direct key, OR
// present at all for its `_FILE` variant (a set `_FILE` var can only
// ever resolve to configured=true or an error -- never to unconfigured
// -- so testing its presence here, without reading it, is exactly
// secrets.Resolve's own predicate, not an approximation of it). This
// also means a decoy/misconfigured `_FILE` path is never opened just to
// answer "is the raw form configured" when components are what actually
// win -- the read only happens where it already happens regardless, in
// the tail secrets.Resolve call and inside ResolveDSNFromComponents. A
// raw value that is merely whitespace-only (never trimmed by
// secrets.Resolve) is still "configured" under this same rule -- unlike
// a component field, the raw form has no separate whitespace refusal, so
// whitespace-only counts as set and still triggers exclusivity exactly
// like any other non-empty raw value.
func ResolveDSN(lookup secrets.LookupEnv, rawKey string, spec ComponentSpec) (value secrets.Value, configured bool, err error) {
	value, configured, err = resolveDSN(lookup, rawKey, spec)
	// Every DSN this process resolves puts its password (by value) and its
	// login (in the shapes a server echoes it) into the process logger's
	// redaction registry; the name is the setting's, never its value.
	if configured && err == nil {
		secrets.RegisterDSN(rawKey, value.Reveal())
	}
	return value, configured, err
}

func resolveDSN(lookup secrets.LookupEnv, rawKey string, spec ComponentSpec) (value secrets.Value, configured bool, err error) {
	foundKeys, setErr := spec.setComponentKeys(lookup)
	if setErr != nil {
		return secrets.Value{}, false, setErr
	}
	hostSet := firstOrEmpty(lookup(spec.HostKey)) != ""
	directValue, directPresent := lookup(rawKey)
	_, rawFilePresent := lookup(rawKey + "_FILE")
	rawConfigured := (directPresent && directValue != "") || rawFilePresent
	if len(foundKeys) > 0 && rawConfigured {
		return secrets.Value{}, false, fmt.Errorf(
			"%s (or %s_FILE) and %s are mutually exclusive -- set exactly one to configure this connection",
			rawKey, rawKey, strings.Join(foundKeys, ", "),
		)
	}
	if hostSet {
		return ResolveDSNFromComponents(lookup, spec)
	}
	if len(foundKeys) > 0 {
		// A non-host component set with HOST itself absent must not fall
		// straight through to secrets.Resolve(rawKey, lookup) -- if the
		// raw key is also unset, that would silently report "not
		// configured" with no sign the operator had already set (and
		// presumably intended to use) a component field. HostKey is the
		// only genuinely REQUIRED component (Port/DB
		// have defaults; User/Password are an optional pair) -- since
		// hostSet is false here, HostKey is necessarily among what is
		// missing, whether or not it appears in foundKeys.
		return secrets.Value{}, false, fmt.Errorf(
			"%s is set without %s -- the component form requires %s to be set",
			strings.Join(foundKeys, ", "), spec.HostKey, spec.HostKey,
		)
	}
	return secrets.Resolve(rawKey, lookup)
}

func firstOrEmpty(value string, ok bool) string {
	if !ok {
		return ""
	}
	return value
}

// parseAllowedCIDRs (D2953) parses a comma-separated CIDR list (IPv4 and
// IPv6 entries may mix freely): split on commas, trim, drop the empty
// entries, then require every remaining one to parse as a CIDR -- a
// malformed entry is a startup error (config.Load fails closed), never a
// silently-dropped or partially-applied allowlist. An all-empty (unset)
// input returns (nil, nil): "unset", not "empty list" -- a genuinely empty,
// non-nil allowlist would refuse every peer, which is not what an unset
// setting means.
func parseAllowedCIDRs(raw string) ([]*net.IPNet, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var nets []*net.IPNet
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		_, ipnet, err := net.ParseCIDR(entry)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", entry, err)
		}
		nets = append(nets, ipnet)
	}
	if len(nets) == 0 {
		return nil, fmt.Errorf("no CIDR entries found in a non-empty list")
	}
	return nets, nil
}

// parseCORSOrigins mirrors the Python api's _parse_cors_origins: split on
// commas, trim each entry, drop the empty ones. An entry is kept verbatim;
// what "*" means is the CORS middleware's decision, not the parser's.
func parseCORSOrigins(raw string) []string {
	origins := make([]string, 0, 4)
	for _, entry := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(entry); trimmed != "" {
			origins = append(origins, trimmed)
		}
	}
	return origins
}
