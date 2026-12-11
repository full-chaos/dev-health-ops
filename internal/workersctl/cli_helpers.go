package workersctl

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	platformconfig "github.com/full-chaos/dev-health-ops/internal/platform/config"
	platformsecrets "github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

type stringList []string

func (values *stringList) String() string { return strings.Join(*values, ",") }

func (values *stringList) Set(value string) error {
	*values = append(*values, value)
	return nil
}

func quietFlags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	return flags
}

func positiveID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	return id, err == nil && id > 0
}

func resolveRequired(key string, lookup platformsecrets.LookupEnv) (platformsecrets.Value, bool) {
	value, configured, err := platformsecrets.Resolve(key, lookup)
	return value, err == nil && configured
}

// resolveDSNRequired is CHAOS-5560's component-aware counterpart to
// resolveRequired, for the DSNs this binary needs. It must resolve DSNs
// through config.ResolveDSN, never read them directly -- reading them
// directly would mean this binary could never use the component
// form at all, unlike every long-running worker binary.
//
// It must never collapse ResolveDSN's
// error to a bare bool, discarding the specific, SAFE (key names only,
// never values -- every error ResolveDSN/ResolveDSNFromComponents builds
// is assembled purely from ComponentSpec's own key-name strings) diagnostic
// it already constructs: collapsing it would leave an operator hitting a
// mutual-exclusion or missing-host-key mistake with only a bare
// "configuration_error", no way to tell which keys were involved. The
// error is returned so every call site can pass it to writeConfigError,
// which keeps the existing stable JSON `code` and adds a `detail` field
// carrying it.
func resolveDSNRequired(rawKey string, spec platformconfig.ComponentSpec, lookup platformsecrets.LookupEnv) (platformsecrets.Value, error) {
	value, configured, err := platformconfig.ResolveDSN(lookup, rawKey, spec)
	if err != nil {
		return platformsecrets.Value{}, err
	}
	if !configured {
		return platformsecrets.Value{}, fmt.Errorf("%s is required", rawKey)
	}
	return value, nil
}

// logResolvedDatabase writes one structured JSON line to stderr recording
// which form (uri|components) name's DSN resolved through -- and, for the
// component form only, the database identifier the DRIVER reports for
// the assembled DSN -- what will actually be connected to, not the
// string the operator requested. Mirrors internal/rivermigrate's identical rule and
// internal/platform/config's own Load() binding loop: the rule that
// every entry point resolving one of these DSNs must make the resolution
// observable applies here too -- workerctl resolves these same five DSNs
// through its own resolveDSNRequired, bypassing config.Load entirely, so
// it needs its own wiring for this. A pre-built
// URI is NEVER parsed for this purpose: the URI form's record omits
// "database" entirely. The component form's name comes from the driver
// that will consume the DSN, so a lossy assembly shows up here instead
// of hiding behind the requested string.
//
// workerctl has no slog logger of its own (unlike the four long-running
// daemons and migrate) -- this emits in workerctl's OWN
// existing JSON convention instead of introducing slog just for this one
// record. Emitted after a successful resolve, before the connection
// attempt: workerctl is a short-lived CLI, so this line in the operator's
// terminal IS the observability -- without it, a
// "database_unavailable" failure gives no way to tell which form/db had been
// tried.
func logResolvedDatabase(stderr io.Writer, lookup platformsecrets.LookupEnv, spec platformconfig.ComponentSpec, name string, resolved platformsecrets.Value) {
	var record struct {
		DSN struct {
			Name     string `json:"name"`
			Form     string `json:"form"`
			Database string `json:"database,omitempty"`
		} `json:"dsn"`
	}
	record.DSN.Name = name
	if host, present := lookup(spec.HostKey); present && host != "" {
		record.DSN.Form = "components"
		record.DSN.Database = platformconfig.ComponentDatabaseIdentity(spec.Scheme, resolved)
	} else {
		record.DSN.Form = "uri"
	}
	_ = json.NewEncoder(stderr).Encode(record)
}

func resolveName(key, fallback string, lookup platformsecrets.LookupEnv) string {
	if value, configured := lookup(key); configured && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}

func writeResult(stdout, stderr io.Writer, value any) int {
	encoder := json.NewEncoder(stdout)
	encoder.SetEscapeHTML(true)
	if err := encoder.Encode(value); err != nil {
		return writeError(stderr, "output_unavailable")
	}
	return 0
}

func writeServiceError(stderr io.Writer, err error) int {
	var serviceError *joboperator.ServiceError
	if errors.As(err, &serviceError) {
		return writeError(stderr, string(serviceError.Code))
	}
	return writeError(stderr, "operator_request_failed")
}

// writeConfigError is resolveDSNRequired's fix for its own previously
// swallowed diagnostics: keeps the existing stable "configuration_error"
// JSON code (an operator script parsing it must not break) and adds a
// `detail` field carrying err's message.
//
// Every such error must be "built purely from ComponentSpec's own
// key-name strings" -- true for ResolveDSN's OWN error constructions,
// but it would be false for the error path it can pass through unchanged
// if secrets.Resolve's KEY_FILE read failure ever again wrapped the raw
// os.PathError, which embeds the exact `*_FILE` value an operator
// configured; a KEY_FILE misconfigured to a raw credential string would
// have that string echoed back verbatim on stderr. secrets.Resolve's
// message is key-name-only at the source. logging.RedactText is applied
// here too, as defense in depth, in case any future error text this
// function has not audited slips a credential-shaped substring through.
// Uses encoding/json, never `%q` (Go string escaping, not JSON escaping
// -- a control byte in the underlying text would produce invalid JSON).
//
// writeConfigError delegates to config.WriteConfigError -- ONE JSON
// diagnostic writer shared by every entry point that can surface a
// configuration error: workerctl and migrate for a config.ResolveDSN
// error, and internal/platform/shell.Execute (dev-health-worker, the
// reconciler, the scheduler and the stream-runner) for a resolveProfile
// or config.Load error -- rather than each binary keeping its own,
// separately-maintained copy.
func writeConfigError(stderr io.Writer, err error) int {
	platformconfig.WriteConfigError(stderr, err)
	return 1
}

// writeError writes the JSON error and returns the exit code of the dho
// contract (spec §3): a malformed invocation is a usage error (2), every
// other failure is 1.
func writeError(stderr io.Writer, code string) int {
	_, _ = fmt.Fprintf(stderr, "{\"error\":{\"code\":%q}}\n", code)
	if code == "invalid_request" {
		return cli.ExitUsage
	}
	return cli.ExitFailure
}
