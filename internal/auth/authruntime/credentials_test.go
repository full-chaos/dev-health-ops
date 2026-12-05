package authruntime

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/authconfig"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/mail"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

func credentialConfig(t *testing.T, owned string) authconfig.Config {
	t.Helper()
	env := compatEnvironment(map[string]string{
		authconfig.EnvDatabaseURI:    "postgres://auth@127.0.0.1:1/devhealth",
		authconfig.EnvSigningKeyFile: "/nonexistent",
		authconfig.EnvSigningKeyID:   "credentials-test",
		authconfig.EnvTokenIssuerURL: wellKnownIssuer,
	})
	if owned != "" {
		env[authconfig.EnvUsersOwned] = owned
	}
	cfg, err := authconfig.Load(authconfig.Spec{LookupEnv: lookupFrom(env)})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// Users are always owned: every AUTH_USERS_OWNED value (unset, false, true) mounts the six real credential routes and
// the link-mail sender, never the 503 stub.
func TestCredentialRoutesOwnedUnchanged(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://auth@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, owned := range []string{"", "false", "true"} {
		routes, components, err := credentialRoutes(credentialConfig(t, owned), logger, pool, schema, mustLimits(t), keySigner(t))
		if err != nil {
			t.Fatalf("%q: %v", owned, err)
		}
		if len(routes) != 6 || len(components) != 1 {
			t.Fatalf("%q: routes %d components %d; want 6 and 1", owned, len(routes), len(components))
		}
		for _, route := range routes {
			if route.Unthrottled {
				t.Fatalf("%q: %s %s is the unthrottled stub", owned, route.Method, route.Pattern)
			}
		}
		if err := components[0].Shutdown(context.Background()); err != nil {
			t.Fatalf("%q: link-mail shutdown: %v", owned, err)
		}
		if err := components[0].Shutdown(context.Background()); err != nil {
			t.Fatalf("%q: second shutdown: %v", owned, err)
		}
	}
}

func TestTheConsoleProviderNeverLogsTheRecipient(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	t.Setenv("EMAIL_PROVIDER", "console")
	provider, err := mail.NewSenderFromEnv(nil)
	if err != nil {
		t.Fatal(err)
	}
	if provider.Name() != "console" {
		t.Skip("the test environment selects another provider")
	}
	if err := quietProvider(provider).Send(context.Background(), mail.Message{To: "probe-address@example.com", Subject: "s", HTML: "h"}); err != nil {
		t.Fatal(err)
	}
	if logs.Len() == 0 || bytes.Contains(logs.Bytes(), []byte("probe-address")) {
		t.Fatalf("console provider output %q: want a line without the address", logs.String())
	}
}

// Users are always owned: for every AUTH_USERS_OWNED value no session or credential route is unthrottled.
func TestNoCredentialRouteIsUnthrottledForAnyUsersOwnedValue(t *testing.T) {
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(context.Background(), "postgres://auth@127.0.0.1:1/devhealth")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	census := func(label string, routes []httpapi.Route) {
		t.Helper()
		got := map[string]bool{}
		for _, route := range routes {
			if route.Unthrottled {
				got[route.Method+" "+route.Pattern] = true
			}
		}
		if len(got) != 0 {
			t.Fatalf("%s: unthrottled routes %v; want none", label, got)
		}
	}
	for name, owned := range map[string]string{"unset": "", "false": "false", "true": "true"} {
		cfg := credentialConfig(t, owned)
		session, err := sessionRoutes(cfg, logger, pool, schema, &stubSigner{}, mustLimits(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		credentials, _, err := credentialRoutes(cfg, logger, pool, schema, mustLimits(t), &stubSigner{})
		if err != nil {
			t.Fatal(err)
		}
		census(name+" session", session)
		census(name+" credentials", credentials)
	}
	census("parity set", parityRoutes(t))
}
