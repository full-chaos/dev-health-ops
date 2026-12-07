//go:build integration

package authschema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"
)

// The base planner's outcome of each equality arm: the digest and the JSON of the lost records (the bytes the digest
// hashes), or nil. Computed by base c165d7d1 on this cell's setup in a throwaway CI run (run 47685122086,
// out-base-literals-1.txt f3af6b81fac0), not by this code.
var baseEqualityLiterals = map[string]string{
	"A": `nil`,
	"B": `03092e4141b74115|[{"Kind":"relation","Object":"sessions","Column":"","Privilege":"DELETE","Grantable":false},{"Kind":"relation","Object":"sessions","Column":"","Privilege":"INSERT","Grantable":false},{"Kind":"relation","Object":"sessions","Column":"","Privilege":"SELECT","Grantable":false},{"Kind":"relation","Object":"sessions","Column":"","Privilege":"UPDATE","Grantable":false}]`,
	"C": `3f0772881e151132|[{"Kind":"relation","Object":"sessions","Column":"","Privilege":"DELETE","Grantable":false},{"Kind":"relation","Object":"sessions","Column":"","Privilege":"INSERT","Grantable":false},{"Kind":"relation","Object":"sessions","Column":"","Privilege":"SELECT","Grantable":false},{"Kind":"relation","Object":"sessions","Column":"","Privilege":"UPDATE","Grantable":false},{"Kind":"column","Object":"platform_role_assignments","Column":"expires_at","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_api"},{"Kind":"column","Object":"platform_role_assignments","Column":"principal_id","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_api"},{"Kind":"column","Object":"platform_role_assignments","Column":"role_key","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_api"},{"Kind":"column","Object":"principals","Column":"kind","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_api"},{"Kind":"column","Object":"platform_role_assignments","Column":"expires_at","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_query"},{"Kind":"column","Object":"platform_role_assignments","Column":"principal_id","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_query"},{"Kind":"column","Object":"platform_role_assignments","Column":"role_key","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_query"},{"Kind":"column","Object":"principals","Column":"disabled_at","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_query"},{"Kind":"column","Object":"principals","Column":"id","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_query"},{"Kind":"column","Object":"principals","Column":"kind","Privilege":"SELECT","Grantable":false,"Role":"auth_eq_query"}]`,
}

const (
	eqAPI    = "auth_eq_api"
	eqQuery  = "auth_eq_query"
	eqWriter = "auth_eq_writer"
	eqPeer   = "auth_eq_peer"
)

// equalityFixture is the base run's setup: a private container (the fixed role names are part of the digest) with the
// union reader lists, the push writer and its callers, and the platform roles switch on.
func equalityFixture(t *testing.T, ctx context.Context) (*authFixture, Options) {
	t.Helper()
	env := newAuthFixtureIsolated(t, ctx)
	database := Quote(mustValidatedIdentifier(env.database))
	for _, statement := range []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", Quote(mustValidatedIdentifier(eqAPI)), fixturePassword),
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", Quote(mustValidatedIdentifier(eqQuery)), fixturePassword),
		fmt.Sprintf("CREATE ROLE %s NOLOGIN", Quote(mustValidatedIdentifier(eqWriter))),
		fmt.Sprintf("CREATE ROLE %s NOLOGIN", Quote(mustValidatedIdentifier(eqPeer))),
		fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s, %s", database, Quote(mustValidatedIdentifier(eqAPI)), Quote(mustValidatedIdentifier(eqQuery))),
		fmt.Sprintf("GRANT %s TO %s", Quote(mustValidatedIdentifier(eqWriter)), Quote(mustValidatedIdentifier(env.migrationRole))),
	} {
		if _, err := env.admin.Exec(ctx, statement); err != nil {
			t.Fatalf("setup %q: %v", statement, err)
		}
	}
	union := Options{Schema: env.schema, RuntimeRole: env.runtimeRole,
		SessionReaderRoles: []string{eqAPI, eqQuery}, WorkloadReaderRoles: []string{eqAPI}, PlatformRolesOwned: true,
		PushLifecycleWriterRole: eqWriter, PushLifecycleCallerRoles: []string{eqAPI, eqPeer},
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
	if _, err := Apply(ctx, env.migration, union); err != nil {
		t.Fatalf("Apply with the union lists: %v", err)
	}
	return env, union
}

// equalityLiteral renders one arm's outcome the way the base run printed it.
func equalityLiteral(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		return "nil"
	}
	var narrowed *NarrowingError
	if !errors.As(err, &narrowed) {
		t.Fatalf("arm error is not a narrowing refusal: %v", err)
	}
	encoded, jerr := json.Marshal(narrowed.Lost)
	if jerr != nil {
		t.Fatal(jerr)
	}
	return narrowed.Digest + "|" + string(encoded)
}

// With no former workload reader, the planner with the former-reader pass on (the Apply pass) and off (the Grants pass)
// gives the base planner's lost set and digest byte for byte, with and without lost grants. So the deployed
// acknowledgement behaves as today. The plant (an unlisted reader-shaped role) shows the comparison can fail.
func TestFormerReaderPassKeepsTheLostSetAndDigest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	env, union := equalityFixture(t, ctx)
	conn, err := env.migration.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	platformOff := union
	platformOff.PlatformRolesOwned = false
	arms := []struct {
		name     string
		manifest []TablePrivilege
		options  Options
	}{
		{"A", RuntimePosture(), union},
		{"B", manifestWithout("sessions"), union},
		{"C", manifestWithout("sessions"), platformOff},
	}
	for _, arm := range arms {
		for _, pass := range []bool{false, true} {
			options := arm.options
			options.formerReaderPass = pass
			got := equalityLiteral(t, applyRuntimeGrants(ctx, conn.Conn(), arm.manifest, options, nil))
			if want := baseEqualityLiterals[arm.name]; got != want {
				t.Errorf("arm %s, formerReaderPass=%v:\n got %s\nwant %s (base c165d7d1)", arm.name, pass, got, want)
			}
		}
	}

	planted := "auth_eq_planted"
	for _, statement := range []string{
		fmt.Sprintf("CREATE ROLE %s NOLOGIN", Quote(mustValidatedIdentifier(planted))),
		fmt.Sprintf("GRANT SELECT (principal_id) ON auth.workloads TO %s", Quote(mustValidatedIdentifier(planted))),
	} {
		if _, err := env.admin.Exec(ctx, statement); err != nil {
			t.Fatalf("plant %q: %v", statement, err)
		}
	}
	off := arms[1].options
	on := off
	on.formerReaderPass = true
	if got := equalityLiteral(t, applyRuntimeGrants(ctx, conn.Conn(), arms[1].manifest, off, nil)); got != baseEqualityLiterals["B"] {
		t.Errorf("plant, pass off: got %s, want the base B literal (the Grants pass never reads former readers)", got)
	}
	if got := equalityLiteral(t, applyRuntimeGrants(ctx, conn.Conn(), arms[1].manifest, on, nil)); got == baseEqualityLiterals["B"] {
		t.Errorf("plant, pass on: the lost set and digest equal the base B literal; the comparison cannot see a former reader")
	}
}
