package platformrole

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/auth/policycatalog"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

func lookupOf(value string, set bool) func(string) (string, bool) {
	return func(name string) (string, bool) {
		if name == OwnedEnv {
			return value, set
		}
		return "", false
	}
}

// A value that is not true or false is not valid and reads as on (fail closed), never as off.
func TestPlatformRolesOwnedFromLookup(t *testing.T) {
	for _, tc := range []struct {
		value     string
		set       bool
		on, valid bool
	}{
		{"", false, false, true},
		{"", true, false, true},
		{"false", true, false, true},
		{" TRUE ", true, true, true},
		{"true", true, true, true},
		{"yes", true, true, false},
		{"1", true, true, false},
	} {
		on, valid := OwnedFromLookup(lookupOf(tc.value, tc.set))
		if on != tc.on || valid != tc.valid {
			t.Errorf("%q (set %v): on=%v valid=%v, want on=%v valid=%v", tc.value, tc.set, on, valid, tc.on, tc.valid)
		}
	}
}

func TestIsPlatformRoleIsTheCatalogPlatformScope(t *testing.T) {
	for _, role := range policycatalog.Default().Roles() {
		if got, want := IsPlatformRole(role.ID), role.Scope == policycatalog.ScopePlatform; got != want {
			t.Errorf("IsPlatformRole(%s) = %v, want %v", role.ID, got, want)
		}
	}
	for _, role := range []string{"", "superuser", "Platform_Admin", "platform_admin "} {
		if IsPlatformRole(role) {
			t.Errorf("IsPlatformRole(%q) = true", role)
		}
	}
}

func TestOrganizationOwnerHoldsNoPlatformAction(t *testing.T) {
	for _, role := range []string{"owner", "admin", "member", "viewer"} {
		a, ignored := authorityOf([]string{role})
		if a.Any() || ignored != 1 {
			t.Errorf("stored %s: authority %v ignored %d, want none and 1", role, a.Roles(), ignored)
		}
		for _, action := range policycatalog.Default().Actions() {
			if a.Allows(action.ID) {
				t.Errorf("stored %s allows %s", role, action.ID)
			}
		}
	}
}

func TestPlatformAdminHoldsNoOrganizationAction(t *testing.T) {
	a, ignored := authorityOf([]string{PlatformAdmin})
	if !a.Any() || ignored != 0 {
		t.Fatalf("platform_admin: authority %v ignored %d", a.Roles(), ignored)
	}
	catalog := policycatalog.Default()
	role, err := catalog.Role(PlatformAdmin)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range catalog.Actions() {
		want := action.Scope == policycatalog.ScopePlatform && catalog.Allows(role.ID, action.ID)
		if got := a.Allows(action.ID); got != want {
			t.Errorf("platform_admin Allows(%s) = %v, want %v", action.ID, got, want)
		}
		if action.Scope == policycatalog.ScopeOrganization && a.Allows(action.ID) {
			t.Errorf("platform_admin allows the organization action %s", action.ID)
		}
	}
	if !a.Allows(GrantAction) {
		t.Errorf("platform_admin does not allow %s", GrantAction)
	}
}

func TestUnknownStoredRoleGrantsNothing(t *testing.T) {
	a, ignored := authorityOf([]string{"superuser", "platform.root", ""})
	if a.Any() || ignored != 3 || a.Allows(GrantAction) {
		t.Fatalf("authority %v ignored %d", a.Roles(), ignored)
	}
}

func TestZeroAuthorityHoldsNothing(t *testing.T) {
	var a Authority
	if a.Any() || len(a.Roles()) != 0 {
		t.Fatal("the zero Authority holds a role")
	}
	for _, action := range policycatalog.Default().Actions() {
		if a.Allows(action.ID) {
			t.Errorf("the zero Authority allows %s", action.ID)
		}
	}
	if a.Allows("admin.unknown") {
		t.Error("an unknown action is allowed")
	}
}

func TestGrantAndRevokeRefuseANonPlatformRoleBeforeAnyRead(t *testing.T) {
	s := &Store{}
	for _, role := range []string{"owner", "admin", "member", "viewer", "superuser", ""} {
		if _, err := s.Grant(context.Background(), GrantInput{Actor: uuid.New(), Principal: uuid.New(), Role: role}); !errors.Is(err, ErrNotPlatformRole) {
			t.Errorf("Grant %q: %v, want ErrNotPlatformRole", role, err)
		}
		if err := s.Revoke(context.Background(), RevokeInput{Actor: uuid.New(), Principal: uuid.New(), Role: role}); !errors.Is(err, ErrNotPlatformRole) {
			t.Errorf("Revoke %q: %v, want ErrNotPlatformRole", role, err)
		}
	}
}

func TestNewRefusesAnIncompleteConfig(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Error("no pool accepted")
	}
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Schema: schema}); err == nil {
		t.Error("no pool with a schema accepted")
	}
}

func TestWriteErrKeepsEachRefusalAndHidesStoreFailures(t *testing.T) {
	s := &Store{logger: discardLogger()}
	for _, refusal := range refusals {
		wrapped := errors.Join(errors.New("audit: applying the state mutation"), refusal)
		if got := s.writeErr(context.Background(), "op", wrapped); got != refusal {
			t.Errorf("writeErr(%v) = %v, want the refusal itself", refusal, got)
		}
	}
	if got := s.writeErr(context.Background(), "op", errors.New("connection reset")); !errors.Is(got, ErrStore) {
		t.Errorf("a store failure = %v, want ErrStore", got)
	}
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// The runtime role holds no UPDATE on platform_role_assignments (a change is a
// revoke then a grant), and PostgreSQL requires UPDATE for any row-locking
// clause. So every locking clause of the store names only principal rows; the
// store serializes its writes with its advisory write lock instead.
func TestStoreLocksNoAssignmentRow(t *testing.T) {
	src, err := os.ReadFile("store.go")
	if err != nil {
		t.Fatal(err)
	}
	clauses := regexp.MustCompile(`FOR\s+(?:NO\s+KEY\s+UPDATE|KEY\s+SHARE|UPDATE|SHARE)\b(\s+OF\s+[a-z_]+(?:\s*,\s*[a-z_]+)*)?`).FindAllStringSubmatch(string(src), -1)
	if len(clauses) == 0 {
		t.Fatal("no locking clause found; the principal rows of a grant and a revoke must be locked")
	}
	for _, c := range clauses {
		if c[1] == "" {
			t.Errorf("%q names no table: say which rows it locks", c[0])
			continue
		}
		for _, name := range strings.Split(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(c[1]), "OF")), ",") {
			if name = strings.TrimSpace(name); name != "p" && name != "principals" {
				t.Errorf("%q locks %s; only principal rows may be locked", c[0], name)
			}
		}
	}
	if !strings.Contains(string(src), "pg_advisory_xact_lock(hashtextextended($1, 0))") {
		t.Error("the store takes no advisory write lock")
	}
	// The guard statements run after the lock is taken, so they read the clock
	// of their own statement: now() is the transaction start, before the wait,
	// and clock_timestamp() can change inside one statement.
	ruleSrc, err := os.ReadFile(filepath.Join("rule", "rule.go"))
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"store.go": string(src), "rule/rule.go": string(ruleSrc)} {
		for _, clock := range []string{"now()", "clock_timestamp()", "current_timestamp", "transaction_timestamp()"} {
			if strings.Contains(strings.ToLower(text), clock) {
				t.Errorf("%s reads %s; the guards read statement_timestamp()", name, clock)
			}
		}
		if !strings.Contains(text, "statement_timestamp()") {
			t.Errorf("%s does not read statement_timestamp(): the active rule (rule.go) and the expiry check (store.go) both read it", name)
		}
	}
	// Every write locks in one order: the advisory write lock, then the
	// principal rows (a separate statement), then the guard reads. A guard
	// that read before a lock wait would decide on a clock older than the wait.
	for fn, guard := range map[string]string{
		"func (s *Store) Grant(":          "s.resolveOn(ctx, tx",
		"func (s *Store) Revoke(":         "rows, err := tx.Query(ctx,",
		"func (s *Store) bootstrapApply(": "activeAdmins(ctx, tx",
	} {
		start := strings.Index(string(src), fn)
		if start < 0 {
			t.Errorf("store.go has no %s", fn)
			continue
		}
		body := string(src)[start:]
		if end := strings.Index(body[1:], "\nfunc "); end > 0 {
			body = body[:end+1]
		}
		lw, lp, g := strings.Index(body, "lockWrites(ctx, tx)"), strings.Index(body, "lockPrincipals(ctx, tx"), strings.Index(body, guard)
		if lw < 0 || lp < 0 || g < 0 || !(lw < lp && lp < g) {
			t.Errorf("%s: lockWrites at %d, lockPrincipals at %d, first guard read at %d; want them present and in that order", fn, lw, lp, g)
		}
		if fn == "func (s *Store) bootstrapApply(" {
			if target := strings.Index(body, "lockPrincipals(ctx, tx, s.q, principal)"); target < 0 || target > g {
				t.Errorf("Bootstrap: the target principal's row lock is at %d, the first guard read at %d; want the lock first", target, g)
			}
		}
	}
	if writeLock != "auth.platform_role_assignments:write" || rule.WriteLock != writeLock {
		t.Errorf("write lock name = %q: every writer of the table must take the same lock", writeLock)
	}
}

// HoldsSQL and the store's guards are one rule: the same condition text over
// their own aliases, and the subquery's aliases never shadow a caller's.
func TestHoldsSQLIsTheStoreRule(t *testing.T) {
	if activeSQL != rule.ActiveRule("r", "p") {
		t.Fatalf("activeSQL = %q, want rule.ActiveRule(r, p)", activeSQL)
	}
	for _, rule := range []string{"kind = 'user'", "disabled_at IS NULL", "expires_at > statement_timestamp()"} {
		if !strings.Contains(activeSQL, rule) {
			t.Errorf("activeSQL %q lacks %q", activeSQL, rule)
		}
	}
	got := HoldsSQL(`"auth"`, "p.id", "$2")
	if !strings.Contains(got, rule.ActiveRule("pra_held", "pra_holder")) || got != rule.HoldsSQL(`"auth"`, "p.id", "$2") {
		t.Errorf("HoldsSQL = %q, want the store rule over its own aliases", got)
	}
	for _, want := range []string{`FROM "auth".platform_role_assignments pra_held JOIN "auth".principals pra_holder ON pra_holder.id = pra_held.principal_id`,
		"pra_held.principal_id = p.id", "pra_held.role_key = $2"} {
		if !strings.Contains(got, want) {
			t.Errorf("HoldsSQL = %q, want %q", got, want)
		}
	}
	for _, alias := range regexp.MustCompile(`(?:FROM|JOIN) "auth"\.\w+ (\w+)`).FindAllStringSubmatch(got, -1) {
		if !strings.HasPrefix(alias[1], "pra_") {
			t.Errorf("HoldsSQL alias %q may shadow a caller's alias", alias[1])
		}
	}
}

// The reader grant is exactly the columns HoldsSQL reads.
func TestHoldsSQLReadsExactlyThePlatformRoleReaderColumns(t *testing.T) {
	read := map[string]map[string]bool{"platform_role_assignments": {}, "principals": {}}
	sql := HoldsSQL(`"auth"`, "$1", "$2")
	for alias, table := range map[string]string{"pra_held": "platform_role_assignments", "pra_holder": "principals"} {
		for _, m := range regexp.MustCompile(`\b`+alias+`\.(\w+)`).FindAllStringSubmatch(sql, -1) {
			read[table][m[1]] = true
		}
	}
	granted := map[string]map[string]bool{}
	for _, grant := range authschema.PlatformRoleReaderColumns() {
		granted[grant.Table] = map[string]bool{}
		for _, column := range grant.Columns {
			granted[grant.Table][column] = true
		}
	}
	if fmt.Sprint(read) != fmt.Sprint(granted) {
		t.Fatalf("HoldsSQL reads %v, the reader grant is %v", read, granted)
	}
}

func TestBootstrapAuditReasonIsInTheVocabulary(t *testing.T) {
	attrs := map[string]any{"reason_code": BootstrapReason, "target_kind": "principal", "target_id": uuid.New().String()}
	if err := audit.ValidateAttributes(attrs); err != nil {
		t.Fatalf("the bootstrap audit attributes are refused: %v", err)
	}
	if BootstrapReason != "restore_fence_bootstrap" {
		t.Fatalf("BootstrapReason = %q", BootstrapReason)
	}
}

func TestBootstrapRefusalsAreKept(t *testing.T) {
	for _, refusal := range []error{ErrBootstrapAdminActive, ErrBootstrapRowChanged} {
		found := false
		for _, r := range refusals {
			found = found || r == refusal
		}
		if !found {
			t.Errorf("%v is not in the refusals writeErr keeps", refusal)
		}
	}
}

// The shared form of the write lock is the same advisory key as the exclusive form every grant and revoke takes, so
// a shared holder and an exclusive requester conflict and two shared holders do not.
func TestSharedWriteLockUsesTheWriterKey(t *testing.T) {
	if !strings.Contains(lockWritesSharedSQL, "pg_advisory_xact_lock_shared(hashtextextended($1, 0))") {
		t.Fatalf("shared lock statement = %q, want pg_advisory_xact_lock_shared over hashtextextended($1, 0)", lockWritesSharedSQL)
	}
	if !strings.Contains(lockWritesSQL, "pg_advisory_xact_lock(hashtextextended($1, 0))") {
		t.Fatalf("exclusive lock statement = %q, want pg_advisory_xact_lock over hashtextextended($1, 0)", lockWritesSQL)
	}
}
