package writerinventory

import (
	"sort"
	"strings"
	"testing"
)

// CHAOS-13357: auth-service owns users (AUTH_USERS_OWNED is retired), so go-api (internal/api, internal/apiservice) holds
// no public.users writer: no Allowlist or DynamicAllowlist row, and no writer the scan finds. auth-service writes go-api's
// public.users row in the commit that writes the auth rows (internal/auth/identity).

func isGoAPIFile(file string) bool {
	return strings.HasPrefix(file, "internal/api/") || strings.HasPrefix(file, "internal/apiservice/")
}

// goAPIUsersWriters returns the sorted keys of the go-api public.users writers among ws.
func goAPIUsersWriters(ws []Writer) []string {
	var out []string
	for _, w := range ws {
		if w.Table == "public.users" && isGoAPIFile(w.File) {
			out = append(out, w.Key())
		}
	}
	sort.Strings(out)
	return out
}

func entryWriters(lists ...[]Entry) []Writer {
	var out []Writer
	for _, list := range lists {
		for _, e := range list {
			out = append(out, Writer{File: e.File, Func: e.Func, Table: e.Table, Verb: e.Verb})
		}
	}
	return out
}

func TestGoAPIHoldsNoPublicUsersWriter(t *testing.T) {
	root := repoRoot(t)
	watched, err := Watched(root)
	if err != nil {
		t.Fatal(err)
	}
	if !watched["public.users"] {
		t.Fatal("public.users is not watched; the census would pass vacuously")
	}
	for _, key := range goAPIUsersWriters(entryWriters(Allowlist, DynamicAllowlist)) {
		t.Errorf("allowlist row for a go-api public.users writer (auth-service owns users): %s", key)
	}
	found, err := Scan(root, watched)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range goAPIUsersWriters(found) {
		t.Errorf("go-api public.users writer in the tree (auth-service owns users): %s", key)
	}
	authWriters := 0
	for _, w := range found {
		if w.Table == "public.users" && strings.HasPrefix(w.File, "internal/auth/") {
			authWriters++
		}
	}
	if authWriters == 0 {
		t.Fatal("the scan found no auth-service public.users writer: it measured nothing")
	}
}

func TestGoAPIUsersWriterCensusIsRedOnAPlantedWriter(t *testing.T) {
	got := goAPIUsersWriters([]Writer{
		{File: "internal/api/session/planted.go", Func: "plant", Table: "public.users", Verb: "UPDATE"},
		{File: "internal/apiservice/admin/planted.go", Func: "pgStore.plant", Table: "public.users", Verb: "INSERT"},
		{File: "internal/auth/identity/planted.go", Func: "plant", Table: "public.users", Verb: "UPDATE"},
		{File: "internal/api/session/planted.go", Func: "plant", Table: "public.memberships", Verb: "INSERT"},
		{File: "internal/apiservicex/planted.go", Func: "plant", Table: "public.users", Verb: "DELETE"},
	})
	want := []string{
		"internal/api/session/planted.go|plant|public.users|UPDATE",
		"internal/apiservice/admin/planted.go|pgStore.plant|public.users|INSERT",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("planted go-api users writers = %q, want %q", got, want)
	}
}
