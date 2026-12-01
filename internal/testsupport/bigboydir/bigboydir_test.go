package bigboydir

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDirPrefersEnv(t *testing.T) {
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, marker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(Env, d)
	if got := Dir(t, "/nonexistent"); got != d {
		t.Fatalf("Dir = %q, want %q", got, d)
	}
}

func TestDirSkipsWhenUnset(t *testing.T) {
	t.Setenv(Env, "")
	if _, ok := Lookup(t.TempDir()); ok {
		t.Fatal("an unset BIGBOY_DIR must report absent")
	}
	t.Run("inner", func(t *testing.T) {
		Dir(t, t.TempDir())
		t.Fatal("Dir returned with BIGBOY_DIR unset: it must skip")
	})
}

func TestDirSkipsWhenAbsent(t *testing.T) {
	t.Setenv(Env, t.TempDir())
	t.Run("inner", func(t *testing.T) {
		Dir(t, t.TempDir())
		t.Fatal("Dir returned for an empty tree: it must skip")
	})
}

func TestRelativeEnvIsReadFromTheRepoRoot(t *testing.T) {
	root := t.TempDir()
	d := filepath.Join(root, "tree")
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, marker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(Env, "tree")
	if got, ok := Lookup(root); !ok || got != d {
		t.Fatalf("Lookup = %q, %v, want %q, true", got, ok, d)
	}
}

func TestUnreadableTree(t *testing.T) {
	root := t.TempDir()
	// a marker path that is not a directory chain (ENOTDIR) is an error, not "absent"
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(Env, file)
	if _, ok := Lookup(root); !ok {
		t.Fatal("an unreadable tree must report present so the guards fail instead of skipping")
	}
}
