package scripts_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A counting `ln` in front of the real one: it appends a line per call, and for the first EEXIST_FIRST calls it
// reports EEXIST without creating anything (the holder "vanished" between the failure and the check).
const lvCountingLn = `#!/bin/sh
echo call >> "${LN_COUNT_FILE}"
n=$(wc -l < "${LN_COUNT_FILE}" | tr -d ' ')
if [ "${EEXIST_FIRST:-0}" = "all" ] || [ "${n}" -le "${EEXIST_FIRST:-0}" ]; then
  echo "ln: failed to create symbolic link: File exists" >&2
  exit 1
fi
exec "${REAL_LN}" "$@"
`

type lvLockRun struct {
	out   string
	rc    int
	calls int
}

func lvLockAcquire(t *testing.T, lockDir, eexistFirst string, env ...string) lvLockRun {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "local_validate.sh"))
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, name := range []string{"ps_lstart", "lock_owner_metadata", "c_red", "die", "try_acquire_once"} {
		body, ok := lvFunc(string(raw), name)
		if !ok {
			t.Fatalf("%s() not found in the gate", name)
		}
		b.WriteString(body + "\n")
	}
	b.WriteString("try_acquire_once\nprintf 'RC=%s\\n' \"$?\"\n")

	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "ln"), []byte(lvCountingLn), 0o755); err != nil {
		t.Fatal(err)
	}
	countFile := filepath.Join(dir, "ln-calls")
	if err := os.WriteFile(countFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	realLn, err := exec.LookPath("ln")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", b.String())
	cmd.Env = append([]string{
		"PATH=" + bin + ":/usr/bin:/bin", "HOME=" + dir, "ROOT=" + dir, "LOCK_DIR=" + lockDir,
		"LOCK_WAIT_SECS=1", "LN_COUNT_FILE=" + countFile, "EEXIST_FIRST=" + eexistFirst, "REAL_LN=" + realLn,
	}, env...)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("try_acquire_once did not return within 20s: %s", out)
	}
	rc := 0
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		rc = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	calls, _ := os.ReadFile(countFile)
	return lvLockRun{string(out), rc, strings.Count(string(calls), "call")}
}

func TestLocalValidateLockAcquireRetries(t *testing.T) {
	t.Run("a structural failure dies on the first ln attempt", func(t *testing.T) {
		r := lvLockAcquire(t, filepath.Join(t.TempDir(), "no-such-parent", "x.lock"), "0")
		if r.rc != 2 || !strings.Contains(r.out, "NOT lock contention") {
			t.Fatalf("want exit 2 with the structural message, got rc=%d out=%s", r.rc, r.out)
		}
		if r.calls != 1 {
			t.Fatalf("ln was called %d times, want 1", r.calls)
		}
	})
	t.Run("many EEXIST vanish races still acquire, one debug line each", func(t *testing.T) {
		lock := filepath.Join(t.TempDir(), "x.lock")
		r := lvLockAcquire(t, lock, "8", "LOCK_DEBUG=1")
		if r.rc != 0 || !strings.Contains(r.out, "RC=0") {
			t.Fatalf("want acquire after 8 vanish races, got rc=%d out=%s", r.rc, r.out)
		}
		if r.calls != 9 {
			t.Fatalf("ln was called %d times, want 9", r.calls)
		}
		if got := strings.Count(r.out, "DEBUG: lock symlink"); got != 8 {
			t.Fatalf("%d debug lines, want 8: %s", got, r.out)
		}
		if _, err := os.Lstat(lock); err != nil {
			t.Fatalf("lock not created: %v", err)
		}
	})
	t.Run("a retry is silent without LOCK_DEBUG", func(t *testing.T) {
		r := lvLockAcquire(t, filepath.Join(t.TempDir(), "x.lock"), "2")
		if r.rc != 0 || strings.Contains(r.out, "DEBUG") {
			t.Fatalf("rc=%d out=%s", r.rc, r.out)
		}
	})
	t.Run("a held lock is contention after one attempt", func(t *testing.T) {
		lock := filepath.Join(t.TempDir(), "x.lock")
		if err := os.Symlink("1|x|y", lock); err != nil {
			t.Fatal(err)
		}
		r := lvLockAcquire(t, lock, "0")
		if r.rc != 0 || !strings.Contains(r.out, "RC=1") || r.calls != 1 {
			t.Fatalf("want RC=1 after 1 call, got rc=%d calls=%d out=%s", r.rc, r.calls, r.out)
		}
	})
	t.Run("endless vanishing is bounded by LOCK_WAIT_SECS", func(t *testing.T) {
		r := lvLockAcquire(t, filepath.Join(t.TempDir(), "x.lock"), "all")
		if r.rc != 2 || !strings.Contains(r.out, "vanished") {
			t.Fatalf("want exit 2 naming the vanish, got rc=%d out=%s", r.rc, r.out)
		}
		if r.calls < 6 {
			t.Fatalf("only %d attempts: the loop is still capped by a count (%s)", r.calls, strconv.Itoa(r.calls))
		}
	})
}
