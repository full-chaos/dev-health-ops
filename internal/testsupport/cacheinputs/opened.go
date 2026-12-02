package cacheinputs

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Opened runs the current test binary again with args (for example "-test.run=^TestX$") and a test log, as go test
// runs it, and returns the absolute paths the run opened: the files go test keys a cached result on.
func Opened(args ...string) (map[string]bool, error) {
	dir, err := os.MkdirTemp("", "cacheinputs-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	logfile := filepath.Join(dir, "testlog")
	cmd := exec.Command(os.Args[0], append(append([]string{}, args...), "-test.testlogfile="+logfile)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("%s %v: %w\n%s", os.Args[0], args, err, out)
	}
	raw, err := os.ReadFile(logfile)
	if err != nil {
		return nil, err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	opened := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		if name, ok := strings.CutPrefix(line, "open "); ok {
			if !filepath.IsAbs(name) {
				name = filepath.Join(cwd, name)
			}
			opened[filepath.Clean(name)] = true
		}
	}
	return opened, nil
}
