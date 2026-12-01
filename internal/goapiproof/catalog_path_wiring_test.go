package goapiproof

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The catalog is read by path at run time, from three places that must agree:
// DefaultCatalogPath (the Go default, relative to the working directory), the
// tools image (docker/go-api-tools.Dockerfile copies the file under its WORKDIR
// so a run in that image needs no -catalog flag), and the repo itself. A path
// that no longer resolves in the tree, or two spellings that drifted apart,
// turns this red -- not a hook on a roll.

const toolsImageWorkdir = "/app/go-api"

func readFileAtRoot(t *testing.T, root, relative string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(relative)))
	if err != nil {
		t.Fatalf("%s: %v", relative, err)
	}
	return string(raw)
}

func TestCatalogDefaultPathResolvesInTheTree(t *testing.T) {
	root := repoRootFromTest(t)
	if _, err := LoadOperationCatalog(filepath.Join(root, filepath.FromSlash(DefaultCatalogPath))); err != nil {
		t.Fatalf("DefaultCatalogPath %q does not resolve to a usable catalog in the tree: %v", DefaultCatalogPath, err)
	}
	if strings.HasPrefix(DefaultCatalogPath, "src/dev_health_ops/api/") {
		t.Fatalf("DefaultCatalogPath %q is inside the Python api tree, which is being deleted", DefaultCatalogPath)
	}
}

func TestToolsImageCopiesTheCatalogToItsDefaultPathUnderWorkdir(t *testing.T) {
	root := repoRootFromTest(t)
	dockerfile := readFileAtRoot(t, root, "docker/go-api-tools.Dockerfile")
	wantCopy := "COPY " + DefaultCatalogPath + " " + toolsImageWorkdir + "/" + DefaultCatalogPath
	copyFound := false
	for _, line := range strings.Split(dockerfile, "\n") {
		if strings.TrimSpace(line) == wantCopy {
			copyFound = true
		}
	}
	if !copyFound {
		t.Errorf("docker/go-api-tools.Dockerfile has no (uncommented) line %q: the hooks' relative default would not resolve in the image", wantCopy)
	}
	if !regexp.MustCompile(`(?m)^WORKDIR ` + regexp.QuoteMeta(toolsImageWorkdir) + `$`).MatchString(dockerfile) {
		t.Errorf("docker/go-api-tools.Dockerfile has no WORKDIR %s: DefaultCatalogPath is relative to it", toolsImageWorkdir)
	}
}
