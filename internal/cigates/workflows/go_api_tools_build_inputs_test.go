package workflows_test

import (
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var dockerCopyLine = regexp.MustCompile(`(?m)^COPY\s+(.+)$`)

// The go-api-tools build stage copies an enumerated set of contract files into
// its context. Every contract package the two binaries link, and every file of
// it the compiler or an embed directive reads, must be copied, or the image
// build fails closed on a missing package.
func TestGoAPIToolsBuildStageCopiesEveryContractFileTheBinariesLink(t *testing.T) {
	t.Parallel()
	root := rootOf(t)
	module := goListOutput(t, root, "list", "-m")
	module = strings.TrimSpace(module)
	listing := goListOutput(t, root, "list", "-deps", "-f",
		"{{.ImportPath}}\t{{.Dir}}\t{{join .GoFiles \",\"}}\t{{join .EmbedFiles \",\"}}", "./cmd/dho", "./cmd/registrydump")

	var sources []string
	for _, match := range dockerCopyLine.FindAllStringSubmatch(readFile(t, filepath.Join(root, "docker", "go-api-tools.Dockerfile")), -1) {
		fields := strings.Fields(match[1])
		var args []string
		for _, field := range fields {
			if !strings.HasPrefix(field, "--") {
				args = append(args, field)
			}
		}
		if len(args) < 2 {
			continue
		}
		for _, source := range args[:len(args)-1] {
			sources = append(sources, strings.TrimSuffix(strings.TrimPrefix(source, "./"), "/"))
		}
	}
	if len(sources) == 0 {
		t.Fatal("no COPY source found in docker/go-api-tools.Dockerfile")
	}
	covered := func(file string) bool {
		for _, source := range sources {
			if file == source || strings.HasPrefix(file, source+"/") {
				return true
			}
		}
		return false
	}

	contractPackages := 0
	for _, line := range strings.Split(strings.TrimSpace(listing), "\n") {
		parts := strings.Split(line, "\t")
		if len(parts) != 4 || !strings.HasPrefix(parts[0], module+"/contracts/") {
			continue
		}
		contractPackages++
		dir := strings.TrimPrefix(parts[0], module+"/")
		for _, group := range []string{parts[2], parts[3]} {
			for _, name := range strings.Split(group, ",") {
				if name == "" {
					continue
				}
				if file := dir + "/" + name; !covered(file) {
					t.Errorf("docker/go-api-tools.Dockerfile does not COPY %s, which a binary of the image reads", file)
				}
			}
		}
	}
	if contractPackages < 3 {
		t.Fatalf("found %d contract packages in the dependency closure; the listing measured nothing", contractPackages)
	}
}

// dho workers reads these cwd-relative paths at run time (WORKDIR /app/go-api);
// the runtime stage must ship them.
var workersctlRuntimePath = regexp.MustCompile(`"((?:contracts|deploy)/[^"\s]+)"`)

func TestGoAPIToolsImageShipsEveryFileWorkersctlReadsAtRunTime(t *testing.T) {
	t.Parallel()
	root := rootOf(t)
	dockerfile := readFile(t, filepath.Join(root, "docker", "go-api-tools.Dockerfile"))
	stageStart := strings.Index(dockerfile, "FROM ${TOOLS_RUNTIME_IMAGE} AS runtime")
	if stageStart < 0 {
		t.Fatal("no runtime stage FROM line in docker/go-api-tools.Dockerfile")
	}
	runtimeStage := dockerfile[stageStart:]
	const workdir = "/app/go-api/"
	var shipped []string
	for _, match := range dockerCopyLine.FindAllStringSubmatch(runtimeStage, -1) {
		args := strings.Fields(match[1])
		if len(args) < 2 || strings.HasPrefix(args[0], "--from=") {
			continue
		}
		destination := args[len(args)-1]
		if !strings.HasPrefix(destination, workdir) {
			continue
		}
		shipped = append(shipped, strings.TrimSuffix(strings.TrimPrefix(destination, workdir), "/"))
	}
	covered := func(file string) bool {
		for _, dir := range shipped {
			if file == dir || strings.HasPrefix(file, dir+"/") {
				return true
			}
		}
		return false
	}
	found := 0
	for _, match := range workersctlRuntimePath.FindAllStringSubmatch(readFile(t, filepath.Join(root, "internal", "workersctl", "main.go")), -1) {
		found++
		if !covered(match[1]) {
			t.Errorf("the runtime stage of docker/go-api-tools.Dockerfile does not COPY %s into %s, which dho workers reads at run time", match[1], workdir)
		}
	}
	if found < 4 {
		t.Fatalf("found %d runtime paths in internal/workersctl/main.go; the scan measured nothing", found)
	}
}

func goListOutput(t *testing.T, root string, args ...string) string {
	t.Helper()
	command := exec.Command("go", args...)
	command.Dir = root
	command.Env = append(command.Environ(), "GOFLAGS=-mod=readonly", "GOWORK=off")
	out, err := command.Output()
	if err != nil {
		t.Fatalf("go %s: %v", strings.Join(args, " "), err)
	}
	return string(out)
}
