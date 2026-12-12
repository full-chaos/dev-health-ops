package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// targetFlag is a repeatable NAME=VALUE flag.
type targetFlag map[string]string

func (f targetFlag) String() string { return fmt.Sprint(map[string]string(f)) }

func (f targetFlag) Set(v string) error {
	name, value, ok := strings.Cut(v, "=")
	if !ok || name == "" {
		return fmt.Errorf("%q is not NAME=VALUE", v)
	}
	f[name] = value
	return nil
}

type integrationFlags struct {
	manifest *string
	isolated *string
	deny     *string
	targets  targetFlag
}

func addIntegrationFlags(fs *flag.FlagSet) *integrationFlags {
	f := &integrationFlags{targets: targetFlag{}}
	f.manifest = fs.String("manifest", "", "DEV_HEALTH_GO_INTEGRATION_SHARD_MANIFEST: the manifest directory or file")
	f.isolated = fs.String("isolated", "", "INTEGRATION_ISOLATED_PACKAGE_KEYS: the isolated keys, a space at each end")
	f.deny = fs.String("deny", "", "the keys of INTEGRATION_DENYLIST, separated by spaces")
	fs.Var(f.targets, "target", "TARGET=KEY: the package key of a target (providersync, daily, workerservice, queryapiserver, remaining), once each")
	return f
}

// manifestSource is what the manifest path names: a directory with its *.tsv files in byte order (a dot file is not one, as
// the bash glob has it), a regular file, or nothing.
func manifestSource(path string) (shardplan.IntegrationManifestSource, error) {
	src := shardplan.IntegrationManifestSource{Path: path}
	info, err := os.Stat(path)
	switch {
	case path == "" || err != nil:
		return src, nil
	case info.IsDir():
		src.Dir = true
		entries, err := os.ReadDir(path)
		if err != nil {
			return src, err
		}
		var names []string
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".tsv") && !strings.HasPrefix(e.Name(), ".") {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
		for _, name := range names {
			b, err := os.ReadFile(filepath.Join(path, name))
			if err != nil {
				return src, err
			}
			src.Files = append(src.Files, shardplan.Table{Path: path + "/" + name, Text: string(b)})
		}
	case info.Mode().IsRegular():
		b, err := os.ReadFile(path)
		if err != nil {
			return src, err
		}
		src.Found = true
		src.Files = []shardplan.Table{{Path: path, Text: string(b)}}
	}
	return src, nil
}

// integrationPackages reads the discovered packages: one "module<TAB>./dir" line each, in discovery order.
func integrationPackages(text string) ([]shardplan.IntegrationPackage, error) {
	var out []shardplan.IntegrationPackage
	for _, line := range strings.Split(text, "\n") {
		if line == "" {
			continue
		}
		module, pkg, ok := strings.Cut(line, "\t")
		if !ok || module == "" || pkg == "" {
			return nil, fmt.Errorf("a package record is not module<TAB>package: %q", line)
		}
		out = append(out, shardplan.IntegrationPackage{Module: module, Pkg: pkg})
	}
	return out, nil
}

// integrationSetup reads the manifest and the packages of stdin into what the planner takes. A call that cannot be made
// writes its reason and exits 2, as a bash die would; a manifest the planner refuses comes back as its result.
func integrationSetup(verb string, f *integrationFlags, stdin io.Reader, stderr io.Writer) (shardplan.IntegrationSetup, shardplan.Result, bool) {
	var s shardplan.IntegrationSetup
	for _, t := range shardplan.IntegrationTargets {
		if f.targets[t] == "" {
			fmt.Fprintf(stderr, "shardplan %s: -target %s=KEY is required\n", verb, t)
			return s, shardplan.Result{}, false
		}
	}
	input, ok := readInput(stdin, stderr)
	if !ok {
		return s, shardplan.Result{}, false
	}
	pkgs, err := integrationPackages(input)
	if err != nil {
		fmt.Fprintf(stderr, "shardplan %s: %v\n", verb, err)
		return s, shardplan.Result{}, false
	}
	src, err := manifestSource(*f.manifest)
	if err != nil {
		fmt.Fprintf(stderr, "shardplan %s: %v\n", verb, err)
		return s, shardplan.Result{}, false
	}
	manifest, r := shardplan.ReadIntegrationManifest(src)
	s = shardplan.IntegrationSetup{Manifest: manifest, Packages: pkgs, Denied: strings.Fields(*f.deny), Isolated: *f.isolated, Targets: f.targets}
	return s, r, true
}

func runIntegrationCheck(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	f := addIntegrationFlags(fs)
	if !parse(fs, args, stderr) {
		return 2
	}
	s, r, ok := integrationSetup("integration-check", f, stdin, stderr)
	if !ok {
		return 2
	}
	if r.Code != 0 {
		return emit(r, stdout, stderr)
	}
	split, r := shardplan.IntegrationCheck(s)
	if r.Code == 0 {
		for _, p := range split {
			r.Stdout += p.Module + "\t" + p.Pkg + "\t" + p.Key() + "\n"
		}
	}
	return emit(r, stdout, stderr)
}

func runIntegrationPlan(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	f := addIntegrationFlags(fs)
	namesPath := fs.String("names", "", "the names the split packages run: one key<TAB>name line each, in discovery order")
	statePath := fs.String("state", "", "a file the plan state is written to when the plan succeeds")
	if !parse(fs, args, stderr) {
		return 2
	}
	s, r, ok := integrationSetup("integration-plan", f, stdin, stderr)
	if !ok {
		return 2
	}
	if r.Code != 0 {
		return emit(r, stdout, stderr)
	}
	names := map[string][]string{}
	for _, line := range strings.Split(readTable(*namesPath).Text, "\n") {
		if key, name, ok := strings.Cut(line, "\t"); ok {
			names[key] = append(names[key], name)
		}
	}
	r, st := shardplan.IntegrationPlan(s, names)
	if r.Code == 0 && *statePath != "" {
		if err := os.WriteFile(*statePath, []byte(st.String()), 0o644); err != nil {
			fmt.Fprintln(stderr, "shardplan integration-plan:", err)
			return 2
		}
	}
	return emit(r, stdout, stderr)
}

func runIntegrationMatrix(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	statePath := fs.String("state", "", "the plan state integration-plan wrote")
	selection := fs.String("selection", "", "INTEGRATION_AFFECTED_FILE")
	githubOutput := fs.String("github-output", "", "GITHUB_OUTPUT: a file the matrix and the leg count are appended to")
	split := targetFlag{}
	fs.Var(split, "split", "TARGET=N: the shard count of a target (providersync, daily, workerservice, queryapiserver, remaining)")
	if !parse(fs, args, stderr) {
		return 2
	}
	b, err := os.ReadFile(*statePath)
	if err != nil {
		fmt.Fprintln(stderr, "shardplan integration-matrix:", err)
		return 2
	}
	st, err := shardplan.ParseIntegrationState(string(b))
	if err != nil {
		fmt.Fprintln(stderr, "shardplan integration-matrix:", err)
		return 2
	}
	counts := map[string]int{}
	for target, v := range split {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			fmt.Fprintf(stderr, "shardplan integration-matrix: -split %s=%s is not a shard count\n", target, v)
			return 2
		}
		counts[target] = n
	}
	table, found := splitTable(*selection)
	r, gho := shardplan.IntegrationMatrix(st, counts, table, found)
	if r.Code == 0 && *githubOutput != "" {
		if err := appendFile(*githubOutput, gho); err != nil {
			fmt.Fprintln(stderr, "shardplan integration-matrix:", err)
			return 2
		}
	}
	return emit(r, stdout, stderr)
}
