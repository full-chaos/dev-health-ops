package prove

import (
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The operator runbook's own invocation is the command an operator
// copies; every flag it types must be one this binary defines.
func TestRunbookInvocationUsesRealFlags(t *testing.T) {
	documented := documentedInvocations(t, "dho goapi prove")
	if len(documented) == 0 {
		t.Fatal("docs carry no dho goapi prove invocation")
	}

	for _, invocation := range documented {
		// A fresh flag set per invocation, same shape parseFlags builds:
		// an unknown flag or a value its type rejects fails here.
		fs, _ := registerFlags()
		fs.SetOutput(io.Discard)
		if err := fs.Parse(invocation.args); err != nil {
			t.Errorf("%s: the documented %s command does not parse: %v", invocation.doc, "dho goapi prove", err)
		}
		for _, name := range invocation.flags {
			if fs.Lookup(name) == nil {
				t.Errorf("%s documents -%s, which dho goapi prove does not define", invocation.doc, name)
			}
		}
	}
}

// documentedInvocation is one fenced command in the docs tree.
type documentedInvocation struct {
	doc   string
	flags []string
	args  []string
}

// documentedInvocations collects every command in docs/ that invokes
// binary, following backslash continuations.
func documentedInvocations(t *testing.T, binary string) []documentedInvocation {
	t.Helper()
	var out []documentedInvocation
	err := filepath.WalkDir("../../../docs", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".md") {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, command := range runbookCommands(string(raw), binary) {
			var flags []string
			for _, match := range runbookFlagPattern.FindAllStringSubmatch(command, -1) {
				flags = append(flags, match[1])
			}
			out = append(out, documentedInvocation{doc: path, flags: flags, args: runbookArgv(command)[len(strings.Fields(binary)):]})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk docs: %v", err)
	}
	return out
}

var runbookFlagPattern = regexp.MustCompile(`(?m)(?:^|\s)-([a-z][a-z-]+)`)

// runbookCommands returns every fenced command line in doc that invokes
// binary, backslash continuations joined.
func runbookCommands(doc, binary string) []string {
	var out []string
	lines := strings.Split(doc, "\n")
	for i := 0; i < len(lines); i++ {
		if !strings.HasPrefix(strings.TrimSpace(lines[i]), binary+" ") && strings.TrimSpace(lines[i]) != binary+" \\" {
			continue
		}
		command := strings.TrimSpace(lines[i])
		for strings.HasSuffix(command, "\\") && i+1 < len(lines) {
			i++
			command = strings.TrimSuffix(command, "\\") + " " + strings.TrimSpace(lines[i])
		}
		out = append(out, command)
	}
	return out
}

// runbookArgv splits a documented shell command into its argv the way a
// POSIX shell does for the quoting runbook commands use (single and
// double quotes, no expansion).
func runbookArgv(command string) []string {
	var args []string
	var current strings.Builder
	inArg := false
	var quote rune
	for _, r := range command {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				current.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote, inArg = r, true
		case r == ' ' || r == '\t':
			if inArg {
				args = append(args, current.String())
				current.Reset()
				inArg = false
			}
		default:
			current.WriteRune(r)
			inArg = true
		}
	}
	if inArg {
		args = append(args, current.String())
	}
	return args
}

var runbookQueryAPIAddress = regexp.MustCompile(`dev-health-query-api:(\d+)`)

// A runbook that sends an operator to the query-api Service must name the
// port the chart serves it on; a wrong port passes every flag check and
// fails only at the first connect.
func TestRunbookQueryAPIPortMatchesChart(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/helm/dev-health/values.yaml")
	if err != nil {
		t.Fatalf("read chart values: %v", err)
	}
	var values struct {
		QueryAPI struct {
			Port int `yaml:"port"`
		} `yaml:"queryApi"`
	}
	if err := yaml.Unmarshal(raw, &values); err != nil || values.QueryAPI.Port == 0 {
		t.Fatalf("chart values carry no queryApi.port: %v", err)
	}
	want := fmt.Sprint(values.QueryAPI.Port)

	seen := 0
	err = filepath.WalkDir("../../../docs", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".md") {
			return err
		}
		doc, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, match := range runbookQueryAPIAddress.FindAllStringSubmatch(string(doc), -1) {
			seen++
			if match[1] != want {
				t.Errorf("%s names dev-health-query-api:%s, but the chart serves query-api on %s", path, match[1], want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk docs: %v", err)
	}
	if seen == 0 {
		t.Fatal("docs name no dev-health-query-api address")
	}
}

// The proof's -edge-url is query-api's own /graphql: the same Service and
// port the chart serves, not a different host.
func TestRunbookEdgeURLIsQueryAPIGraphQL(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/helm/dev-health/values.yaml")
	if err != nil {
		t.Fatalf("read chart values: %v", err)
	}
	var values struct {
		QueryAPI struct {
			Port int `yaml:"port"`
		} `yaml:"queryApi"`
	}
	if err := yaml.Unmarshal(raw, &values); err != nil || values.QueryAPI.Port == 0 {
		t.Fatalf("chart values carry no queryApi.port: %v", err)
	}

	documented := documentedInvocations(t, "dho goapi prove")
	if len(documented) == 0 {
		t.Fatal("docs carry no dho goapi prove invocation")
	}
	for _, invocation := range documented {
		// The real flag set reads both "-edge-url=X" and "-edge-url X". An
		// invocation that leaves it out runs against the flag's localhost
		// default, which is not query-api.
		fs, _ := registerFlags()
		fs.SetOutput(io.Discard)
		if err := fs.Parse(invocation.args); err != nil {
			t.Errorf("%s: the documented dho goapi prove command does not parse: %v", invocation.doc, err)
			continue
		}
		value, named := "", false
		fs.Visit(func(set *flag.Flag) {
			if set.Name == "edge-url" {
				value, named = set.Value.String(), true
			}
		})
		if !named {
			t.Errorf("%s: a dho goapi prove invocation names no -edge-url, so it runs against the localhost default; want http://dev-health-query-api:%d/graphql", invocation.doc, values.QueryAPI.Port)
			continue
		}
		parsed, err := url.Parse(value)
		if err != nil {
			t.Errorf("%s: -edge-url %q does not parse: %v", invocation.doc, value, err)
			continue
		}
		if parsed.Hostname() != "dev-health-query-api" || parsed.Port() != fmt.Sprint(values.QueryAPI.Port) || parsed.Path != "/graphql" {
			t.Errorf("%s: -edge-url is %q, want http://dev-health-query-api:%d/graphql", invocation.doc, value, values.QueryAPI.Port)
		}
	}
}
