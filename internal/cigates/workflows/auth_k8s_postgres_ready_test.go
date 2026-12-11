package workflows_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The postgres image's entrypoint runs initdb scripts on a temporary server that listens on the unix
// socket only. A probe that uses the socket reports Ready while that server is still starting up or
// restarting, and the proof's first psql fails with "the database system is starting up". The probe
// must go over TCP, which only the real server opens.
func TestAuthK8sProofPostgresReadinessProbeUsesTCP(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "auth_k8s", "postgres.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if v := authPostgresProbeViolations(decodeDocs(t, raw)); len(v) != 0 {
		t.Error(strings.Join(v, "\n"))
	}
}

func decodeDocs(t *testing.T, raw []byte) []yamlMap {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var docs []yamlMap
	for {
		var doc yamlMap
		if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
			return docs
		} else if err != nil {
			t.Fatalf("parse ci/auth_k8s/postgres.yaml: %v", err)
		}
		docs = append(docs, doc)
	}
}

// authPostgresProbeViolations checks the readiness probe of the postgres container of the auth-postgres Deployment (the one the proof waits on).
func authPostgresProbeViolations(docs []yamlMap) []string {
	var deployments []yamlMap
	for _, doc := range docs {
		if doc["kind"] == "Deployment" && asString(asMap(doc["metadata"])["name"]) == "auth-postgres" {
			deployments = append(deployments, doc)
		}
	}
	if len(deployments) != 1 {
		return []string{fmt.Sprintf("found %d Deployments named auth-postgres, want exactly 1", len(deployments))}
	}
	var postgres []yamlMap
	for _, c := range asList(asMap(asMap(asMap(deployments[0]["spec"])["template"])["spec"])["containers"]) {
		if asMap(c)["name"] == "postgres" {
			postgres = append(postgres, asMap(c))
		}
	}
	if len(postgres) != 1 {
		return []string{fmt.Sprintf("found %d containers named postgres in auth-postgres, want exactly 1", len(postgres))}
	}
	command := asList(asMap(asMap(postgres[0]["readinessProbe"])["exec"])["command"])
	if len(command) == 0 || command[0] != "pg_isready" {
		return []string{"the proof's postgres container has no pg_isready readiness probe"}
	}
	at := slices.Index(command[1:], any("-h")) + 1
	if at < 1 || at+1 >= len(command) || command[at+1] != "127.0.0.1" {
		return []string{fmt.Sprintf("readiness probe %v uses the unix socket, which the init-time server also answers", command)}
	}
	return nil
}

func TestAuthK8sProofPostgresProbeGuardFiresPerPlantedDefect(t *testing.T) {
	const head = "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: %s}\nspec:\n  template:\n    spec:\n      containers:\n        - name: postgres\n"
	probe := func(cmd string) string {
		return "          readinessProbe:\n            exec: {command: " + cmd + "}\n"
	}
	for _, tc := range []struct{ name, manifest, want string }{
		{"pg_isready only a later argument, no -h of its own", fmt.Sprintf(head, "auth-postgres") + probe("[sh, -c, pg_isready, --, -h, 127.0.0.1]"), "no pg_isready readiness probe"},
		{"auth-postgres has no probe, a later Deployment has one", fmt.Sprintf(head, "auth-postgres") + "---\n" + fmt.Sprintf(head, "auth-postgres-secondary") + probe("[pg_isready, -h, 127.0.0.1]"), "no pg_isready readiness probe"},
		{"two auth-postgres Deployments, the second with a renamed container and no probe", fmt.Sprintf(head, "auth-postgres") + probe("[pg_isready, -h, 127.0.0.1]") + "---\n" + strings.Replace(fmt.Sprintf(head, "auth-postgres"), "name: postgres", "name: sidecar", 1), "2 Deployments named auth-postgres"},
		{"one Deployment with two postgres containers", fmt.Sprintf(head, "auth-postgres") + probe("[pg_isready, -h, 127.0.0.1]") + "        - name: postgres\n", "2 containers named postgres"},
		{"-h without the loopback address", fmt.Sprintf(head, "auth-postgres") + probe("[pg_isready, -h, -U, 127.0.0.1]"), "uses the unix socket"},
	} {
		got := strings.Join(authPostgresProbeViolations(decodeDocs(t, []byte(tc.manifest))), "\n")
		if !strings.Contains(got, tc.want) {
			t.Errorf("%s: want a violation naming %q, got %q", tc.name, tc.want, got)
		}
	}
}
