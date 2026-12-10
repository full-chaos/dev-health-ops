package workflows_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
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
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var command []any
	for {
		var doc yamlMap
		if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("parse ci/auth_k8s/postgres.yaml: %v", err)
		}
		if doc["kind"] != "Deployment" {
			continue
		}
		podSpec := asMap(asMap(asMap(doc["spec"])["template"])["spec"])
		for _, c := range asList(podSpec["containers"]) {
			if asMap(c)["name"] == "postgres" {
				command = asList(asMap(asMap(asMap(c)["readinessProbe"])["exec"])["command"])
			}
		}
	}
	if !slices.Contains(command, any("pg_isready")) {
		t.Fatal("the proof's postgres container has no pg_isready readiness probe")
	}
	at := slices.Index(command, any("-h"))
	if at < 0 || at+1 >= len(command) || command[at+1] != "127.0.0.1" {
		t.Errorf("readiness probe %v uses the unix socket, which the init-time server also answers", command)
	}
}
