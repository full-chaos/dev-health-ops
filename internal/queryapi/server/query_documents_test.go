package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	registryTestA = "query A { a }"
	registryTestB = "query B { b }"
	registryTestC = "query C { c }"
)

func refusedRegistry(t *testing.T, name string, tables [][]documentRegistration, want string) {
	t.Helper()
	current, legacy, err := buildDocumentRegistry(tables)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("%s: error %v, want one containing %q", name, err, want)
	}
	if current != nil || legacy != nil {
		t.Errorf("%s: a refused registry returned maps %v %v", name, current, legacy)
	}
}

func TestDocumentRegistryRefusesADuplicateOperation(t *testing.T) {
	refusedRegistry(t, "two tables", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA}},
		{{Operation: "b", Current: registryTestB}, {Operation: "a", Current: registryTestC}},
	}, `registration table 1 row 1: operation "a" is already registered at registration table 0 row 0`)
	refusedRegistry(t, "one table", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA}, {Operation: "a", Current: registryTestB}},
	}, `registration table 0 row 1: operation "a" is already registered at registration table 0 row 0`)
}

func TestDocumentRegistryRefusesASharedDigest(t *testing.T) {
	refusedRegistry(t, "one text under two operations", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA}, {Operation: "b", Current: registryTestA}},
	}, "digest "+digestHex(registryTestA)+" is registered for both")
	refusedRegistry(t, "a current text also in its own legacy list", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA, Legacy: []string{registryTestA}}},
	}, "legacy digest "+digestHex(registryTestA)+` of "a" is already registered for "a"`)
	refusedRegistry(t, "a legacy text equal to another operation's current one", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA, Legacy: []string{registryTestB}}},
		{{Operation: "b", Current: registryTestB}},
	}, "legacy digest "+digestHex(registryTestB)+` of "a" is already registered for "b"`)
	refusedRegistry(t, "one legacy text twice", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA, Legacy: []string{registryTestB, registryTestB}}},
	}, "legacy digest "+digestHex(registryTestB)+` of "a" is already registered for "a"`)
}

func TestDocumentRegistryRefusesAnEmptyOperationTextOrLegacyList(t *testing.T) {
	refusedRegistry(t, "an empty operation", [][]documentRegistration{
		{{Current: registryTestA}},
	}, "registration table 0 row 0: empty Operation")
	refusedRegistry(t, "an empty current text", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA}, {Operation: "b"}},
	}, `registration table 0 row 1 ("b"): empty Current text`)
	refusedRegistry(t, "a legacy list that is present but empty", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA, Legacy: []string{}}},
	}, `registration table 0 row 0 ("a"): Legacy is present but empty: drop the field`)
	refusedRegistry(t, "an empty legacy text", [][]documentRegistration{
		{{Operation: "a", Current: registryTestA, Legacy: []string{registryTestB, ""}}},
	}, `registration table 0 row 0 ("a"): Legacy[1] is an empty text`)
	refusedRegistry(t, "no operation", nil, "the registration tables hold no operation")
}

func TestDocumentRegistryKeepsLegacyOrder(t *testing.T) {
	current, legacy, err := buildDocumentRegistry([][]documentRegistration{
		{{Operation: "a", Current: registryTestA, Legacy: []string{registryTestC, registryTestB}}},
		{{Operation: "b", Current: "query B { b2 }"}},
	})
	if err != nil {
		t.Fatalf("buildDocumentRegistry: %v", err)
	}
	if want := map[string]string{"a": digestHex(registryTestA), "b": digestHex("query B { b2 }")}; !reflect.DeepEqual(current, want) {
		t.Errorf("current = %v, want %v", current, want)
	}
	if want := map[string][]string{"a": {digestHex(registryTestC), digestHex(registryTestB)}}; !reflect.DeepEqual(legacy, want) {
		t.Errorf("legacy = %v, want %v (row order, no entry for an operation with no legacy text)", legacy, want)
	}
}

// A broken table must be one named red line, and query-api must not start on it.
func TestTheProductionDocumentRegistryBuilds(t *testing.T) {
	if documentRegistryErr != nil {
		t.Fatalf("the registration tables do not build, so query-api does not start: %v", documentRegistryErr)
	}
	current, legacy, err := buildDocumentRegistry(documentRegistrationTables)
	if err != nil || len(current) == 0 || !reflect.DeepEqual(current, registeredDigestByOperation) || !reflect.DeepEqual(legacy, legacyDigestsByOperation) {
		t.Fatalf("rebuilding the tables gave %d operations, error %v; want the package maps again", len(current), err)
	}

	home := ""
	for i, table := range documentRegistrationTables {
		for j, row := range table {
			if row.Operation == "home" {
				home = fmt.Sprintf("registration table %d row %d", i, j)
			}
		}
	}
	if home == "" {
		t.Fatal("no registration table registers home")
	}
	planted := append(slices.Clone(documentRegistrationTables), []documentRegistration{{Operation: "home", Current: "query PlantedHome { home }"}})
	want := fmt.Sprintf(`registration table %d row 0: operation "home" is already registered at %s`, len(documentRegistrationTables), home)
	_, _, plantedErr := buildDocumentRegistry(planted)
	if plantedErr == nil || plantedErr.Error() != want {
		t.Fatalf("a planted second home row: error %v, want %q", plantedErr, want)
	}

	saved := documentRegistryErr
	documentRegistryErr = plantedErr
	t.Cleanup(func() { documentRegistryErr = saved })
	pgPool, err := pgxpool.New(context.Background(), "postgres://nobody:nobody@127.0.0.1:1/nonexistent")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pgPool.Close)
	handler, _, _, _, handlerErr := newQueryHandler(nopQueryClient{}, pgPool, "sha256:test-schema-digest", withIssuer)
	if handlerErr == nil || handler != nil || handlerErr.Error() != "query-api: registered documents: "+want {
		t.Fatalf("newQueryHandler over a broken registry: handler set %v, error %v; want no handler and %q", handler != nil, handlerErr, "query-api: registered documents: "+want)
	}
}

// registrydump reads the registration tables from source; buildDocumentRegistry builds the served maps at run time.
// Per operation, the current digest and the legacy digests in order must be the same on both sides.
func TestDocumentRegistryIsWhatRegistrydumpLists(t *testing.T) {
	command := exec.Command("go", "run", "./cmd/registrydump", "-dir", "internal/queryapi/server")
	command.Dir = filepath.Join("..", "..", "..")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		t.Fatalf("registrydump: %v\n%s", err, stderr.String())
	}
	var dumped []struct {
		Operation string `json:"operation"`
		Digest    string `json:"digest"`
		Legacy    bool   `json:"legacy"`
	}
	if err := json.Unmarshal(out, &dumped); err != nil {
		t.Fatalf("parse the registrydump output: %v", err)
	}
	current := map[string]string{}
	legacy := map[string][]string{}
	for _, document := range dumped {
		if document.Legacy {
			legacy[document.Operation] = append(legacy[document.Operation], document.Digest)
			continue
		}
		if _, dup := current[document.Operation]; dup {
			t.Fatalf("registrydump lists two current texts for %q", document.Operation)
		}
		current[document.Operation] = document.Digest
	}
	if len(current) == 0 {
		t.Fatal("registrydump listed no operation")
	}

	operations := map[string]bool{}
	for operation := range current {
		operations[operation] = true
	}
	for operation := range registeredDigestByOperation {
		operations[operation] = true
	}
	for operation := range legacy {
		operations[operation] = true
	}
	for operation := range legacyDigestsByOperation {
		operations[operation] = true
	}
	for _, operation := range slices.Sorted(maps.Keys(operations)) {
		if current[operation] != registeredDigestByOperation[operation] {
			t.Errorf("%q: registrydump lists the current digest %q, query-api serves %q", operation, current[operation], registeredDigestByOperation[operation])
		}
		if !slices.Equal(legacy[operation], legacyDigestsByOperation[operation]) {
			t.Errorf("%q: registrydump lists the legacy digests %v, query-api accepts %v", operation, legacy[operation], legacyDigestsByOperation[operation])
		}
	}
}
