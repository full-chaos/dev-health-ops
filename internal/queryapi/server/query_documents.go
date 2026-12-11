package server

import "fmt"

// documentRegistration is one served operation: its current registered text and the texts it accepted before
// (CHAOS-8000 dual accept), in the order legacyDigestsByOperation lists their digests. Current and each Legacy
// element name a registered*Document const: cmd/registrydump reads these tables from source.
type documentRegistration struct {
	Operation string
	Current   string
	Legacy    []string
}

// Each family file query_documents_<family>.go declares its registration table after its documents: one row per
// served operation, keyed and on one line, never written after its declaration; each Legacy list keeps the order
// of the texts it accepted before (CHAOS-8000 dual accept).
//
// documentRegistrationTables lists every registration table, and only those. cmd/registrydump refuses a table
// missing here and any write to a table, or to the maps built from them, after its declaration.
var documentRegistrationTables = [][]documentRegistration{
	featureFlagDocumentRegistrations,
	codeHealthDocumentRegistrations,
	operatingReviewDocumentRegistrations,
	homeDocumentRegistrations,
	workGraphDocumentRegistrations,
	investmentDocumentRegistrations,
	forecastDocumentRegistrations,
	testOpsDocumentRegistrations,
	aiDocumentRegistrations,
	reportDocumentRegistrations,
	securityDocumentRegistrations,
	dataHealthDocumentRegistrations,
	productTelemetryDocumentRegistrations,
}

// A broken table leaves both maps nil and documentRegistryErr set: newQueryHandlerWithEdge returns that error, so
// query-api does not start. It is not a panic, which would stop every test binary of the package with no cell name.
var registeredDigestByOperation, legacyDigestsByOperation, documentRegistryErr = buildDocumentRegistry(documentRegistrationTables)

// buildDocumentRegistry returns operation -> current digest and operation -> legacy digests (row order; no entry for
// an operation with no legacy text). It refuses an empty Operation or text, a Legacy list that is present but empty,
// an operation registered twice and a digest shared by two texts.
func buildDocumentRegistry(tables [][]documentRegistration) (map[string]string, map[string][]string, error) {
	current := map[string]string{}
	legacy := map[string][]string{}
	rowOf := map[string]string{}
	for i, table := range tables {
		for j, row := range table {
			at := fmt.Sprintf("registration table %d row %d", i, j)
			if row.Operation == "" {
				return nil, nil, fmt.Errorf("%s: empty Operation", at)
			}
			if first, dup := rowOf[row.Operation]; dup {
				return nil, nil, fmt.Errorf("%s: operation %q is already registered at %s", at, row.Operation, first)
			}
			rowOf[row.Operation] = at
			if row.Current == "" {
				return nil, nil, fmt.Errorf("%s (%q): empty Current text", at, row.Operation)
			}
			if row.Legacy != nil && len(row.Legacy) == 0 {
				return nil, nil, fmt.Errorf("%s (%q): Legacy is present but empty: drop the field", at, row.Operation)
			}
			current[row.Operation] = digestHex(row.Current)
			for k, text := range row.Legacy {
				if text == "" {
					return nil, nil, fmt.Errorf("%s (%q): Legacy[%d] is an empty text", at, row.Operation, k)
				}
				legacy[row.Operation] = append(legacy[row.Operation], digestHex(text))
			}
		}
	}
	if len(current) == 0 {
		return nil, nil, fmt.Errorf("the registration tables hold no operation")
	}
	if _, err := buildOperationByDigest(current, legacy); err != nil {
		return nil, nil, err
	}
	return current, legacy, nil
}
