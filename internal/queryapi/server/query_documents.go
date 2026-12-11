package server

// documentRegistration is one served operation: its current registered text and the texts it accepted before
// (CHAOS-8000 dual accept), in the order legacyDigestsByOperation lists their digests. Current and each Legacy
// element name a registered*Document const: cmd/registrydump reads these tables from source.
type documentRegistration struct {
	Operation string
	Current   string
	Legacy    []string
}

var documentRegistrationTables [][]documentRegistration

var registeredDigestByOperation, _, documentRegistryErr = buildDocumentRegistry(documentRegistrationTables)

func buildDocumentRegistry(tables [][]documentRegistration) (map[string]string, map[string][]string, error) {
	return nil, nil, nil
}
