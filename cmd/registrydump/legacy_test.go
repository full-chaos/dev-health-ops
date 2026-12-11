package main

import (
	"strings"
	"testing"
)

// CHAOS-8000: a legacy text is a registered*Document const named in a row's Legacy list; registrydump lists it after
// its operation's current text, marked legacy, in the order of the list.
const legacyHappySrc = `package server

const registeredFooDocument = "query Foo { foo new }"
const registeredFooV1Document = "query Foo { foo }"
const registeredBarDocument = "query Bar { bar }"

var routeDocumentRegistrations = []documentRegistration{
	{Operation: "Foo", Current: registeredFooDocument, Legacy: []string{registeredFooV1Document}},
	{Operation: "Bar", Current: registeredBarDocument},
}

var documentRegistrationTables = [][]documentRegistration{routeDocumentRegistrations}
`

func TestEnumerate_LegacyTextIsListedAfterTheCurrentOneAndMarked(t *testing.T) {
	docs, err := enumerate(writeFixture(t, legacyHappySrc))
	if err != nil {
		t.Fatalf("enumerate: %v", err)
	}
	if len(docs) != 3 {
		t.Fatalf("got %d documents, want 3: %+v", len(docs), docs)
	}
	// Bar, then Foo's current text, then Foo's legacy text.
	if docs[0].Operation != "Bar" || docs[0].Legacy {
		t.Errorf("docs[0] = %+v, want the current Bar", docs[0])
	}
	if docs[1].Operation != "Foo" || docs[1].Legacy || docs[1].ConstName != "registeredFooDocument" {
		t.Errorf("docs[1] = %+v, want the current Foo", docs[1])
	}
	if docs[2].Operation != "Foo" || !docs[2].Legacy || docs[2].ConstName != "registeredFooV1Document" {
		t.Errorf("docs[2] = %+v, want the legacy Foo", docs[2])
	}
	if docs[1].Digest == docs[2].Digest {
		t.Errorf("current and legacy Foo share digest %s", docs[1].Digest)
	}
}

func TestEnumerate_LegacyOrderIsTheRowOrder(t *testing.T) {
	src := strings.Replace(legacyHappySrc, "Legacy: []string{registeredFooV1Document}", "Legacy: []string{registeredFooV2Document, registeredFooV1Document}", 1)
	src = strings.Replace(src, "const registeredBarDocument", "const registeredFooV2Document = \"query Foo { foo v2 }\"\nconst registeredBarDocument", 1)
	docs, err := enumerate(writeFixture(t, src))
	if err != nil {
		t.Fatalf("enumerate: %v", err)
	}
	var got []string
	for _, d := range docs {
		got = append(got, d.ConstName)
	}
	want := "registeredBarDocument registeredFooDocument registeredFooV2Document registeredFooV1Document"
	if strings.Join(got, " ") != want {
		t.Fatalf("order %v, want %s", got, want)
	}
}

func TestEnumerate_NoLegacyFieldIsFine(t *testing.T) {
	src := strings.Replace(legacyHappySrc, ", Legacy: []string{registeredFooV1Document}", "", 1)
	src = strings.Replace(src, `const registeredFooV1Document = "query Foo { foo }"`, "", 1)
	docs, err := enumerate(writeFixture(t, src))
	if err != nil {
		t.Fatalf("enumerate: %v", err)
	}
	if len(docs) != 2 {
		t.Fatalf("got %d documents, want 2: %+v", len(docs), docs)
	}
	for _, d := range docs {
		if d.Legacy {
			t.Errorf("%+v is marked legacy with no Legacy field", d)
		}
	}
}

func TestEnumerate_LegacyRefusals(t *testing.T) {
	cases := map[string]struct {
		mutate func(string) string
		want   string
	}{
		"a legacy list that is present but empty": {
			func(s string) string {
				return strings.Replace(s, "[]string{registeredFooV1Document}", "[]string{}", 1)
			},
			"Legacy is present but empty",
		},
		"an element that is not a bare const": {
			func(s string) string {
				return strings.Replace(s, "[]string{registeredFooV1Document}", `[]string{"abc"}`, 1)
			},
			"not a bare identifier",
		},
		"a const named both current and legacy": {
			func(s string) string {
				return strings.Replace(s, "[]string{registeredFooV1Document}", "[]string{registeredFooDocument}", 1)
			},
			"already names",
		},
		"a legacy text with the same digest as another document": {
			func(s string) string {
				return strings.Replace(s, `const registeredFooV1Document = "query Foo { foo }"`, `const registeredFooV1Document = "query Bar { bar }"`, 1)
			},
			"already registered for",
		},
		"a legacy const that does not exist": {
			func(s string) string {
				return strings.Replace(s, "[]string{registeredFooV1Document}", "[]string{registeredNopeDocument}", 1)
			},
			"not found among registered",
		},
		"one const in two rows": {
			func(s string) string {
				return strings.Replace(s, "Current: registeredBarDocument}", "Current: registeredBarDocument, Legacy: []string{registeredFooV1Document}}", 1)
			},
			"already names",
		},
		"a const left unreferenced": {
			func(s string) string {
				return strings.Replace(s, ", Legacy: []string{registeredFooV1Document}", "", 1)
			},
			"no registration row names",
		},
		"an unknown field": {
			func(s string) string {
				return strings.Replace(s, "Legacy: []string{", "Older: []string{", 1)
			},
			"unknown field Older",
		},
		"a legacy list that is not a []string literal": {
			func(s string) string {
				return strings.Replace(s, "[]string{registeredFooV1Document}", "fooLegacy()", 1)
			},
			"Legacy is not a []string literal",
		},
	}
	for name, c := range cases {
		_, err := enumerate(writeFixture(t, c.mutate(legacyHappySrc)))
		if err == nil {
			t.Errorf("%s: enumerate succeeded, want an error containing %q", name, c.want)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %q does not contain %q", name, err, c.want)
		}
	}
}
