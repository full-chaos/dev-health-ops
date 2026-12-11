package main

import "testing"

// A bracketed host is validated as an IP address by the one URL splitter every docs check uses (CHAOS-15213 slice C1):
// a valid one is a link to another site, an unclosed or invalid one is refused. validate-publication, the built-site link
// check and the search acceptance check used to refuse a valid bracketed host.
func TestDocsChecksValidateABracketedHost(t *testing.T) {
	page := func(body string) map[string]string { return map[string]string{"site/index.html": dcPage(body)} }
	for _, r := range []dcRow{
		{name: "links valid bracketed host", files: page(`<a href="//[::1]/x">1</a>`), args: dcLinksArgs("--site-dir", "site"), rc: 0, out: "Built-site link check passed"},
		{name: "links unclosed bracketed host", files: page(`<a href="//[::1/x">1</a>`), args: dcLinksArgs("--site-dir", "site"), rc: 1, err: "Invalid IPv6 URL"},
		{name: "links bracketed host that is no address", files: page(`<a href="//[zz]/x">1</a>`), args: dcLinksArgs("--site-dir", "site"), rc: 1, err: "ValueError"},
		{name: "search document location with a valid bracketed host", files: dcSearchFiles(`{"docs": [{"location": "//[::1]/x", "title": "t"}]}`, dcOKQuery), args: dcSearchArgs, rc: 1, out: "top=/x/"},
		{name: "search expected with a valid bracketed host", files: dcSearchFiles(dcIndexJSON, `{"queries": [{"query": "alpha", "expected": "//[::1]/x"}]}`), args: dcSearchArgs, rc: 1, out: "expected /x/"},
	} {
		t.Run(r.name, func(t *testing.T) { dcRunRow(t, r) })
	}
	t.Run("validate-publication valid bracketed host", func(t *testing.T) {
		pubRunRow(t, pubRow{name: "x", files: pubPage("[a](//[::1]/x)\n"), rc: 0, out: "Validated"})
	})
}
