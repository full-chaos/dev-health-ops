package docstools

import (
	"bufio"
	"os"
	"path/filepath"
	"testing"
)

// Rows of the helper corpora, one JSON object per line as in testdata/helpers/*.jsonl. Each row was recorded from
// Python 3.14.7 and picked so that the rows of a table together run every statement of the helper that the whole
// recorded corpus ran. A name without a table here is read from testdata/helpers/<name>.jsonl.
func helperTable(name string) ([]string, bool) {
	switch name {
	case "urlsplit":
		return helperRowsURLSplit, true
	case "unquote":
		return helperRowsUnquote, true
	case "unescape":
		return helperRowsUnescape, true
	case "lower":
		return helperRowsLower, true
	case "title":
		return helperRowsTitle, true
	case "floatrepr":
		return helperRowsFloatRepr, true
	case "csvrow":
		return helperRowsCSVRow, true
	case "csvwrite":
		return helperRowsCSVWrite, true
	case "csvrows":
		return helperRowsCSVRows, true
	case "sortkeys":
		return helperRowsSortKeys, true
	case "flattennav":
		return helperRowsFlattenNav, true
	case "htmlevents":
		return helperRowsHTMLEvents, true
	case "a11yaudit":
		return helperRowsA11yAudit, true
	case "tabindex":
		return helperRowsTabindex, true
	case "utf8err":
		return helperRowsUTF8Err, true
	}
	return nil, false
}

func helperLines(t *testing.T, name string) []string {
	t.Helper()
	if rows, ok := helperTable(name); ok {
		return rows
	}
	f, err := os.Open(filepath.Join("testdata", "helpers", name+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<24), 1<<24)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	return lines
}

var helperRowsURLSplit = []string{
	`{"in": "//[::1]", "out": ["", "[::1]", "", "", ""]}`,
	`{"in": "", "out": ["", "", "", "", ""]}`,
	`{"in": " ", "out": ["", "", "", "", ""]}`,
	`{"in": "#", "out": ["", "", "", "", ""]}`,
	`{"in": "%20x-y.zindex.html./x]/", "out": ["", "", "%20x-y.zindex.html./x]/", "", ""]}`,
	`{"in": "//", "out": ["", "", "", "", ""]}`,
	`{"in": "//#", "out": ["", "", "", "", ""]}`,
	`{"in": "//:", "out": ["", ":", "", "", ""]}`,
	`{"in": "//[", "err": "Invalid IPv6 URL"}`,
	`{"in": "//[::1]b/c ", "err": "Invalid IPv6 URL"}`,
	`{"in": "//\u00e9", "out": ["", "\u00e9", "", "", ""]}`,
	`{"in": "//\u3000", "out": ["", "\u3000", "", "", ""]}`,
	`{"in": "//\u3000[::1]", "err": "Invalid IPv6 URL"}`,
	`{"in": "//\uff03", "err": "netloc '\uff03' contains invalid characters under NFKC normalization"}`,
	`{"in": "1a\n%zz%zz", "out": ["", "", "1a%zz%zz", "", ""]}`,
	`{"in": "?", "out": ["", "", "", "", ""]}`,
	`{"in": "]\u0000@mailtohost:80%zz", "out": ["", "", "]\u0000@mailtohost:80%zz", "", ""]}`,
	`{"in": "a b:", "out": ["", "", "a b:", "", ""]}`,
	`{"in": "a:", "out": ["a", "", "", "", ""]}`,
	`{"in": "mailto\u0000", "out": ["", "", "mailto\u0000", "", ""]}`,
	`{"in": "\u00e9x]", "out": ["", "", "\u00e9x]", "", ""]}`,
}

var helperRowsUnquote = []string{
	`{"in": " ", "out": " "}`,
	`{"in": "%", "out": "%"}`,
	`{"in": "%%%", "out": "%%%"}`,
	`{"in": "%25", "out": "%"}`,
	`{"in": "%25%a9%c0%af", "out": "%\ufffd\ufffd\ufffd"}`,
	`{"in": "%2a", "out": "*"}`,
	`{"in": "%80", "out": "\ufffd"}`,
	`{"in": "%80\u20ac%e0%80%80%0a%25%c0%af", "out": "\ufffd\u20ac\ufffd\ufffd\ufffd\n%\ufffd\ufffd"}`,
	`{"in": "%E2%82%AC", "out": "\u20ac"}`,
	`{"in": "%c3", "out": "\ufffd"}`,
	`{"in": "%c3%", "out": "\ufffd%"}`,
	`{"in": "%c3%2525", "out": "\ufffd%25"}`,
	`{"in": "%e0%80%80", "out": "\ufffd\ufffd\ufffd"}`,
	`{"in": "%e2", "out": "\ufffd"}`,
	`{"in": "%e2%82", "out": "\ufffd"}`,
	`{"in": "%ed%a0%80", "out": "\ufffd\ufffd\ufffd"}`,
	`{"in": "%f0%9f%98", "out": "\ufffd"}`,
	`{"in": "%f0%9f%98%80%82%zz", "out": "\ud83d\ude00\ufffd%zz"}`,
	`{"in": "%\u00e9", "out": "%\u00e9"}`,
	`{"in": "+%f0%9f%98", "out": "+\ufffd"}`,
}

var helperRowsUnescape = []string{
	`{"in": " ", "out": " "}`,
	`{"in": "&", "out": "&"}`,
	`{"in": "&#065", "out": "A"}`,
	`{"in": "&#1", "out": ""}`,
	`{"in": "&#X41", "out": "A"}`,
	`{"in": "&1", "out": "&1"}`,
	`{"in": "&GT", "out": ">"}`,
	`{"in": "&SquareSubset;1", "out": "\u228f1"}`,
	`{"in": "&gopf;1", "out": "\ud835\udd581"}`,
	`{"in": "&nGt;", "out": "\u226b\u20d2"}`,
	`{"in": "&questeq;", "out": "\u225f"}`,
	`{"in": ";\u00e94", "out": ";\u00e94"}`,
	`{"in": "x&Vopf;&Vopf;", "out": "x\ud835\udd4d\ud835\udd4d"}`,
}

var helperRowsLower = []string{
	`{"in": " ", "out": " "}`,
	`{"in": " \u03a3", "out": " \u03c3"}`,
	`{"in": "'\u03a3", "out": "'\u03c3"}`,
	`{"in": "1a\u03a3A", "out": "1a\u03c3a"}`,
	`{"in": "1a\u03c2\u1c8a\u0130_:\u1f88", "out": "1a\u03c2\u1c8ai\u0307_:\u1f80"}`,
	`{"in": "A\u03a3-':", "out": "a\u03c2-':"}`,
	`{"in": "\u00aa", "out": "\u00aa"}`,
	`{"in": "\u00aa\u0131\u01c5_", "out": "\u00aa\u0131\u01c6_"}`,
	`{"in": "\u01c5", "out": "\u01c6"}`,
	`{"in": "\u01c5\u00df\u1c8aa\u1e9e:\u24d0\u02b0", "out": "\u01c6\u00df\u1c8aa\u00df:\u24d0\u02b0"}`,
	`{"in": "\u03a3", "out": "\u03c3"}`,
	`{"in": "\u03c2\u03c2", "out": "\u03c2\u03c2"}`,
	`{"in": "\u03c3\u03a3'", "out": "\u03c3\u03c2'"}`,
	`{"in": "\u200d\u3000\u1c8a\u24d0\u00b7", "out": "\u200d\u3000\u1c8a\u24d0\u00b7"}`,
}

var helperRowsTitle = []string{
	`{"in": "", "out": ""}`,
	`{"in": " ", "out": " "}`,
	`{"in": "Af", "out": "Af"}`,
	`{"in": "DS", "out": "Ds"}`,
	`{"in": "Q\u189cCs\u114f\u133cy", "out": "Q\u189cCs\u114f\u133cY"}`,
	`{"in": "a", "out": "A"}`,
	`{"in": "jHr\u0d3aH", "out": "Jhr\u0d3aH"}`,
	`{"in": "\u02ffj", "out": "\u02ffJ"}`,
	`{"in": "\u0391\u03a3", "out": "\u0391\u03c2"}`,
	`{"in": "\u0391\u03a3.", "out": "\u0391\u03c2."}`,
	`{"in": "\u0391\u03a3\u0391", "out": "\u0391\u03c3\u03b1"}`,
	`{"in": "\u1326aPZko\u0d93\ud833\udd47", "out": "\u1326Apzko\u0d93\ud833\udd47"}`,
	`{"in": "\u2359n", "out": "\u2359N"}`,
}

var helperRowsFloatRepr = []string{
	`{"in": "0.0", "out": "0.0"}`,
	`{"in": "-0.0", "out": "-0.0"}`,
	`{"in": "1.0", "out": "1.0"}`,
	`{"in": "0.5", "out": "0.5"}`,
	`{"in": "2.7", "out": "2.7"}`,
	`{"in": "1e+16", "out": "1e+16"}`,
	`{"in": "1.5e+300", "out": "1.5e+300"}`,
	`{"in": "6.853493695842187e+25", "out": "6.853493695842187e+25"}`,
	`{"in": "3.0210385664943364e-28", "out": "3.0210385664943364e-28"}`,
	`{"in": "-8367619351415.9", "out": "-8367619351415.9"}`,
	`{"in": "0.038165252142469575", "out": "0.038165252142469575"}`,
	`{"in": "7.462035195003983e+17", "out": "7.462035195003983e+17"}`,
	`{"in": "195896028901.8097", "out": "195896028901.8097"}`,
}

var helperRowsCSVRow = []string{
	`{"in": [""], "out": "\"\"\r\n"}`,
	`{"in": [";"], "out": ";\r\n"}`,
	`{"in": ["#", "b c", "\""], "out": "#\tb c\t\"\"\"\"\r\n"}`,
	`{"in": ["\u00e9", "x\ty", "a\"b'"], "out": "\u00e9\t\"x\ty\"\t\"a\"\"b'\"\r\n"}`,
	`{"in": [";", ",", "#;", " ", "'", "'"], "out": ";\t,\t#;\t \t'\t'\r\n"}`,
	`{"in": [";", "\n'", "b c", "a"], "out": ";\t\"\n'\"\tb c\ta\r\n"}`,
	`{"in": ["a", "\t", "\r\na\"b", "\\\\", "\u00e9", "#\u00e9"], "out": "a\t\"\t\"\t\"\r\na\"\"b\"\t\\\\\t\u00e9\t#\u00e9\r\n"}`,
}

var helperRowsCSVWrite = []string{
	`{"in": ["'"], "out": "'\n"}`,
	`{"in": [""], "out": "\"\"\n"}`,
	`{"in": ["\"", "", "a b", "\u00e9"], "out": "\"\"\"\"\t\ta b\t\u00e9\n"}`,
	`{"in": ["a ", "#", "\u00e9"], "out": "a \t#\t\u00e9\n"}`,
	`{"in": ["", "\u0085"], "out": "\t\u0085\n"}`,
	`{"in": ["a\"b"], "out": "\"a\"\"b\"\n"}`,
	`{"in": ["\u2028", "x\ty\"z\nw", " a"], "out": "\u2028\t\"x\ty\"\"z\nw\"\t a\n"}`,
}

var helperRowsCSVRows = []string{
	`{"in": "", "out": []}`,
	`{"in": "\t", "out": []}`,
	`{"in": "\t\n\"a\"", "out": [{"": null}]}`,
	`{"in": "\t\r\n", "out": []}`,
	`{"in": "\t\u00e9\t\n\"\t", "out": [{"": null, "\u00e9": null}]}`,
	`{"in": "\n", "out": []}`,
	`{"in": "\n\r", "out": []}`,
	`{"in": "\r", "out": []}`,
	`{"in": "\r\n", "out": []}`,
	`{"in": " ", "out": []}`,
	`{"in": " \t", "out": []}`,
	`{"in": " b", "out": []}`,
	`{"in": " kindbsource_path\u0000a\"\"", "out": []}`,
	`{"in": "\"", "out": []}`,
	`{"in": "\"\"", "out": []}`,
	`{"in": "\"\"\r\nb", "out": [{"": "b"}]}`,
	`{"in": "\"\"\"", "out": []}`,
	`{"in": "\"\"b", "out": []}`,
	`{"in": "\"a\"\t", "out": []}`,
	`{"in": "\"a\"\"\"\n", "out": []}`,
	`{"in": "\"b", "out": []}`,
	`{"in": "\"kindkind\"a\"\ntarget_path\u0000", "out": [{"kindkinda\"": "target_path\u0000"}]}`,
	`{"in": "a\r", "out": []}`,
	`{"in": "kind\"\"", "out": []}`,
	`{"in": "url\rkindsource_path\"\r\n\ufeff\"\turl\"a\"", "out": [{"url": "kindsource_path\""}, {"url": "\ufeff\"", "\u0000None": ["url\"a\""]}]}`,
}

var helperRowsSortKeys = []string{
	`{"in": ["d", "a"], "out": ""}`,
	`{"in": [null, "a"], "out": "'<' not supported between instances of 'str' and 'NoneType'"}`,
	`{"in": ["a", "a", "a"], "out": ""}`,
	`{"in": ["c", "d", null], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["b", "c", "a", "c"], "out": ""}`,
	`{"in": ["e", "c", "d", null, "e"], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["d", "c", "b", null, "e", "d"], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["e", "a", "c", "a", "a", "c", "a"], "out": ""}`,
	`{"in": ["e", "d", "a", "b", "c", "e", "d", "e", "b"], "out": ""}`,
	`{"in": ["b", "b", "b", "c", "c", "c", "d", "d", "d", "e", "e", "e", null], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["e", "a", "c", "b", null, null, "b", "d", "d", "c", "e", "e", "d", "c", "b", "c", "b", "d", "a", "b", "c", "c", "a", "b"], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["e", "e", "a", "d", "e", "d", "a", "e", "e", "b", "e", "d", "d", "e", "a", "d", "a", "b", "a", "d", "a", "b", "d", "e", "b", "b", "a", "e", "c", "c", "b", "d", "e", "d", "a", "d"], "out": ""}`,
	`{"in": ["a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "a", "b", "b", "b", "b", "b", "b", "b", "c", "c", "c", "c", "c", "c", "c", "c", "c", "d", "d", "e", "e", "e", "e", "e", "e", "e", "e", "e", "e", "e", "e", null], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["d", "d", "d", "c", "d", "a", "a", "c", "c", "c", "c", "e", "a", "c", "d", "e", "c", "a", "c", "e", "b", "d", "d", "e", "a", "a", "c", "c", "a", "c", "c", "e", "c", "c", "d", "d", "a", "e", null, "c", "d", "a", "e", "a", "d", "e", "c", "d", "e", "a", "a", "d", "b", "a", "e", "e", "c", "d"], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
	`{"in": ["a", "d", "c", "a", "d", "c", "e", "c", "c", "b", "d", "e", "a", "a", "d", "a", "e", "a", "c", "c", "a", "c", "d", "d", "a", "e", "b", "d", "d", "d", "d", "a", "d", "c", "d", "b", "a", "a", "d", "b", "b", "d", "a", "e", "c", "e", "b", "d", "a", "b", "e", "a", "c", "b", "a", "d", "c", "e", "c", "d", "c", "a", "b", "e"], "out": ""}`,
	`{"in": ["a", "e", "a", "b", "d", "c", "b", "b", "b", "e", "b", "d", "a", "d", "b", "c", "a", "a", "c", "d", "d", "a", "b", "c", "d", "c", "e", "b", "b", "e", "d", "d", "d", "c", "e", "c", "a", "c", "c", "a", "a", "d", "b", "c", "c", "b", "e", "d", "a", "e", "e", "b", "b", "c", "a", "e", "c", "c", "d", "e", "e", "e", "c", null], "out": "'<' not supported between instances of 'NoneType' and 'str'"}`,
}

var helperRowsFlattenNav = []string{
	`{"in": "a: b.md", "out": [["b.md", "a", "a"]]}`,
	`{"in": "[]", "out": []}`,
	`{"in": "{}", "out": []}`,
	`{"in": "~", "out": []}`,
	`{"in": "5", "out": []}`,
	`{"in": "1.5", "out": []}`,
	`{"in": "true", "out": []}`,
	`{"in": "- 1: a.md\n- 2.5: b.md\n- true: c.md\n- ~: d.md\n- 2020-01-02: e.md\n", "out": [["a.md", "1", "1"], ["b.md", "2.5", "2.5"], ["c.md", "True", "True"], ["d.md", "None", "None"], ["e.md", "2020-01-02", "2020-01-02"]]}`,
	`{"in": "- !!binary YQ==: a.md\n", "out": [["a.md", "b'a'", "b'a'"]]}`,
	`{"in": "- 0x10: a.md\n- 1e3: b.md\n- .inf: c.md\n- .nan: d.md\n", "out": [["a.md", "16", "16"], ["b.md", "1e3", "1e3"], ["c.md", "inf", "inf"], ["d.md", "nan", "nan"]]}`,
	`{"in": "- ? [a]\n  : b.md\n", "err": "yaml.constructor.ConstructorError: while constructing a mapping"}`,
	`{"in": "- a: [1, 2, b.md]\n- c: {d: e.md}\n", "out": [["b.md", "a", "a"], ["e.md", "d", "c > d"]]}`,
	`{"in": "- a: 5\n- b: ~\n- c: [~]\n- d: {}\n", "out": []}`,
	`{"in": "- !!omap [a: x.md]\n", "out": []}`,
	`{"in": "- !!set {a}\n", "out": []}`,
	`{"in": "- !!str 5\n", "out": [["5", "5", "5"]]}`,
	`{"in": "- '\u00e9': \u00fc.md\n- \"\u65e5\u672c\": \u8a9e.md\n", "out": [["\u00fc.md", "\u00e9", "\u00e9"], ["\u8a9e.md", "\u65e5\u672c", "\u65e5\u672c"]]}`,
	`{"in": "- 2001-12-14T21:59:43.10-05:00: a.md\n- !!timestamp 2001-01-01 00:00:00: b.md\n", "out": [["a.md", "2001-12-14 21:59:43.100000-05:00", "2001-12-14 21:59:43.100000-05:00"], ["b.md", "2001-01-01 00:00:00", "2001-01-01 00:00:00"]]}`,
	`{"in": "- 12345678901234567890: a.md\n", "out": [["a.md", "12345678901234567890", "12345678901234567890"]]}`,
	`{"in": "- -0.0: a.md\n- 0.0: b.md\n- 1e22: c.md\n- 1e-7: d.md\n", "out": [["a.md", "-0.0", "-0.0"], ["b.md", "0.0", "0.0"], ["c.md", "1e22", "1e22"], ["d.md", "1e-7", "1e-7"]]}`,
	`{"in": "- 'a  b':   x.md\n", "out": [["x.md", "a  b", "a  b"]]}`,
	`{"in": "'''q''': a.md\n", "out": [["a.md", "'q'", "'q'"]]}`,
	`{"in": "'0x10':\n  A:\n  - '2.5': /e.md\n    'true': a.md\n'1': Z/idx/index.md\nb c:\n  A:\n  - index.md\n  - - a.md\n    - /e.md\n    - b/c-d.md\n  - a.md\n  '~':\n  - index.md\n  - - /e.md\n    - a.md\n  - index.md\n  \u00e9:\n  - - index.md\n    - x y.md\n", "out": [["e.md", "2.5", "0x10 > A > 2.5"], ["a.md", "true", "0x10 > A > true"], ["Z/idx/index.md", "1", "1"], ["index.md", "A", "b c > A"], ["a.md", "A", "b c > A"], ["e.md", "A", "b c > A"], ["b/c-d.md", "A", "b c > A"], ["a.md", "A", "b c > A"], ["index.md", "~", "b c > ~"], ["e.md", "~", "b c > ~"], ["a.md", "~", "b c > ~"], ["index.md", "~", "b c > ~"], ["index.md", "\u00e9", "b c > \u00e9"], ["x y.md", "\u00e9", "b c > \u00e9"]]}`,
	`{"in": "'2.5': index.md\n'true':\n  '2.5':\n  - /e.md\n  b c:\n  - '2.5': x y.md\n    A: \u00e9.md\n  - '2.5': /e.md\n    'yes': x y.md\n  - x y.md\n", "out": [["index.md", "2.5", "2.5"], ["e.md", "2.5", "true > 2.5"], ["x y.md", "2.5", "true > b c > 2.5"], ["\u00e9.md", "A", "true > b c > A"], ["e.md", "2.5", "true > b c > 2.5"], ["x y.md", "yes", "true > b c > yes"], ["x y.md", "b c", "true > b c"]]}`,
	`{"in": "'~':\n- - - /e.md\n    - x y.md\n", "out": [["e.md", "~", "~"], ["x y.md", "~", "~"]]}`,
	`{"in": "- '0x10':\n  - Z/idx/index.md\n  - '~': a.md\n  '1':\n    b c: x y.md\n    '~': Z/idx/index.md\n- - b/c-d.md\n  - /e.md\n- - - /e.md\n    - '0x10': a.md\n      '2020-01-02': /e.md\n      'true': index.md\n  - '~': Z/idx/index.md\n    \u00e9:\n    - index.md\n  - - x y.md\n", "out": [["Z/idx/index.md", "0x10", "0x10"], ["a.md", "~", "0x10 > ~"], ["x y.md", "b c", "1 > b c"], ["Z/idx/index.md", "~", "1 > ~"], ["b/c-d.md", "C D", "C D"], ["e.md", "E", "E"], ["e.md", "E", "E"], ["a.md", "0x10", "0x10"], ["e.md", "2020-01-02", "2020-01-02"], ["index.md", "true", "true"], ["Z/idx/index.md", "~", "~"], ["index.md", "\u00e9", "\u00e9"], ["x y.md", "X Y", "X Y"]]}`,
	`{"in": "- - - x y.md\n    - Z/idx/index.md\n  - '2020-01-02':\n      '''q''': Z/idx/index.md\n      '2020-01-02': a.md\n      A: b/c-d.md\n    'true': Z/idx/index.md\n- - - '1': \u00e9.md\n      A: \u00e9.md\n      'true': \u00e9.md\n    - b/c-d.md\n    - /e.md\n  - Z/idx/index.md\n  - - '1': a.md\n      'yes': \u00e9.md\n    - - b/c-d.md\n      - x y.md\n    - Z/idx/index.md\n- Z/idx/index.md\n", "out": [["x y.md", "X Y", "X Y"], ["Z/idx/index.md", "Index", "Index"], ["Z/idx/index.md", "'q'", "2020-01-02 > 'q'"], ["a.md", "2020-01-02", "2020-01-02 > 2020-01-02"], ["b/c-d.md", "A", "2020-01-02 > A"], ["Z/idx/index.md", "true", "true"], ["\u00e9.md", "1", "1"], ["\u00e9.md", "A", "A"], ["\u00e9.md", "true", "true"], ["b/c-d.md", "C D", "C D"], ["e.md", "E", "E"], ["Z/idx/index.md", "Index", "Index"], ["a.md", "1", "1"], ["\u00e9.md", "yes", "yes"], ["b/c-d.md", "C D", "C D"], ["x y.md", "X Y", "X Y"], ["Z/idx/index.md", "Index", "Index"], ["Z/idx/index.md", "Index", "Index"]]}`,
	`{"in": "- /e.md\n", "out": [["e.md", "E", "E"]]}`,
	`{"in": "- a.md\n", "out": [["a.md", "A", "A"]]}`,
	`{"in": "- x y.md\n", "out": [["x y.md", "X Y", "X Y"]]}`,
	`{"in": "A:\n- x y.md\n", "out": [["x y.md", "A", "A"]]}`,
	`{"in": "A: x y.md\n", "out": [["x y.md", "A", "A"]]}`,
	`{"in": "a.md\n...\n", "out": [["a.md", "A", "A"]]}`,
}

var helperRowsHTMLEvents = []string{
	`{"in": "", "out": []}`,
	`{"in": " ", "out": [["d", " "]]}`,
	`{"in": "<", "out": []}`,
	`{"in": "<<", "out": [["d", "<"]]}`,
	`{"in": "<a", "out": []}`,
	`{"in": "<a>", "out": [["s", "a", []]]}`,
	`{"in": "</a>", "out": [["e", "a"]]}`,
	`{"in": "</>", "out": []}`,
	`{"in": "</", "out": []}`,
	`{"in": "</ a>", "out": []}`,
	`{"in": "</a b>", "out": [["e", "a"]]}`,
	`{"in": "<!-->", "out": []}`,
	`{"in": "<!--->", "out": []}`,
	`{"in": "<!---->", "out": []}`,
	`{"in": "<!--a--!>x", "out": [["d", "x"]]}`,
	`{"in": "<!--a--", "out": []}`,
	`{"in": "<![CDATA[x]]>y", "out": [["d", "y"]]}`,
	`{"in": "<!doctype html>", "out": []}`,
	`{"in": "<!DOCTYPE html", "out": []}`,
	`{"in": "<?php x ?>z", "out": [["d", "z"]]}`,
	`{"in": "<!x>y", "out": [["d", "y"]]}`,
	`{"in": "<!x", "out": []}`,
	`{"in": "<xmp><b></xmp>", "out": [["s", "xmp", []], ["d", "<b>"], ["e", "xmp"]]}`,
	`{"in": "a &amp b", "out": [["d", "a & b"]]}`,
	`{"in": "&#99999999999999;", "out": [["d", "\ufffd"]]}`,
	`{"in": "<a href='x'", "out": []}`,
	`{"in": "<a b='c", "out": []}`,
	`{"in": "<a b='c'>", "out": [["s", "a", [["b", "c"]]]]}`,
	`{"in": "<a b=>", "out": [["s", "a", [["b", ""]]]]}`,
	`{"in": "<a =b>", "out": [["s", "a", [["=b", null]]]]}`,
	`{"in": "<a b/ >", "out": [["s", "a", [["b", null]]]]}`,
	`{"in": "<a/>", "out": [["s", "a", []], ["e", "a"]]}`,
	`{"in": "<a b='&amp=1'>", "out": [["s", "a", [["b", "&amp=1"]]]]}`,
	`{"in": "<a b='&not'>", "out": [["s", "a", [["b", "\u00ac"]]]]}`,
	`{"in": "<a b='&#38;'>", "out": [["s", "a", [["b", "&"]]]]}`,
	`{"in": "<a b='&#x26'>", "out": [["s", "a", [["b", "&"]]]]}`,
	`{"in": "<a\u00e9 b=\u00e9>", "out": [["s", "a\u00e9", [["b", "\u00e9"]]]]}`,
	`{"in": "t &#aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "out": []}`,
	`{"in": "<a ", "out": []}`,
	`{"in": "<script>K", "out": [["s", "script", []]]}`,
	`{"in": "<html ]", "out": []}`,
	`{"in": "<a <html ", "out": []}`,
	`{"in": "<a &amp;class=&#\ufeff-", "out": []}`,
	`{"in": "<textarea>", "out": [["s", "textarea", []]]}`,
	`{"in": "<?", "out": []}`,
	`{"in": "<input \u0130<title>href=", "out": [["s", "input", [["i\u0307<title", null]]], ["d", "href="]]}`,
	`{"in": "<style>", "out": [["s", "style", []]]}`,
	`{"in": "<html tabindex=\t", "out": []}`,
	`{"in": "<!--", "out": []}`,
	`{"in": "<![CDATA[", "out": []}`,
	`{"in": "\u00e9", "out": [["d", "\u00e9"]]}`,
	`{"in": "<!doctype", "out": []}`,
	`{"in": "<a more<!<a\u001c</scripttype=&#x<style>class=&#65;here<a<?<a><a \nmore", "out": [["s", "a", [["more<!<a\u001c<", null], ["scripttype", "&#x<style"]]], ["d", "class=Ahere"], ["s", "a<?<a", []]]}`,
	`{"in": "<a-", "out": []}`,
	`{"in": "<html --", "out": []}`,
	`{"in": "</th>", "out": [["e", "th"]]}`,
	`{"in": "&", "out": []}`,
	`{"in": "<textarea></style>", "out": [["s", "textarea", []]]}`,
	`{"in": "<!--<", "out": []}`,
	`{"in": "<!\ud835\udcb3<?lang=b'", "out": []}`,
	`{"in": "&#xa\n", "out": [["d", "\n\n"]]}`,
	`{"in": "<img aria-label=", "out": []}`,
	`{"in": "&#65;", "out": [["d", "A"]]}`,
	`{"in": "<plaintext>moreA", "out": [["s", "plaintext", []], ["d", "moreA"]]}`,
	`{"in": "';!xxa/''a<a\n<' '=\n'<", "out": [["d", "';!xxa/''a"]]}`,
	`{"in": "&a 1!", "out": [["d", "&a 1!"]]}`,
}

var helperRowsA11yAudit = []string{
	`{"in": "", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "</>", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "</ a>", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<!-->", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<!--->", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<!--a--!>x", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<!--a--", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<![CDATA[x]]>y", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<SCRIPT>x</ScRiPt >y", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "a &#x41; b &#X41;", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<a b='c", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<a b= 'c>", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<a/>", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<a b='&amp=1'>", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<a b='&amp;foo'>", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<a b='&#x26'>", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1></h1></article></main></body></html>", "name": "x.html", "out": ["content h1 has no accessible text"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><img src=a></article></main></body></html>", "name": "x.html", "out": ["content image is missing an alt attribute"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><img src=a alt></article></main></body></html>", "name": "x.html", "out": ["content image has empty alt text without being marked decorative"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><img alt='x'></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a href=x>here</a></article></main></body></html>", "name": "x.html", "out": ["generic link text is not descriptive: 'here'"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a href=x> Click   Here </a></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a href=x></a></article></main></body></html>", "name": "x.html", "out": ["link has no accessible name: x"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a></a></article></main></body></html>", "name": "x.html", "out": ["link has no accessible name: [no href]"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a title=t></a></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a href=x>m<!-- c -->ore</a></article></main></body></html>", "name": "404.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><button></button></article></main></body></html>", "name": "x.html", "out": ["button has no accessible name"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><button>x</button></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><input></article></main></body></html>", "name": "x.html", "out": ["content input has no aria-label, aria-labelledby, or title"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><input type=hidden></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><input title=t></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><table></table></article></main></body></html>", "name": "x.html", "out": ["content table has no header cells"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><table><tr><th>x</th></tr></table></article></main></body></html>", "name": "404.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=1></div></article></main></body></html>", "name": "x.html", "out": ["positive tabindex is not allowed: 1"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=0></div></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=-1></div></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=1_0></div></article></main></body></html>", "name": "x.html", "out": ["positive tabindex is not allowed: 1_0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=\u0663></div></article></main></body></html>", "name": "x.html", "out": ["positive tabindex is not allowed: \u0663"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=1.5></div></article></main></body></html>", "name": "x.html", "out": ["invalid tabindex value: 1.5"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><div tabindex=\u00b2></div></article></main></body></html>", "name": "x.html", "out": ["invalid tabindex value: \u00b2"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><a href=x>&#99999999999999999999;</a></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1><textarea><a></a></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1>&a</article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>t</title></head><body><main><article class=md-content__inner><h1>x</h1></article></main></body></html>", "name": "x.html", "out": ["Material skip link was not found"]}`,
	`{"in": "<html lang=en><body><a class='md-skip' href='#x'>t</a><main><article class='md-content__inner'>x", "name": "x.html", "out": ["document title is empty", "expected one content h1, found 0"]}`,
	`{"in": "-", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "\u00e9<?", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<a>\r<!</script>A=</style>[<main><!", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "--</atype=", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<img ", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "!\"role=presentation\u00a0<!doctype", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "alt=''\u00e9<html lang=en>&#xK&--!><script></main>", "name": "404.html", "out": ["document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<article class='md-content__inner'>--!]<html lang=en><h1>&#65;\u0130alt=''\ufeff", "name": "404.html", "out": ["document title is empty", "expected one main landmark, found 0"]}`,
	`{"in": "a[\ufefftabindex=<<html lang=en><table>", "name": "404.html", "out": ["document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<a more<!<a\u001c</scripttype=&#x<style>class=&#65;here<a<?<a><a \nmore", "name": "x.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0", "Material skip link was not found"]}`,
	`{"in": "class=<article class='md-content__inner'>&<main>&lt<html &aria-hidden=truea&#65;-->?<title>aria-hidden=true\r</script=</style>", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one content h1, found 0"]}`,
	`{"in": "&", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "bclass=-->role=presentation<main>moreaa</script>/<html lang=en>\u0000", "name": "404.html", "out": ["document title is empty", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<h1>\u000b<!<table><!--", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1></article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><!doctype</article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><a>\u001c>'<a<img <a alt=''</article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><!</article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><plaintext></article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><![CDATA[</article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'>]<?</article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1>&amp</article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><h1>H</h1>/</script\u00e9</article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'>[more<h1><b>x</b></h1><table>alt=''</article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><th><h1><script\u0130'type=</article></main></body></html>", "name": "x.html", "out": []}`,
	`{"in": "<html lang=en><head><title>T</title></head><body><a class='md-skip' href='#x'>skip</a><main><article class='md-content__inner'><!--</article></main></body></html>", "name": "x.html", "out": ["expected one content h1, found 0"]}`,
	`{"in": " x=\n1&<", "name": "404.html", "out": ["html element has no lang attribute", "document title is empty", "expected one main landmark, found 0", "expected one primary content article, found 0", "expected one content h1, found 0"]}`,
}

var helperRowsTabindex = []string{
	`{"in": "0", "out": "nonpos"}`,
	`{"in": "\u0660", "out": "nonpos"}`,
	`{"in": "1", "out": "pos"}`,
	`{"in": "1_0", "out": "pos"}`,
	`{"in": "\u00b2", "out": "err"}`,
	`{"in": "", "out": "err"}`,
	`{"in": "+", "out": "err"}`,
	`{"in": "_", "out": "err"}`,
	`{"in": "\u0661", "out": "pos"}`,
	`{"in": "\u247f", "out": "err"}`,
	`{"in": "\ud803\ude67", "out": "err"}`,
	`{"in": "\ud835\udff4", "out": "pos"}`,
	`{"in": "\u00a0", "out": "err"}`,
	`{"in": "56 90", "out": "err"}`,
	`{"in": "\u00a026\t3_99", "out": "err"}`,
}

var helperRowsUTF8Err = []string{
	`{"in": "ff", "out": "'utf-8' codec can't decode byte 0xff in position 0: invalid start byte"}`,
	`{"in": "80", "out": "'utf-8' codec can't decode byte 0x80 in position 0: invalid start byte"}`,
	`{"in": "c2", "out": "'utf-8' codec can't decode byte 0xc2 in position 0: unexpected end of data"}`,
	`{"in": "c241", "out": "'utf-8' codec can't decode byte 0xc2 in position 0: invalid continuation byte"}`,
	`{"in": "e08080", "out": "'utf-8' codec can't decode byte 0xe0 in position 0: invalid continuation byte"}`,
	`{"in": "e0a0", "out": "'utf-8' codec can't decode bytes in position 0-1: unexpected end of data"}`,
	`{"in": "e0", "out": "'utf-8' codec can't decode byte 0xe0 in position 0: unexpected end of data"}`,
	`{"in": "e28241", "out": "'utf-8' codec can't decode bytes in position 0-1: invalid continuation byte"}`,
	`{"in": "e241", "out": "'utf-8' codec can't decode byte 0xe2 in position 0: invalid continuation byte"}`,
	`{"in": "f0808080", "out": "'utf-8' codec can't decode byte 0xf0 in position 0: invalid continuation byte"}`,
	`{"in": "f09080", "out": "'utf-8' codec can't decode bytes in position 0-2: unexpected end of data"}`,
	`{"in": "f090", "out": "'utf-8' codec can't decode bytes in position 0-1: unexpected end of data"}`,
	`{"in": "f0", "out": "'utf-8' codec can't decode byte 0xf0 in position 0: unexpected end of data"}`,
	`{"in": "f490", "out": "'utf-8' codec can't decode byte 0xf4 in position 0: invalid continuation byte"}`,
	`{"in": "f0908041", "out": "'utf-8' codec can't decode bytes in position 0-2: invalid continuation byte"}`,
	`{"in": "f09041", "out": "'utf-8' codec can't decode bytes in position 0-1: invalid continuation byte"}`,
	`{"in": "41", "out": null}`,
	`{"in": "df8f", "out": null}`,
	`{"in": "f0a0c090", "out": "'utf-8' codec can't decode bytes in position 0-1: invalid continuation byte"}`,
	`{"in": "ed9090", "out": null}`,
	`{"in": "7ff08ff4", "out": "'utf-8' codec can't decode byte 0xf0 in position 1: invalid continuation byte"}`,
	`{"in": "7f", "out": null}`,
	`{"in": "f0a0a09f", "out": null}`,
	`{"in": "e1df", "out": "'utf-8' codec can't decode byte 0xe1 in position 0: invalid continuation byte"}`,
	`{"in": "c0bf80f0", "out": "'utf-8' codec can't decode byte 0xc0 in position 0: invalid start byte"}`,
	`{"in": "41f19f", "out": "'utf-8' codec can't decode bytes in position 1-2: unexpected end of data"}`,
}
