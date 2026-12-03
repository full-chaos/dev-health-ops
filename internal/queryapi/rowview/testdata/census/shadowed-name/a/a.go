package a

import "example.com/fix/rowview"

func Real() string { return rowview.OrgPredicate("table_one", "") }

func Shadow() string {
	rowview := struct{ OrgPredicate func(string, string) string }{OrgPredicate: func(s, _ string) string { return s }}
	return rowview.OrgPredicate("table_two", "")
}
