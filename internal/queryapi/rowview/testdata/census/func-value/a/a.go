package a

import "example.com/fix/rowview"

func Query(table string) string {
	f := rowview.OrgPredicate
	return f(table, "")
}
