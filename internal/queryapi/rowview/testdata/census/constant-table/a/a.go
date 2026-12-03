package a

import "example.com/fix/rowview"

const tableOne = "table_" + "one"

func Query(table string) string {
	return rowview.TeamPick(tableOne, "") + rowview.TeamPick(table, "")
}
