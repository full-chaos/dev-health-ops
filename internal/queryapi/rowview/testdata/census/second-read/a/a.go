package a

import "example.com/fix/rowview"

func Query() string {
	first := rowview.TeamSource("table_one", "", "")
	second := rowview.TeamSource("table_one", "", "")
	return first + second
}
