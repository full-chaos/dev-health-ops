//go:build integration

package a

import "example.com/fix/rowview"

func Tagged() string { return rowview.ServedTeamSetSource("table_one", "", "", "") }
