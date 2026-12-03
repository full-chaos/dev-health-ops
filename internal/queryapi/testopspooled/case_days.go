package testopspooled

// CaseDays names the bound parameters of the case-day read (CHAOS-13930).
type CaseDays struct {
	RepoIDsParam      string
	RunsFromParam     string
	StartParam        string
	EndParam          string
	HistoryStartParam string
}

// CaseSuiteRows is not built yet (CHAOS-13930 red leg): it renders no statement.
func CaseSuiteRows(CaseDays) string { return "" }

// CaseSuiteDays is not built yet (CHAOS-13930 red leg): it renders no statement.
func CaseSuiteDays(CaseDays) string { return "" }
