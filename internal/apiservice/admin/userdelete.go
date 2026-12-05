package admin

// DeleteMode is how a user delete runs (CHAOS-10019, D6051): Soft keeps the user row and turns the login off; Force removes
// the row and every personal field and keeps the audit, billing-audit and refund rows with the user reference set to null.
type DeleteMode string

const (
	DeleteSoft  DeleteMode = "soft"
	DeleteForce DeleteMode = "force"
)
