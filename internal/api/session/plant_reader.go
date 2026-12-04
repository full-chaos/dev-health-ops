package session

import "os"

func plantReader() string { return os.Getenv("AUTH_USERS_OWNED") }

const plantReason = "operation_moved"
