package usersbackfill

import "os"

func plantReader() string { return os.Getenv("AUTH_USERS_OWNED") }
