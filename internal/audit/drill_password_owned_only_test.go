package audit_test

import (
	"os"
	"reflect"
	"strings"
	"testing"
)

// The password drill keeps the owned half only (CHAOS-14915): the login path served today reads auth.users.
func TestDrillPasswordTryNamesAreOwnedOnly(t *testing.T) {
	want := []string{"auth-old", "auth-new"}
	if !reflect.DeepEqual(drillPasswordTryNames, want) {
		t.Fatalf("drillPasswordTryNames = %v, want %v", drillPasswordTryNames, want)
	}
}

func TestDrillPasswordDriverHasNoLegacyHalf(t *testing.T) {
	needles := []string{
		"drill" + "LegacyPasswordSQL",
		"Leg" + "acy",
		"leg" + "acy-",
		"INSERT INTO public" + ".users",
		"UPDATE public" + ".users",
		"FROM public" + ".users",
		"usersOwned " + "bool",
		"UsersOwnedByAuth: " + "false",
	}
	for _, name := range []string{"drill_password_integration_test.go", "drill_password_check_test.go"} {
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, needle := range needles {
			if strings.Contains(string(raw), needle) {
				t.Errorf("%s still holds the legacy half: %q", name, needle)
			}
		}
	}
}
