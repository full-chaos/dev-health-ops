//go:build integration

package adminops

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// testdata/golden/users.json is the frozen record of the real Python `dev-hops admin users|orgs` session (byte-pinned
// by usersGoldenFileSHA256). It holds the Python stdout of the five `users list` steps and the rows the session had
// left before each. The cell below rebuilds those rows on a real PostgreSQL and runs the real list verb on them: the
// Python answer is the reference, the Go code is the producer. A Go-written golden would only compare Go with itself.
// Every step number below is a 0-based index into the golden's 68 steps (1-based they are 16, 17, 41, 42 and 68).
// The golden masks an id after the verb padded it to 40 columns, so a real id is replaced by <idNN> with no re-pad.

// frozenStep is one step of the frozen users session.
type frozenStep struct {
	Args   []string `json:"args"`
	Exit   int      `json:"exit"`
	Stdout string   `json:"stdout"`
	State  string   `json:"state"`
}

// frozenUser is the part of a users row the list verb prints, plus the flags the row needs to be written.
type frozenUser struct {
	Email       string  `json:"email"`
	Username    *string `json:"username"`
	FullName    *string `json:"full_name"`
	IsActive    bool    `json:"is_active"`
	IsSuperuser bool    `json:"is_superuser"`
	IsVerified  bool    `json:"is_verified"`
}

// uuidShaped finds an id the mask did not replace.
var uuidShaped = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

// frozenListRow is a masked id and the email of a row of a frozen list answer.
var frozenListRow = regexp.MustCompile(`(?m)^<id(\d\d)> +(\S+)`)

func frozenUsersSteps(t *testing.T) []frozenStep {
	t.Helper()
	raw, err := os.ReadFile("testdata/golden/users.json")
	if err != nil {
		t.Fatal(err)
	}
	if sha256Text(raw) != usersGoldenFileSHA256 {
		t.Fatal("testdata/golden/users.json was edited: it is the frozen Python record and stays byte-identical")
	}
	var golden struct {
		Requests []struct {
			Body string `json:"body"`
		} `json:"requests"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil || len(golden.Requests) != 1 {
		t.Fatalf("the golden holds %d requests (want 1): %v", len(golden.Requests), err)
	}
	var steps []frozenStep
	if err := json.Unmarshal([]byte(golden.Requests[0].Body), &steps); err != nil {
		t.Fatal(err)
	}
	return steps
}

func frozenUsersOf(t *testing.T, state string) []frozenUser {
	t.Helper()
	var rows struct {
		Users []frozenUser `json:"users"`
	}
	if err := json.Unmarshal([]byte(state), &rows); err != nil {
		t.Fatal(err)
	}
	return rows.Users
}

// frozenIDNumbers gives each user the number its masked id has in the answer of step idsStep (a step that lists every
// user); idsStep < 0 numbers the users in the order they are held.
func frozenIDNumbers(t *testing.T, steps []frozenStep, idsStep int, users []frozenUser) map[string]int {
	t.Helper()
	numbers := map[string]int{}
	if idsStep < 0 {
		for index, user := range users {
			numbers[user.Email] = index + 1
		}
		return numbers
	}
	for _, match := range frozenListRow.FindAllStringSubmatch(steps[idsStep].Stdout, -1) {
		var number int
		if _, err := fmt.Sscanf(match[1], "%d", &number); err != nil {
			t.Fatal(err)
		}
		numbers[match[2]] = number
	}
	if len(numbers) != len(users) {
		t.Fatalf("step %d names %d users, the rows held before it are %d", idsStep, len(numbers), len(users))
	}
	return numbers
}

func frozenUserID(number int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-0000000000%02d", number)
}

// The list verb prints what the frozen Python verb printed, byte for byte, for every state the golden lists: all
// active, one inactive (with and without --include-inactive, and with --limit 2), and --limit 0.
func TestUsersListMatchesTheFrozenPythonRecord(t *testing.T) {
	steps := frozenUsersSteps(t)
	var listed []int
	for index, step := range steps {
		if len(step.Args) >= 2 && step.Args[0] == "users" && step.Args[1] == "list" {
			listed = append(listed, index)
		}
	}
	if !slices.Equal(listed, []int{15, 16, 40, 41, 67}) {
		t.Fatalf("the golden's users list steps are %v, want [15 16 40 41 67]", listed)
	}
	groups := []struct {
		name  string
		state int
		ids   int
		lists []int
	}{
		{"all active", 14, 15, []int{15, 16}},
		{"one inactive", 39, 41, []int{40, 41}},
		{"limit zero", 66, -1, []int{67}},
	}
	db := startDatabase(t)
	compared, dataRows := 0, 0
	for _, group := range groups {
		db.reset(t)
		users := frozenUsersOf(t, steps[group.state].State)
		numbers := frozenIDNumbers(t, steps, group.ids, users)
		var masks []string
		for _, user := range users {
			number := numbers[user.Email]
			if _, err := db.conn.Exec(context.Background(), `INSERT INTO users (id, email, username, full_name, is_active, is_verified, is_superuser, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)`, frozenUserID(number), user.Email, user.Username, user.FullName, user.IsActive,
				user.IsVerified, user.IsSuperuser, time.Date(2026, 1, 1, 0, number, 0, 0, time.UTC)); err != nil {
				t.Fatalf("%s: seed %s: %v", group.name, user.Email, err)
			}
			masks = append(masks, frozenUserID(number), fmt.Sprintf("<id%02d>", number))
		}
		if n := db.count(t, "SELECT count(*) FROM users"); n != len(users) || n < 5 {
			t.Fatalf("%s: %d users seeded, want %d (at least 5)", group.name, n, len(users))
		}
		mask := strings.NewReplacer(masks...)
		for _, index := range group.lists {
			want := steps[index]
			t.Run(fmt.Sprintf("step_%d", index), func(t *testing.T) {
				code, stdout := goVerb(t, db, want.Args)
				got := mask.Replace(stdout)
				if code != want.Exit || got != want.Stdout {
					t.Errorf("%s: step %d %v: exit %d, want %d\n got  %q\n want %q", group.name, index, want.Args, code, want.Exit, got, want.Stdout)
				}
				if found := uuidShaped.FindString(got); found != "" {
					t.Errorf("%s: step %d: the answer holds an id the mask did not map: %s", group.name, index, found)
				}
			})
			compared++
			dataRows += len(frozenListRow.FindAllString(want.Stdout, -1))
		}
	}
	if compared != 5 || dataRows < 15 {
		t.Fatalf("compared %d list answers holding %d user rows: the cell measures too little", compared, dataRows)
	}
}
