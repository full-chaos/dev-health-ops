package usersowned

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// goAPIProductionDirs are the go-api production trees: the routes, the service wiring, the dho admin verbs, the dho
// binary that runs go-api, and the River migration that grants the api role.
var goAPIProductionDirs = []string{"internal/api", "internal/apiservice", "internal/adminops", "cmd/dho", "internal/rivermigrate"}

// switchReaderRows are the only production sites that name AUTH_USERS_OWNED (a string literal or usersowned.Env), by
// file:line, with the reason each may.
var switchReaderRows = map[string]string{
	"internal/api/usersowned/usersowned.go:19": "the WARN helper (const Env, read by Check)",
	"internal/rivermigrate/api_posture.go:16":  "until PR-S (13359)",
}

// emitterRows are the only production sites that hold a users-switch reason code (users_not_owned, operation_moved) or
// answer one (usersowned.Write, writeUsersOwned), by file:line and kind, with the reason each is kept (CHAOS-13357).
var emitterRows = map[string]string{
	"internal/api/usersowned/usersowned.go:22|literal operation_moved":          "the one definition of the reserved reason",
	"internal/api/session/social.go:162|call usersowned.Write":                  "no forward while AUTH_PROXY_SOCIAL is off",
	"internal/api/session/register.go:82|call usersowned.Write":                 "owned refusal kept per CHAOS-13362",
	"internal/api/session/verify.go:53|call usersowned.Write":                   "owned refusal kept per CHAOS-13362",
	"internal/api/session/verify.go:55|call usersowned.Write":                   "owned refusal kept per CHAOS-13362",
	"internal/api/session/verify.go:57|call usersowned.Write":                   "owned refusal kept per CHAOS-13362",
	"internal/api/session/verify.go:59|call usersowned.Write":                   "owned refusal kept per CHAOS-13362",
	"internal/api/session/changepassword.go:48|call usersowned.Write":           "owned refusal kept per CHAOS-13362",
	"internal/apiservice/admin/usersowned.go:11|call usersowned.Write":          "writeUsersOwned, the platform-roles forward answer",
	"internal/apiservice/admin/users_owned_forward.go:163|call writeUsersOwned": "platform roles: is_superuser create while AUTH_PLATFORM_ROLES_OWNED is off",
	"internal/apiservice/admin/users_owned_forward.go:217|call writeUsersOwned": "platform roles: is_superuser change while AUTH_PLATFORM_ROLES_OWNED is off",
	"internal/apiservice/admin/orgdeletion_auth.go:27|literal users_not_owned":  "auth-service-originated reason go-api reads (deprovision skip label)",
	"internal/apiservice/admin/orgdeletion_auth.go:85|literal users_not_owned":  "auth-service-originated reason go-api reads (deprovision refusal)",
	"internal/apiservice/admin/serviceaccounts.go:56|literal users_not_owned":   "auth-service-originated reason go-api maps to its answer",
}

var reservedReasons = []string{"users_not_owned", "operation_moved"}

type goAPIScan struct {
	files int
	// switchReaders is every file:line that names AUTH_USERS_OWNED.
	switchReaders []string
	// emitters is every "file:line|kind" that holds or answers a users-switch reason code.
	emitters []string
}

func scanGoAPI(t *testing.T, root string, dirs []string) goAPIScan {
	t.Helper()
	var scan goAPIScan
	for _, dir := range dirs {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			scan.files++
			at := func(node ast.Node) string { return rel + ":" + strconv.Itoa(fset.Position(node.Pos()).Line) }
			ast.Inspect(file, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.BasicLit:
					if n.Kind != token.STRING {
						return true
					}
					value, err := strconv.Unquote(n.Value)
					if err != nil {
						value = n.Value
					}
					if strings.Contains(value, Env) {
						scan.switchReaders = append(scan.switchReaders, at(n))
					}
					for _, reason := range reservedReasons {
						if strings.Contains(value, reason) {
							scan.emitters = append(scan.emitters, at(n)+"|literal "+reason)
						}
					}
				case *ast.SelectorExpr:
					if x, ok := n.X.(*ast.Ident); ok && x.Name == "usersowned" && n.Sel.Name == "Env" {
						scan.switchReaders = append(scan.switchReaders, at(n))
					}
				case *ast.CallExpr:
					switch fun := n.Fun.(type) {
					case *ast.SelectorExpr:
						if x, ok := fun.X.(*ast.Ident); ok && x.Name == "usersowned" && fun.Sel.Name == "Write" {
							scan.emitters = append(scan.emitters, at(n)+"|call usersowned.Write")
						}
					case *ast.Ident:
						if fun.Name == "writeUsersOwned" {
							scan.emitters = append(scan.emitters, at(n)+"|call writeUsersOwned")
						}
					}
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatalf("scan %s: %v", dir, err)
		}
	}
	sort.Strings(scan.switchReaders)
	sort.Strings(scan.emitters)
	return scan
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// minScannedFiles guards against a scan that read (nearly) nothing and so passed vacuously.
const minScannedFiles = 200

// rowProblems compares the sites found with the named rows: a site with no row and a row with no site (a drifted line)
// both fail.
func rowProblems(found []string, rows map[string]string, what string) []string {
	var problems []string
	seen := map[string]bool{}
	for _, site := range found {
		seen[site] = true
		if _, ok := rows[site]; !ok {
			problems = append(problems, site+": "+what+" with no named row")
		}
	}
	for site, reason := range rows {
		if !seen[site] {
			problems = append(problems, site+": named row ("+reason+") matches no site; fix the line or drop the row")
		}
	}
	sort.Strings(problems)
	return problems
}

func requireScanned(t *testing.T, scan goAPIScan) {
	t.Helper()
	if scan.files < minScannedFiles {
		t.Fatalf("scanned %d production files under %v, want at least %d: the census would pass vacuously", scan.files, goAPIProductionDirs, minScannedFiles)
	}
}

// Only the WARN helper reads AUTH_USERS_OWNED in go-api; the one other site is a named row.
func TestOnlyTheWarnHelperReadsTheUsersSwitch(t *testing.T) {
	scan := scanGoAPI(t, repoRoot(t), goAPIProductionDirs)
	requireScanned(t, scan)
	for _, problem := range rowProblems(scan.switchReaders, switchReaderRows, "names "+Env+" outside the WARN helper") {
		t.Error(problem)
	}
}

// No go-api production code holds or answers the users-switch reason codes users_not_owned or operation_moved, apart
// from the named rows, each at its asserted line.
func TestNoGoAPIProductionCodeEmitsTheUsersSwitchReasons(t *testing.T) {
	scan := scanGoAPI(t, repoRoot(t), goAPIProductionDirs)
	requireScanned(t, scan)
	for _, problem := range rowProblems(scan.emitters, emitterRows, "holds or answers a users-switch reason code") {
		t.Error(problem)
	}
}
