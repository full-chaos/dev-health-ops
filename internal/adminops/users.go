package adminops

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/usersowned"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/auth/workloadinput"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	pgstorage "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// The verbs below port `dev-hops admin users create|list|update` and
// `admin orgs create|list`. They print what the Python verbs printed: results
// and refusals ("Error: ...") both go to stdout, a refusal exits 1.

func usersGroup() cli.Command {
	return cli.Command{
		Name: "users", Summary: "user management", Kind: cli.Group,
		Children: []cli.Command{
			{Name: "create", Summary: "create a new user", Kind: cli.Verb, Run: runUsersCreate},
			{Name: "list", Summary: "list users", Kind: cli.Verb, Run: runUsersList},
			{Name: "update", Summary: "update an existing user", Kind: cli.Verb, Run: runUsersUpdate},
			{Name: "delete", Summary: "delete a user: soft by default, --force for a permanent delete (needs --yes)", Kind: cli.Verb, Run: runUsersDelete},
		},
	}
}

func orgsGroup() cli.Command {
	return cli.Command{
		Name: "orgs", Summary: "organization management", Kind: cli.Group,
		Children: []cli.Command{
			{Name: "create", Summary: "create a new organization", Kind: cli.Verb, Run: runOrgsCreate},
			{Name: "list", Summary: "list organizations", Kind: cli.Verb, Run: runOrgsList},
			{Name: "delete", Summary: "delete an organization and all its scoped data", Kind: cli.Verb, Run: runOrgsDelete},
		},
	}
}

// optString is a string flag that knows whether it was given: Python's
// `is not None`, where an empty value is a value.
type optString struct {
	value string
	set   bool
}

func (o *optString) String() string { return o.value }
func (o *optString) Set(v string) error {
	o.value, o.set = v, true
	return nil
}
func (o *optString) wasSet() bool { return o.set }
func (o *optString) ptr() *string {
	if !o.set {
		return nil
	}
	v := o.value
	return &v
}

// optBool is Python's BooleanOptionalAction: --name sets true, --no-name sets
// false, absent stays nil.
type optBool struct {
	value bool
	set   bool
}

func (o *optBool) set2(v bool) { o.value, o.set = v, true }
func (o *optBool) ptr() *bool {
	if !o.set {
		return nil
	}
	v := o.value
	return &v
}

type boolFlag struct {
	target *optBool
	on     bool
}

func (b boolFlag) String() string { return "" }
func (b boolFlag) Set(string) error {
	b.target.set2(b.on)
	return nil
}
func (b boolFlag) IsBoolFlag() bool { return true }

func optionalBool(flags *flag.FlagSet, name, usage string) *optBool {
	target := &optBool{}
	flags.Var(boolFlag{target: target, on: true}, name, usage)
	flags.Var(boolFlag{target: target, on: false}, "no-"+name, "unset --"+name)
	return target
}

const dbEnvHelp = "\nEnvironment:\n" +
	"  MIGRATION_DATABASE_URI (or _FILE, or the DEV_HEALTH_MIGRATION_PG_* component form)   the database\n" +
	"  POSTGRES_URI (or _FILE)   used when MIGRATION_DATABASE_URI is not configured\n"

const accountDBEnvHelp = "\nEnvironment (the first one configured is the database):\n" +
	"  MIGRATION_DATABASE_URI (or _FILE, or the DEV_HEALTH_MIGRATION_PG_* component form)   refused where API_DATABASE_URI is configured\n" +
	"  API_DATABASE_URI (or _FILE, or the DEV_HEALTH_PG_API_* component form)   the api role; set in the go-api pod: run this verb there\n" +
	"  POSTGRES_URI (or _FILE)   in a worker pod this is the domain role, which cannot write users\n"

func newFlags(env cli.Env, name string) *flag.FlagSet {
	return flagsWithHelp(env, name, dbEnvHelp)
}

// newAccountFlags is newFlags for the users and orgs verbs, which resolve
// accountDSN.
func newAccountFlags(env cli.Env, name string) *flag.FlagSet {
	return flagsWithHelp(env, name, accountDBEnvHelp)
}

func flagsWithHelp(env cli.Env, name, help string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(env.Stderr)
	defaultUsage := flags.Usage
	flags.Usage = func() {
		defaultUsage()
		fmt.Fprint(env.Stderr, help)
	}
	return flags
}

// parseArgs parses the verb's flags: ok false means the exit code in code.
func parseArgs(flags *flag.FlagSet, env cli.Env) (code int, ok bool) {
	if code, ok := cli.ParseFlags(flags, env.Stderr, env.Args); !ok {
		return code, false
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(env.Stderr, "argument error: positional arguments are not accepted")
		return cli.ExitUsage, false
	}
	return 0, true
}

// dsnResolver resolves a verb's database; ok false means it printed why.
type dsnResolver func(lookup secrets.LookupEnv, stderr io.Writer) (secrets.Value, bool)

func migrationDSN(lookup secrets.LookupEnv, stderr io.Writer) (secrets.Value, bool) {
	dsn, _, ok := config.ResolveMigrationDatabase(lookup, stderr, true)
	return dsn, ok
}

// accountDSN is the users and orgs verbs' database: MIGRATION_DATABASE_URI, then
// API_DATABASE_URI, then POSTGRES_URI; MIGRATION_* beside API_DATABASE_URI is
// refused (config.ResolveAdminDatabase).
func accountDSN(lookup secrets.LookupEnv, stderr io.Writer) (secrets.Value, bool) {
	dsn, _, ok := config.ResolveAdminDatabase(lookup, stderr)
	return dsn, ok
}

// operator opens the pool over migrationDSN and returns the Operator; the
// returned close func is always safe to call.
func operator(ctx context.Context, env cli.Env) (admin.Operator, func(), int) {
	return operatorFor(ctx, env, migrationDSN)
}

// accountOperator is operator over accountDSN.
func accountOperator(ctx context.Context, env cli.Env) (admin.Operator, func(), int) {
	return operatorFor(ctx, env, accountDSN)
}

// usersOwnedFromEnv reads AUTH_USERS_OWNED the way go-api and auth-service do.
func usersOwnedFromEnv(env cli.Env) (bool, error) {
	return usersowned.FromLookup(env.Lookup)
}

// usersWriteOperator is accountOperator for a verb that may write public.users:
// with the users switch on and a users write ahead, or the platform roles
// switch on and an is_superuser write ahead, the refusal answers before a DSN
// is resolved or a pool is built.
func usersWriteOperator(ctx context.Context, env cli.Env, writesUsers, writesSuperuser bool) (admin.Operator, func(), int) {
	if owned, err := usersOwnedFromEnv(env); err == nil && owned && writesUsers {
		return admin.Operator{}, func() {}, report(env, nil, admin.ErrUsersOwned)
	}
	platformRolesOwned, err := rule.OwnedFromLookup(env.Lookup)
	if err != nil {
		return admin.Operator{}, func() {}, writeError(env.Stderr, "platform_roles_owned_invalid", err.Error())
	}
	if platformRolesOwned && writesSuperuser {
		return admin.Operator{}, func() {}, report(env, nil, admin.ErrPlatformRolesOwned)
	}
	return accountOperator(ctx, env)
}

// orgProvisioningFromEnv reads AUTH_PROXY_ORG_PROVISIONING as go-api does: a
// strict bool, off when unset or blank.
func orgProvisioningFromEnv(env cli.Env) (bool, error) {
	raw, ok := env.Lookup("AUTH_PROXY_ORG_PROVISIONING")
	if !ok || strings.TrimSpace(raw) == "" {
		return false, nil
	}
	on, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, errors.New("AUTH_PROXY_ORG_PROVISIONING must be true or false")
	}
	return on, nil
}

// provisionerFromEnv builds the client of auth-service's provisioning routes
// the way go-api does: AUTH_PROXY_URL and the go-api workload token, exchanged
// from the workload inputs (AUTH_WORKLOAD_SUBJECT_FILE or
// AUTH_WORKLOAD_BOOTSTRAP_FILE, and AUTH_WORKLOAD_ISSUER) of the workload the
// CLI runs in. The session issuer credential is retired on these routes. No URL
// or no subject file gives a nil client (the Operator then refuses by name); a
// malformed input is a configuration error.
func provisionerFromEnv(env cli.Env) (authprovision.Provisioner, int) {
	raw, _ := env.Lookup(workloadinput.EnvProxyURL)
	raw = strings.TrimSpace(raw)
	subject, _ := env.Lookup(workloadinput.EnvSubjectFile)
	bootstrap, _ := env.Lookup(workloadinput.EnvBootstrapFile)
	if raw == "" || (strings.TrimSpace(subject) == "" && strings.TrimSpace(bootstrap) == "") {
		return nil, 0
	}
	upstream, ok := workloadinput.ParseOrigin(raw)
	if !ok {
		return nil, writeError(env.Stderr, "auth_proxy_invalid", "AUTH_PROXY_URL must be an http(s) origin such as http://auth-service:8095, with no path, query or credentials")
	}
	workload, err := workloadinput.NewClient(upstream, 0, env.Lookup, []workloadinput.Ask{{Flag: workloadinput.EnvProxyURL}})
	if err != nil {
		return nil, writeError(env.Stderr, "provisioning_credential_invalid", err.Error())
	}
	client, err := authprovision.NewWorkload(upstream, workload, 0)
	if err != nil {
		return nil, writeError(env.Stderr, "provisioning_credential_invalid", err.Error())
	}
	return client, 0
}

func operatorFor(ctx context.Context, env cli.Env, resolve dsnResolver) (admin.Operator, func(), int) {
	owned, err := usersOwnedFromEnv(env)
	if err != nil {
		return admin.Operator{}, func() {}, writeError(env.Stderr, "users_owned_invalid", err.Error())
	}
	platformRolesOwned, err := rule.OwnedFromLookup(env.Lookup)
	if err != nil {
		return admin.Operator{}, func() {}, writeError(env.Stderr, "platform_roles_owned_invalid", err.Error())
	}
	authSchema, err := policy.AuthSchemaFromEnv(func(name string) string { value, _ := env.Lookup(name); return value })
	if err != nil {
		return admin.Operator{}, func() {}, writeError(env.Stderr, "auth_schema_invalid", err.Error())
	}
	provisioning, err := orgProvisioningFromEnv(env)
	if err != nil {
		return admin.Operator{}, func() {}, writeError(env.Stderr, "org_provisioning_invalid", err.Error())
	}
	dsn, ok := resolve(env.Lookup, env.Stderr)
	if !ok {
		return admin.Operator{}, func() {}, cli.ExitFailure
	}
	boundary := pgstorage.Boundary(dsn.Reveal())
	pool, err := pgxpool.New(ctx, dsn.Reveal())
	if err != nil {
		return admin.Operator{}, func() {}, writeError(env.Stderr, "postgres_unavailable", boundary.Redact(err).Error())
	}
	return admin.Operator{Pool: pool, Now: time.Now, UsersOwned: owned, PlatformRolesOwned: platformRolesOwned, AuthSchema: authSchema, OrgProvisioning: provisioning}, pool.Close, 0
}

// report prints an operator-facing refusal the way the Python verbs did
// ("Error: ..." on stdout, exit 1); any other error is a failure on stderr.
func report(env cli.Env, boundary func(error) error, err error) int {
	if errors.Is(err, admin.ErrUsersOwned) {
		fmt.Fprintf(env.Stderr, "refused: %s\n", usersowned.Message)
		return cli.ExitRefused
	}
	if errors.Is(err, admin.ErrPlatformRolesOwned) {
		fmt.Fprintf(env.Stderr, "refused: %s\n", usersowned.PlatformRolesMessage)
		return cli.ExitRefused
	}
	if errors.Is(err, admin.ErrOneMembershipStep) {
		fmt.Fprintf(env.Stderr, "argument error: %s\n", admin.ErrOneMembershipStep.Message)
		return cli.ExitUsage
	}
	var refusal *admin.OperatorError
	if errors.As(err, &refusal) {
		fmt.Fprintf(env.Stdout, "Error: %s\n", refusal.Message)
		return cli.ExitFailure
	}
	return writeError(env.Stderr, "admin_failed", boundary(err).Error())
}

// redactor resolves the same DSN operator dialed (POSTGRES_URI fallback
// included): a narrower resolution than operator's turns every failure of a
// pod without MIGRATION_DATABASE_URI into the bare text "redacted".
func redactor(env cli.Env) func(error) error {
	return redactorFor(env, migrationDSN)
}

// accountRedactor is redactor over accountDSN, the DSN accountOperator dialed.
func accountRedactor(env cli.Env) func(error) error {
	return redactorFor(env, accountDSN)
}

func redactorFor(env cli.Env, resolve dsnResolver) func(error) error {
	boundary, ok := boundaryFor(env, resolve)
	if !ok {
		return func(err error) error { return errors.New("redacted") }
	}
	return boundary.Redact
}

// boundaryFor is the Boundary of the DSN resolve names; false when none resolves.
func boundaryFor(env cli.Env, resolve dsnResolver) (secrets.Boundary, bool) {
	dsn, ok := resolve(env.Lookup, io.Discard)
	if !ok {
		return secrets.Boundary{}, false
	}
	return pgstorage.Boundary(dsn.Reveal()), true
}

func runUsersCreate(ctx context.Context, env cli.Env) int {
	flags := newAccountFlags(env, "dho admin users create")
	var email, password, username, fullName optString
	flags.Var(&email, "email", "user email address (required)")
	flags.Var(&password, "password", "user password, at least 12 characters, with a letter and a digit, not a common password, at most 72 bytes (one of --password, --password-stdin is required; --password shows in the process list)")
	flags.Var(&username, "username", "optional username")
	flags.Var(&fullName, "full-name", "the user's full name")
	superuser := flags.Bool("superuser", false, "grant superuser privileges")
	passwordStdin := flags.Bool("password-stdin", false, "read the password from the first line of standard input (instead of --password, which shows in the process list)")
	if code, ok := parseArgs(flags, env); !ok {
		return code
	}
	if code, ok := secretFromStdin(env, "password", &password, *passwordStdin); !ok {
		return code
	}
	if !email.set || !password.set {
		fmt.Fprintln(env.Stderr, "argument error: --email and --password (or --password-stdin) are required")
		return cli.ExitUsage
	}
	op, closePool, code := usersWriteOperator(ctx, env, true, *superuser)
	defer closePool()
	if code != 0 {
		if owned, err := usersOwnedFromEnv(env); err == nil && owned {
			fmt.Fprintln(env.Stderr, "next step: dho auth users-create --email <email> --password-stdin (runs with the auth runtime login; it never grants a platform role)")
		}
		return code
	}
	user, err := op.CreateUser(ctx, admin.CreateUserInput{Email: email.value, Password: password.value,
		Username: username.ptr(), FullName: fullName.ptr(), Superuser: *superuser})
	if err != nil {
		return report(env, accountRedactor(env), err)
	}
	fmt.Fprintf(env.Stdout, "Created user: %s (id: %s)\n", user.Email, user.ID)
	if *superuser {
		fmt.Fprintln(env.Stdout, "  [superuser]")
	}
	return cli.ExitOK
}

// secretFlag is a string flag that holds a secret and also has a --<name>-stdin form.
type secretFlag interface {
	Set(string) error
	wasSet() bool
}

// secretFromStdin settles one secret flag that also has a --<name>-stdin form.
// With the stdin form it reads the first line of standard input into v (an
// empty line is a refusal, and so is giving both forms). With only the argv
// form it prints a WARN that names the flag and never its value: an argv value
// shows in the process list and the shell history. ok false means the exit
// code in code.
func secretFromStdin(env cli.Env, name string, v secretFlag, useStdin bool) (code int, ok bool) {
	if !useStdin {
		if v.wasSet() {
			fmt.Fprintf(env.Stderr, "WARN: --%s puts the secret in the process list and the shell history; use --%s-stdin\n", name, name)
		}
		return 0, true
	}
	if v.wasSet() {
		fmt.Fprintf(env.Stderr, "argument error: --%s and --%s-stdin are mutually exclusive\n", name, name)
		return cli.ExitUsage, false
	}
	line, err := readPasswordLine(env.Stdin)
	if err != nil {
		fmt.Fprintf(env.Stderr, "argument error: --%s-stdin needs a value on the first line of standard input\n", name)
		return cli.ExitUsage, false
	}
	v.Set(line)
	return 0, true
}

// readPasswordLine reads the first line of r without its line ending (LF or CRLF;
// a last line with no line ending is returned byte for byte). An empty
// or missing line is an error: a password that is not given must not turn into
// the empty password.
func readPasswordLine(r io.Reader) (string, error) {
	if r == nil {
		return "", io.EOF
	}
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && (err != io.EOF || line == "") {
		return "", io.EOF
	}
	// Only a line ending (LF or CRLF) is removed. Bytes of a last line that has no
	// line ending belong to the secret, a trailing CR included (CHAOS-7780 r1 P1).
	if strings.HasSuffix(line, "\n") {
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	}
	if line == "" {
		return "", io.EOF
	}
	return line, nil
}

// pad is Python's f"{text:<width}": left-aligned, padded to width code points.
func pad(text string, width int) string {
	if n := len([]rune(text)); n < width {
		return text + strings.Repeat(" ", width-n)
	}
	return text
}

func yesNo(value bool) string {
	if value {
		return "Yes"
	}
	return "No"
}

func runUsersList(ctx context.Context, env cli.Env) int {
	flags := newAccountFlags(env, "dho admin users list")
	limit := flags.Int("limit", 100, "max users to list")
	includeInactive := flags.Bool("include-inactive", false, "include inactive users")
	if code, ok := parseArgs(flags, env); !ok {
		return code
	}
	op, closePool, code := accountOperator(ctx, env)
	defer closePool()
	if code != 0 {
		return code
	}
	users, err := op.ListUsers(ctx, *limit, *includeInactive)
	if err != nil {
		return report(env, accountRedactor(env), err)
	}
	if len(users) == 0 {
		fmt.Fprintln(env.Stdout, "No users found.")
		return cli.ExitOK
	}
	fmt.Fprintf(env.Stdout, "%s %s %s %s %s\n", pad("ID", 40), pad("Email", 30), pad("Username", 20), pad("Superuser", 10), pad("Active", 8))
	fmt.Fprintln(env.Stdout, strings.Repeat("-", 108))
	for _, user := range users {
		username := ""
		if user.Username != nil {
			username = *user.Username
		}
		fmt.Fprintf(env.Stdout, "%s %s %s %s %s\n", pad(user.ID.String(), 40), pad(user.Email, 30), pad(username, 20),
			pad(yesNo(user.IsSuperuser), 10), pad(yesNo(user.IsActive), 8))
	}
	return cli.ExitOK
}

func runUsersUpdate(ctx context.Context, env cli.Env) int {
	flags := newAccountFlags(env, "dho admin users update")
	var id, email, username, newEmail, newUsername, fullName, password, org, role, removeFromOrg, actor optString
	flags.Var(&id, "id", "user id to update (identifier)")
	flags.Var(&email, "email", "email of the user to update (identifier)")
	flags.Var(&username, "username", "username of the user to update (identifier)")
	flags.Var(&newEmail, "new-email", "set a new email address")
	flags.Var(&newUsername, "new-username", "set a new username (an empty value clears it)")
	flags.Var(&fullName, "full-name", "set the user's full name")
	flags.Var(&password, "password", "set a new password, at least 12 characters, with a letter and a digit, not a common password, at most 72 bytes; revokes existing sessions")
	verified := optionalBool(flags, "verified", "set verified status (--verified / --no-verified)")
	superuser := optionalBool(flags, "superuser", "set superuser status (--superuser / --no-superuser)")
	active := optionalBool(flags, "active", "set active status (--active / --no-active)")
	flags.Var(&org, "org", "org slug or id: add the user to this org, or update their role")
	flags.Var(&role, "role", "membership role to set with --org: owner, admin, member or viewer")
	flags.Var(&removeFromOrg, "remove-from-org", "org slug or id: remove the user's membership from this org")
	flags.Var(&actor, "actor", "id or email of the user that acts for --org / --remove-from-org: an active owner or admin of the org, or a superuser (required with them)")
	passwordStdin := flags.Bool("password-stdin", false, "read the new password from the first line of standard input (instead of --password)")
	if code, ok := parseArgs(flags, env); !ok {
		return code
	}
	if code, ok := secretFromStdin(env, "password", &password, *passwordStdin); !ok {
		return code
	}
	if role.set {
		switch role.value {
		case "owner", "admin", "member", "viewer":
		default:
			fmt.Fprintf(env.Stderr, "argument error: --role must be one of owner, admin, member, viewer\n")
			return cli.ExitUsage
		}
	}
	if org.set && removeFromOrg.set {
		fmt.Fprintf(env.Stderr, "argument error: %s\n", admin.ErrOneMembershipStep.Message)
		return cli.ExitUsage
	}
	update := admin.UpdateUserInput{
		ID: id.ptr(), Email: email.ptr(), Username: username.ptr(),
		NewEmail: newEmail.ptr(), NewUsername: newUsername.ptr(), FullName: fullName.ptr(), Password: password.ptr(),
		Active: active.ptr(), Verified: verified.ptr(), Superuser: superuser.ptr(),
		MembershipOrg: org.ptr(), Role: role.ptr(), RemoveFromOrg: removeFromOrg.ptr(), Actor: actor.ptr(),
	}
	op, closePool, code := usersWriteOperator(ctx, env, update.WritesUsers(), update.Superuser != nil)
	defer closePool()
	if code != 0 {
		return code
	}
	if update.MembershipOrg != nil || update.RemoveFromOrg != nil {
		provisioner, code := provisionerFromEnv(env)
		if code != 0 {
			return code
		}
		op.Provisioner = provisioner
	}
	result, err := op.UpdateUser(ctx, update)
	if err != nil {
		return report(env, accountRedactor(env), err)
	}
	fmt.Fprintf(env.Stdout, "Updated user: %s (id: %s)\n", result.Email, result.ID)
	for _, change := range result.Changes {
		fmt.Fprintf(env.Stdout, "  %s\n", change)
	}
	return cli.ExitOK
}

// runUsersDelete is `dho admin users delete`. There is no Python verb to port: the API's delete_user is the model.
// By default the user is soft-deleted (the row stays, no login); --force deletes the row and every personal field for good and
// keeps the billing-audit, refund and impersonation rows with a null user (CHAOS-10019, D6051).
// Without --yes it reports what it would do and exits 1 (nothing was changed, and a script must not read it as done).
func runUsersDelete(ctx context.Context, env cli.Env) int {
	flags := newAccountFlags(env, "dho admin users delete")
	var id, email, username optString
	flags.Var(&id, "id", "user id to delete (identifier)")
	flags.Var(&email, "email", "email of the user to delete (identifier)")
	flags.Var(&username, "username", "username of the user to delete (identifier)")
	yes := flags.Bool("yes", false, "confirm the deletion (without it the user is only reported)")
	force := flags.Bool("force", false, "delete the user permanently (the default is a soft delete: the row stays and the login is off)")
	if code, ok := parseArgs(flags, env); !ok {
		return code
	}
	op, closePool, code := usersWriteOperator(ctx, env, true, false)
	defer closePool()
	if code != 0 {
		return code
	}
	logger := logging.NewJSON(env.Stderr, slog.LevelInfo)
	op.Logger = logger
	result, err := op.DeleteUser(ctx, admin.DeleteUserInput{ID: id.ptr(), Email: email.ptr(), Username: username.ptr(), Confirm: *yes, Force: *force})
	if err != nil {
		return report(env, accountRedactor(env), err)
	}
	if !result.Deleted {
		verb := "deactivate (soft delete)"
		if result.Mode == admin.DeleteForce {
			verb = "PERMANENTLY delete"
		}
		fmt.Fprintf(env.Stdout, "Would %s user: %s (id: %s, superuser: %t, active: %t, memberships: %d). Nothing was changed; add --yes to run it.\n",
			verb, result.User.Email, result.User.ID, result.User.IsSuperuser, result.User.IsActive, result.Memberships)
		return cli.ExitFailure
	}
	logger.InfoContext(ctx, "admin: user delete by the operator CLI", "user_id", result.User.ID.String(), "mode", string(result.Mode),
		"is_superuser", result.User.IsSuperuser, "was_active", result.User.IsActive, "memberships", result.Memberships)
	if result.Mode == admin.DeleteForce {
		fmt.Fprintf(env.Stdout, "Permanently deleted user: %s (id: %s)\n", result.User.Email, result.User.ID)
		for _, key := range sortedKeys(result.KeptReferences) {
			fmt.Fprintf(env.Stdout, "  kept %d row(s) in %s with the user reference set to null\n", result.KeptReferences[key], key)
		}
		return cli.ExitOK
	}
	if result.AlreadyInactive {
		fmt.Fprintf(env.Stdout, "User already inactive: %s (id: %s). Credentials ended again (token version advanced). Use --force to delete it permanently.\n", result.User.Email, result.User.ID)
		return cli.ExitOK
	}
	fmt.Fprintf(env.Stdout, "Soft-deleted user: %s (id: %s). The row is kept and the login is off; use --force to delete it permanently.\n", result.User.Email, result.User.ID)
	return cli.ExitOK
}

func sortedKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func runOrgsCreate(ctx context.Context, env cli.Env) int {
	flags := newAccountFlags(env, "dho admin orgs create")
	var id, name, slug, description, ownerEmail optString
	flags.Var(&id, "id", "organization id (a uuid; generated when omitted)")
	flags.Var(&name, "name", "organization name (required)")
	flags.Var(&slug, "slug", "URL-safe slug (generated when omitted; with --id a taken slug is refused)")
	flags.Var(&description, "description", "organization description")
	tier := flags.String("tier", "community", "subscription tier")
	flags.Var(&ownerEmail, "owner-email", "email of the initial owner")
	if code, ok := parseArgs(flags, env); !ok {
		return code
	}
	if !name.set {
		fmt.Fprintln(env.Stderr, "argument error: --name is required")
		return cli.ExitUsage
	}
	op, closePool, code := accountOperator(ctx, env)
	defer closePool()
	if code != 0 {
		return code
	}
	result, err := op.CreateOrg(ctx, admin.CreateOrgInput{ID: id.ptr(), Name: name.value, Slug: slug.ptr(), Description: description.ptr(),
		Tier: *tier, OwnerEmail: ownerEmail.ptr()})
	if err != nil {
		return report(env, accountRedactor(env), err)
	}
	logging.NewJSON(env.Stderr, slog.LevelInfo).InfoContext(ctx, "admin: org create by the operator CLI",
		"org_id", result.Org.ID.String(), "tier", result.Org.Tier, "id_given", id.set)
	fmt.Fprintf(env.Stdout, "Created organization: %s (slug: %s, id: %s)\n", result.Org.Name, result.Org.Slug, result.Org.ID)
	if result.OwnerEmail != "" {
		fmt.Fprintf(env.Stdout, "  Owner: %s\n", result.OwnerEmail)
	}
	return cli.ExitOK
}

func runOrgsList(ctx context.Context, env cli.Env) int {
	flags := newAccountFlags(env, "dho admin orgs list")
	limit := flags.Int("limit", 100, "max organizations to list")
	includeInactive := flags.Bool("include-inactive", false, "include inactive organizations")
	if code, ok := parseArgs(flags, env); !ok {
		return code
	}
	op, closePool, code := accountOperator(ctx, env)
	defer closePool()
	if code != 0 {
		return code
	}
	orgs, err := op.ListOrgs(ctx, *limit, *includeInactive)
	if err != nil {
		return report(env, accountRedactor(env), err)
	}
	if len(orgs) == 0 {
		fmt.Fprintln(env.Stdout, "No organizations found.")
		return cli.ExitOK
	}
	fmt.Fprintf(env.Stdout, "%s %s %s %s %s\n", pad("ID", 40), pad("Slug", 20), pad("Name", 30), pad("Tier", 10), pad("Active", 8))
	fmt.Fprintln(env.Stdout, strings.Repeat("-", 108))
	for _, org := range orgs {
		fmt.Fprintf(env.Stdout, "%s %s %s %s %s\n", pad(org.ID.String(), 40), pad(org.Slug, 20), pad(org.Name, 30), pad(org.Tier, 10), pad(yesNo(org.IsActive), 8))
	}
	return cli.ExitOK
}
