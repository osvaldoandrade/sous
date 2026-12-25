// Package cli is cs, the command line of Sous: a thin shell over the Go SDK
// (package client), built on cobra. Its commands follow the services of the
// SDK one to one, and every one of them prints in the format of -o and ends
// with an exit status decided by package failure.
//
// cmd/cs-cli builds an App from the operating system and runs it; tests
// build one from buffers and fakes. Nothing in the CLI reads a global: what
// it takes from the process is in the App, and what one run of it decides is
// in the commands that run builds.
package cli

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/version"
)

// The variables of the environment that cs reads.
const (
	// EnvProfile names the profile when --profile does not.
	EnvProfile = "CS_PROFILE"
	// EnvAPIURL, EnvGatewayURL, EnvTenant and EnvNamespace override the
	// fields of the profile.
	EnvAPIURL     = "CS_API_URL"
	EnvGatewayURL = "CS_GATEWAY_URL"
	EnvTenant     = "CS_TENANT"
	EnvNamespace  = "CS_NAMESPACE"
	// EnvCredential is the API key of cs auth login, and EnvToken its access
	// token, when no flag gives one. They are the names of variables.
	EnvCredential = "CS_CREDENTIAL" //nolint:gosec // G101: the name of a variable, not a credential
	EnvToken      = "CS_TOKEN"
)

// App is what cs takes from the process it runs in.
type App struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// LookupEnv reads a variable of the environment.
	LookupEnv func(key string) (string, bool)
	// ConfigDir is the user's configuration directory (os.UserConfigDir),
	// where cs keeps its profiles; empty when the user has none.
	ConfigDir string
	// HTTPClient sends the requests of cs.
	HTTPClient *http.Client
	// Now is the clock.
	Now func() time.Time
	// Version is the build of cs.
	Version version.Info
	// Runtimes builds the runtimes that cs fn test runs functions on
	// besides cs-js. Only the program wires runtimes (internal/archtest).
	Runtimes runtime.Assembler
	// Stack opens, for cs fn test --stack, the services of the Sous
	// installation whose server the file configFile configures, as a
	// function of tenant reaches them. It fails with a *StackConfigError
	// when the file cannot be used, and with any other error when the
	// services do not answer. Nil when this build of cs has no such
	// services, and --stack says so. Only the program puts concrete
	// adapters together (internal/archtest).
	Stack func(ctx context.Context, configFile, tenant string) (StackServices, error)
	// ReadSecret asks for a secret on the terminal without showing it. ok is
	// false when standard input is not a terminal.
	ReadSecret func(prompt string) (secret []byte, ok bool, err error)
	// LookPath finds a program on the PATH, as exec.LookPath does.
	LookPath func(file string) (string, error)
	// Keychain keeps the credentials of the profiles of the keychain store
	// (cs auth login --credential-store keychain); nil for none, and such a
	// profile cannot be used.
	Keychain profile.Keychain
}

// StackServices are the services of a Sous installation as cs fn test
// --stack gives them to the function it runs, a function of one tenant.
type StackServices struct {
	// Wiring is where the keys of the function live, where its messages go
	// and the sizes its outcome is cut to: those of the installation.
	Wiring runtime.Wiring
	// Egress is what the installation checks the hosts of the requests of
	// the tenant's functions against, its egress policy; nil when the tenant
	// has none.
	Egress *egress.Matcher
	// Close closes what was opened for the run. Nil closes nothing.
	Close func() error
}

// StackConfigError is the failure of an App.Stack whose configuration file
// cannot be used: it cannot be read, or it is not the configuration of a
// Sous server.
type StackConfigError struct {
	// Err says what is wrong with the file.
	Err error
}

// Error is what is wrong with the file.
func (e *StackConfigError) Error() string { return e.Err.Error() }

// Unwrap returns what is wrong with the file.
func (e *StackConfigError) Unwrap() error { return e.Err }

// Run runs cs with args, the arguments after the name of the program, and
// returns its exit status.
func (a App) Run(ctx context.Context, args []string) int {
	a = a.withDefaults()
	c := &cli{app: a}
	// Each command takes ctx from cobra, as cmd.Context().
	root := c.root() //nolint:contextcheck // see above
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return failure.ExitOK
	}
	err = explain(err)
	_ = failure.Write(a.Stderr, err, c.wantsJSON())
	return failure.ExitCode(err)
}

// Command returns the command tree of cs, for the tools that read it, such
// as the generator of its reference.
func (a App) Command() *cobra.Command {
	return (&cli{app: a.withDefaults()}).root()
}

// withDefaults returns a with what it leaves out filled in with what does
// not touch the process: no input, output that goes nowhere, an empty
// environment, no terminal and no programs.
func (a App) withDefaults() App {
	if a.Stdin == nil {
		a.Stdin = strings.NewReader("")
	}
	if a.Stdout == nil {
		a.Stdout = io.Discard
	}
	if a.Stderr == nil {
		a.Stderr = io.Discard
	}
	if a.LookupEnv == nil {
		a.LookupEnv = func(string) (string, bool) { return "", false }
	}
	if a.HTTPClient == nil {
		a.HTTPClient = &http.Client{}
	}
	if a.Now == nil {
		a.Now = time.Now
	}
	if a.ReadSecret == nil {
		a.ReadSecret = func(string) ([]byte, bool, error) { return nil, false, nil }
	}
	if a.LookPath == nil {
		a.LookPath = func(file string) (string, error) { return "", errors.New(file + ": no programs to look for") }
	}
	return a
}

// cli is one run of cs: the app, and what the global flags say.
type cli struct {
	app App

	outputName  string
	profileFlag string
	namespace   string
	printer     *output.Printer
	store       *profile.Store
}

func (c *cli) root() *cobra.Command {
	root := &cobra.Command{
		Use:   "cs",
		Short: "cs is the command line of Sous: it publishes functions and invokes them",
		Long: "cs is the command line of Sous: it publishes functions and invokes them.\n\n" +
			"Start with cs auth login. Every command takes -o text, json, yaml or table;\n" +
			"with -o json, an error is JSON on standard error too.\n\n" + exitCodesHelp(),
		Version:           c.app.Version.String(),
		SilenceErrors:     true,
		SilenceUsage:      true,
		PersistentPreRunE: c.before,
		Args:              cobra.ArbitraryArgs,
		RunE:              group,
	}
	root.SetIn(c.app.Stdin)
	root.SetOut(c.app.Stdout)
	root.SetErr(c.app.Stderr)
	root.SetVersionTemplate("cs {{.Version}}\n")
	root.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		return failure.Usage(err.Error(), "run "+cmd.CommandPath()+" --help")
	})
	flags := root.PersistentFlags()
	flags.StringVarP(&c.outputName, "output", "o", string(output.Text), "Output format: text, json, yaml or table")
	flags.StringVar(&c.profileFlag, "profile", "", "Profile to use (default: $"+EnvProfile+", the one of cs profile use, or "+profile.DefaultName+")")
	flags.StringVarP(&c.namespace, "namespace", "n", "", "Namespace of the command (default: $"+EnvNamespace+", the profile's, or default)")
	_ = root.RegisterFlagCompletionFunc("output", func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
		names := make([]string, 0, len(output.Formats()))
		for _, f := range output.Formats() {
			names = append(names, string(f))
		}
		return names, cobra.ShellCompDirectiveNoFileComp
	})

	root.AddCommand(
		c.authCommand(),
		c.profileCommand(),
		c.fnCommand(),
		c.publishCommand(),
		c.aliasCommand(),
		c.invokeCommand(),
		c.httpCommand(),
		c.activationCommand(),
		c.logsCommand(),
		c.scheduleCommand(),
		c.subscriptionCommand(),
		c.workerCommand(),
		c.egressCommand(),
		c.auditCommand(),
		c.signingKeyCommand(),
		c.namespaceCommand(),
		c.infoCommand(),
		c.doctorCommand(),
		c.versionCommand(),
		// The names that cs had before its commands followed the SDK.
		hiddenGroup("cadence", "Cadence worker bindings: the same as cs worker", c.workerCommand()),
		hiddenGroup("codeq", "codeQ subscriptions: the same as cs subscription", c.subscriptionCommand()),
	)
	root.InitDefaultHelpCmd()
	root.InitDefaultCompletionCmd()
	return root
}

// before runs before every command: it reads the global flags.
func (c *cli) before(*cobra.Command, []string) error {
	f, err := output.Parse(c.outputName)
	if err != nil {
		return failure.Usage(err.Error(), "")
	}
	c.printer = output.NewPrinter(c.app.Stdout, f)
	return nil
}

// wantsJSON reports whether -o asks for JSON, also when the command failed
// before it read its flags.
func (c *cli) wantsJSON() bool {
	f, err := output.Parse(c.outputName)
	return err == nil && f == output.JSON
}

// exitCodesHelp is the part of the help that lists the exit statuses.
func exitCodesHelp() string {
	var b strings.Builder
	b.WriteString("Exit codes:\n")
	for _, s := range failure.ExitStatuses() {
		b.WriteString("  " + strconv.Itoa(s.Code) + "  " + s.Meaning + "\n")
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// group is the run of a command that only groups others: called alone or
// with a word that is none of its commands, it says so.
func group(cmd *cobra.Command, args []string) error {
	if len(args) == 0 {
		cmd.SetOut(cmd.ErrOrStderr())
		_ = cmd.Help()
		return failure.Usage(cmd.CommandPath()+" needs a command", "run "+cmd.CommandPath()+" --help")
	}
	message := "unknown command " + quote(args[0]) + " for " + quote(cmd.CommandPath())
	if suggestions := cmd.SuggestionsFor(args[0]); len(suggestions) > 0 {
		message += "; did you mean " + strings.Join(suggestions, " or ") + "?"
	}
	return failure.Usage(message, "run "+cmd.CommandPath()+" --help")
}

// newGroup returns a command that groups children.
func newGroup(use, short string, children ...*cobra.Command) *cobra.Command {
	cmd := &cobra.Command{Use: use, Short: short, Args: cobra.ArbitraryArgs, RunE: group}
	cmd.AddCommand(children...)
	return cmd
}

// hiddenGroup is a group that help does not list, for the names cs keeps
// from before.
func hiddenGroup(use, short string, children ...*cobra.Command) *cobra.Command {
	cmd := newGroup(use, short, children...)
	cmd.Hidden = true
	return cmd
}

func quote(s string) string { return `"` + s + `"` }
