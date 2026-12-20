package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/osvaldoandrade/sous/internal/version"
)

// command is one command of the CLI. The table in allCommands is the only
// list of them: the dispatcher, `cs help` and the test that checks the
// commands the documentation names all read it.
type command struct {
	// path is what follows `cs`: "fn alias set".
	path string
	// args are the positional arguments and the flags a call cannot do
	// without, as the usage line shows them.
	args    string
	summary string
	run     func(args []string) error
}

func allCommands() []command {
	return []command{
		{"auth login", "[--credential-file <file>]", "Log in with a Tikti API key of the tenant and keep the session alive.", authLogin},
		{"auth whoami", "", "Show who the session is, for which tenant and with which roles.", authWhoami},
		{"auth token", "", "Print an access token that is still valid, for other tools.", authToken},
		{"auth logout", "", "Remove the saved session.", authLogout},
		{"fn init", "<dir>", "Write a new function from a template.", fnInit},
		{"fn create", "<name>", "Create a function.", fnCreate},
		{"fn test", "[--path <dir>] [--event <file>]", "Run a function from a directory on this machine, without the platform.", fnTest},
		{"fn draft upload", "<name> [--path <dir>]", "Upload a function's code as a draft.", fnDraftUpload},
		{"fn publish", "<name> --draft <id>", "Publish a draft as the next version of the function.", fnPublish},
		{"fn alias set", "<name> <alias> --version <n>", "Point an alias at a version.", fnAliasSet},
		{"fn invoke", "<name>@<alias|version>", "Invoke a function and print its result.", fnInvoke},
		{"fn logs", "--activation <id>", "Print the logs of an activation, or follow them with --follow.", fnLogs},
		{"http invoke", "<path>", "Send a request to a path of the API with the session's token.", httpInvoke},
		{"schedule create", "<name> --fn <name>@<alias|version>", "Invoke a function at a fixed interval.", scheduleCreate},
		{"schedule delete", "<name>", "Delete a schedule.", scheduleDelete},
		{"cadence worker create", "<name> --domain <d> --tasklist <t> --worker-id <w> --activity <type>=<name>@<alias>", "Run a function as a Cadence activity.", cadenceWorkerCreate},
		{"doctor", "", "Check the session, the control plane and the local runtime.", handleDoctor},
		{"version", "", "Print the version of cs.", runVersion},
		{"help", "[<command>]", "Show the commands, or the usage and flags of one.", runHelp},
	}
}

// groups are the first words that several commands share.
func groups() []string {
	seen := map[string]bool{}
	var out []string
	for _, c := range allCommands() {
		words := strings.Fields(c.path)
		for i := 1; i < len(words); i++ {
			g := strings.Join(words[:i], " ")
			if !seen[g] {
				seen[g] = true
				out = append(out, g)
			}
		}
	}
	return out
}

// lookup finds the command that args start with.
func lookup(args []string) (command, []string, bool) {
	var best command
	bestLen := 0
	for _, c := range allCommands() {
		words := strings.Fields(c.path)
		if len(words) <= bestLen || len(args) < len(words) {
			continue
		}
		if strings.Join(args[:len(words)], " ") == c.path {
			best, bestLen = c, len(words)
		}
	}
	if bestLen == 0 {
		return command{}, nil, false
	}
	return best, args[bestLen:], true
}

// longestGroup finds the group that args start with.
func longestGroup(args []string) string {
	found := ""
	for _, g := range groups() {
		words := strings.Fields(g)
		if len(args) >= len(words) && strings.Join(args[:len(words)], " ") == g && len(g) > len(found) {
			found = g
		}
	}
	return found
}

func isHelpFlag(arg string) bool {
	switch arg {
	case "-h", "-help", "--help":
		return true
	}
	return false
}

// dispatch runs the command that args name.
func dispatch(args []string) error {
	if len(args) == 0 {
		printOverview(os.Stdout)
		return usageError("a command is required\nrun: cs help")
	}
	// The output format may come before the command, as in cs -o json version.
	if len(args) >= 2 && (args[0] == "-o" || args[0] == "--output") {
		args = append(append([]string{}, args[2:]...), args[0], args[1])
	} else if strings.HasPrefix(args[0], "-o=") || strings.HasPrefix(args[0], "--output=") {
		args = append(append([]string{}, args[1:]...), args[0])
	}
	if len(args) == 0 || strings.HasPrefix(args[0], "-o") && !isHelpFlag(args[0]) || strings.HasPrefix(args[0], "--output") {
		printOverview(os.Stdout)
		return usageError("a command is required\nrun: cs help")
	}
	switch {
	case isHelpFlag(args[0]):
		return runHelp(args[1:])
	case args[0] == "--version" || args[0] == "-version":
		return runVersion(args[1:])
	}
	if c, rest, ok := lookup(args); ok {
		return c.run(rest)
	}
	if g := longestGroup(args); g != "" {
		rest := args[len(strings.Fields(g)):]
		switch {
		case len(rest) == 0:
			printGroup(os.Stdout, g)
			return usageError(fmt.Sprintf("%s subcommand required\nrun: cs %s --help", g, g))
		case isHelpFlag(rest[0]):
			printGroup(os.Stdout, g)
			return nil
		default:
			return usageError(fmt.Sprintf("unknown %s subcommand: %s\nrun: cs %s --help", g, rest[0], g))
		}
	}
	return usageError(fmt.Sprintf("unknown command: %s\nrun: cs help", args[0]))
}

// flags is the flag set of one command. Every command has -o/--output.
type flags struct {
	*flag.FlagSet
	path   string
	output string
}

func newFlags(path string) *flags {
	f := &flags{FlagSet: flag.NewFlagSet(path, flag.ContinueOnError), path: path}
	f.SetOutput(io.Discard)
	f.Usage = func() {}
	f.StringVar(&f.output, "output", "text", "Output format: text or json")
	f.StringVar(&f.output, "o", "text", "Output format: text or json")
	return f
}

// errHelp ends a command that printed its help: nothing failed.
var errHelp = errors.New("help shown")

// errDescribed ends a command that only gave its flags to describe.
var errDescribed = errors.New("described")

// describing, when set, receives the flags of the command that runs and
// stops it before it does anything. `cs help` and the documentation check
// list the flags of a command this way, so every command parses its flags
// before it does anything else.
var describing func(*flags)

// parse reads the arguments of the command.
func (f *flags) parse(args []string) error {
	if describing != nil {
		describing(f)
		return errDescribed
	}
	if err := f.Parse(reorderFlags(f.FlagSet, args)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			c, _, _ := lookup(strings.Fields(f.path))
			printCommandHelp(os.Stdout, c, f)
			return errHelp
		}
		return usageError(fmt.Sprintf("%v\nrun: cs %s --help", err, f.path))
	}
	switch f.output {
	case "text", "json":
	default:
		return usageError(fmt.Sprintf("invalid --output %q: use text or json", f.output))
	}
	return nil
}

func (f *flags) json() bool { return f.output == "json" }

// isSet reports whether the arguments gave the flag name, even with its
// default value.
func (f *flags) isSet(name string) bool {
	set := false
	f.Visit(func(fl *flag.Flag) { set = set || fl.Name == name })
	return set
}

// describe returns the flags of a command without running it.
func describe(c command) *flags {
	var got *flags
	describing = func(f *flags) { got = f }
	defer func() { describing = nil }()
	_ = c.run(nil)
	return got
}

// flagInfo is one flag as `cs help` shows it.
type flagInfo struct {
	Name    string `json:"name"`
	Short   string `json:"short,omitempty"`
	Type    string `json:"type,omitempty"`
	Default string `json:"default,omitempty"`
	Usage   string `json:"usage"`
}

func flagInfos(f *flags) []flagInfo {
	var out []flagInfo
	f.VisitAll(func(fl *flag.Flag) {
		if fl.Name == "o" {
			return
		}
		typ, usage := flag.UnquoteUsage(fl)
		info := flagInfo{Name: fl.Name, Type: typ, Usage: usage}
		if fl.Name == "output" {
			info.Short = "o"
		}
		if fl.DefValue != "" && fl.DefValue != "false" && fl.DefValue != "0" && fl.DefValue != "0s" {
			info.Default = fl.DefValue
		}
		out = append(out, info)
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func usageLine(c command) string {
	line := "cs " + c.path
	if c.args != "" {
		line += " " + c.args
	}
	return line + " [flags]"
}

func printCommandHelp(w io.Writer, c command, f *flags) {
	_, _ = fmt.Fprintf(w, "Usage: %s\n\n%s\n\nFlags:\n", usageLine(c), c.summary)
	tw := tabwriter.NewWriter(w, 0, 4, 3, ' ', 0)
	for _, fl := range flagInfos(f) {
		name := "    --" + fl.Name
		if fl.Short != "" {
			name = "-" + fl.Short + ", --" + fl.Name
		}
		if fl.Type != "" {
			name += " " + fl.Type
		}
		usage := fl.Usage
		switch {
		case fl.Default == "":
		case fl.Type == "string":
			usage += fmt.Sprintf(" (default %q)", fl.Default)
		default:
			usage += " (default " + fl.Default + ")"
		}
		_, _ = fmt.Fprintf(tw, "  %s\t%s\n", name, usage)
	}
	_ = tw.Flush()
}

func printOverview(w io.Writer) {
	_, _ = fmt.Fprintln(w, "cs is the command line of Sous: it publishes functions and invokes them.")
	_, _ = fmt.Fprintln(w, "\nUsage: cs <command> [arguments] [flags]\n\nCommands:")
	tw := tabwriter.NewWriter(w, 0, 4, 3, ' ', 0)
	for _, c := range allCommands() {
		_, _ = fmt.Fprintf(tw, "  %s\t%s\n", c.path, c.summary)
	}
	_ = tw.Flush()
	_, _ = fmt.Fprintln(w, "\nStart with: cs auth login\nRun cs <command> --help for its usage and flags. Every command takes -o json.")
}

func printGroup(w io.Writer, group string) {
	_, _ = fmt.Fprintf(w, "Usage: cs %s <command> [arguments] [flags]\n\nCommands:\n", group)
	tw := tabwriter.NewWriter(w, 0, 4, 3, ' ', 0)
	for _, c := range allCommands() {
		if strings.HasPrefix(c.path, group+" ") {
			_, _ = fmt.Fprintf(tw, "  %s\t%s\n", c.path, c.summary)
		}
	}
	_ = tw.Flush()
}

// commandInfo is one command as `cs help -o json` shows it.
type commandInfo struct {
	Command string     `json:"command"`
	Usage   string     `json:"usage"`
	Summary string     `json:"summary"`
	Flags   []flagInfo `json:"flags"`
}

func runHelp(args []string) error {
	f := newFlags("help")
	if err := f.parse(args); err != nil {
		return err
	}
	infos := func(prefix string) []commandInfo {
		var out []commandInfo
		for _, c := range allCommands() {
			if prefix == "" || strings.HasPrefix(c.path, prefix+" ") {
				out = append(out, commandInfo{Command: c.path, Usage: usageLine(c), Summary: c.summary, Flags: flagInfos(describe(c))})
			}
		}
		return out
	}
	if f.NArg() == 0 {
		if f.json() {
			return printJSON(os.Stdout, infos(""))
		}
		printOverview(os.Stdout)
		return nil
	}
	if c, rest, ok := lookup(f.Args()); ok && len(rest) == 0 {
		if f.json() {
			return printJSON(os.Stdout, commandInfo{Command: c.path, Usage: usageLine(c), Summary: c.summary, Flags: flagInfos(describe(c))})
		}
		printCommandHelp(os.Stdout, c, describe(c))
		return nil
	}
	name := strings.Join(f.Args(), " ")
	for _, g := range groups() {
		if g == name {
			if f.json() {
				return printJSON(os.Stdout, infos(g))
			}
			printGroup(os.Stdout, g)
			return nil
		}
	}
	return usageError(fmt.Sprintf("unknown command: %s\nrun: cs help", name))
}

func runVersion(args []string) error {
	f := newFlags("version")
	if err := f.parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return usageError("usage: cs version")
	}
	info := version.Get()
	if f.json() {
		return printJSON(os.Stdout, info)
	}
	fmt.Println("cs", info.String())
	return nil
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// printAnswer prints the JSON body the control plane answered with. It is
// already JSON, so both output formats print it as it came.
func printAnswer(body []byte) {
	fmt.Println(strings.TrimSpace(string(body)))
}
