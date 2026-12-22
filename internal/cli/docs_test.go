package cli

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/osvaldoandrade/sous/internal/cli/clidoc"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/doccheck"
)

var update = flag.Bool("update", false, "write the reference of the CLI in the wiki")

// referencePath is the page of the wiki that clidoc writes.
const referencePath = "wiki/Reference-CLI.md"

// Every `cs` command the documentation shows exists, with every flag it is
// shown with. The roadmap is left out, as it describes work proposed before
// it was done, and so is the migration guide, which names what is gone.
func TestTheDocumentedCommandsExist(t *testing.T) {
	root, err := doccheck.Root()
	if err != nil {
		t.Fatal(err)
	}
	docs, err := doccheck.Documents(root)
	if err != nil {
		t.Fatal(err)
	}
	tree := newHarness(t).app(nil, nil).Command()
	var problems []string
	checked := 0
	for _, d := range docs {
		if strings.HasPrefix(d.Path, "roadmap/") || d.Path == "wiki/Operators-Migrations.md" {
			continue
		}
		for _, c := range doccheck.Commands(d) {
			checked++
			if err := checkDocumentedCommand(tree, c.Args); err != nil {
				problems = append(problems, fmt.Sprintf("%s:%d: cs %s: %v", d.Path, c.Line, strings.Join(c.Args, " "), err))
			}
		}
	}
	if checked < 50 {
		t.Fatalf("found only %d commands in the documentation", checked)
	}
	if len(problems) > 0 {
		t.Fatalf("%d documented commands do not exist:\n%s", len(problems), strings.Join(problems, "\n"))
	}
}

// placeholder reports whether a word of a documented command stands for
// something the reader fills in, such as <name> or [flags].
func placeholder(word string) bool {
	return strings.HasPrefix(word, "<") || strings.HasPrefix(word, "{") || strings.HasPrefix(word, "$") ||
		word == "..." || word == "…" || strings.HasPrefix(word, "[")
}

func isHelp(word string) bool { return word == "-h" || word == "--help" || word == "help" }

// checkDocumentedCommand checks that args, the words after cs, name a
// command of tree and only flags it has.
func checkDocumentedCommand(tree *cobra.Command, args []string) error {
	if len(args) == 0 || isHelp(args[0]) || args[0] == "--version" || placeholder(args[0]) {
		return nil
	}
	cmd, rest, err := tree.Find(args)
	if err != nil || cmd == tree {
		return fmt.Errorf("no command %q", args[0])
	}
	if cmd.HasSubCommands() {
		for _, word := range rest {
			if strings.HasPrefix(word, "-") || placeholder(word) {
				continue
			}
			return fmt.Errorf("no command %q", cmd.CommandPath()+" "+word)
		}
	}
	for _, word := range rest {
		word = strings.Trim(word, "[]{}()|,")
		if !strings.HasPrefix(word, "-") || word == "-" || word == "--" {
			continue
		}
		name := strings.TrimLeft(word, "-")
		if i := strings.Index(name, "="); i >= 0 {
			name = name[:i]
		}
		if name == "" || placeholder(name) || name == "h" || name == "help" {
			continue
		}
		short := !strings.HasPrefix(word, "--")
		shown := "--" + name
		if short {
			// A short flag may carry its value, as -oyaml does.
			name = name[:1]
			shown = "-" + name
		}
		if lookup(cmd, name, short) == nil {
			return fmt.Errorf("%s has no flag %s", cmd.CommandPath(), shown)
		}
	}
	return nil
}

// lookup finds the flag name of cmd, its own or one of its parents'.
func lookup(cmd *cobra.Command, name string, short bool) *pflag.Flag {
	for c := cmd; c != nil; c = c.Parent() {
		for _, flags := range []*pflag.FlagSet{c.Flags(), c.PersistentFlags()} {
			f := flags.Lookup(name)
			if short {
				f = flags.ShorthandLookup(name)
			}
			if f != nil {
				return f
			}
		}
	}
	return nil
}

func TestCheckDocumentedCommand(t *testing.T) {
	tree := newHarness(t).app(nil, nil).Command()
	good := []string{
		"publish hello examples/hello --alias prod",
		"fn deploy <dir> [--alias <alias>]",
		"invoke hello@prod -o json",
		"invoke hello@prod -ojson",
		"fn --help",
		"fn <subcommand>",
		"auth login --credential-file=k",
		"--version",
		"<command> --help",
		"logs a1 --follow -n payments --profile prod",
		"cadence worker create w --domain d",
		"help fn",
	}
	for _, g := range good {
		if err := checkDocumentedCommand(tree, strings.Fields(g)); err != nil {
			t.Errorf("cs %s: %v", g, err)
		}
	}
	bad := map[string]string{
		"fn draft upload x":           `no command "cs fn draft"`,
		"fn check-determinism":        `no command "cs fn check-determinism"`,
		"bogus activations":           `no command "bogus"`,
		"publish hello --kind x":      "cs publish has no flag --kind",
		"cadence worker list --bogus": "cs cadence worker list has no flag --bogus",
		"schedule create t --fn=x@p":  "cs schedule create has no flag --fn",
		"logs a1 --format json":       "cs logs has no flag --format",
		"doctor --json":               "cs doctor has no flag --json",
		"invoke hello@prod -q":        "cs invoke has no flag -q",
	}
	for b, want := range bad {
		err := checkDocumentedCommand(tree, strings.Fields(b))
		if err == nil || err.Error() != want {
			t.Errorf("cs %s: %v, want %q", b, err, want)
		}
	}
}

// The reference of the CLI in the wiki is what the commands say about
// themselves. go test ./internal/cli -run TestTheReferenceIsCurrent -update
// writes it again.
func TestTheReferenceIsCurrent(t *testing.T) {
	var b bytes.Buffer
	if err := Reference(&b, newHarness(t).app(nil, nil)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "..", filepath.FromSlash(referencePath))
	if *update {
		if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, b.Bytes()) {
		t.Fatalf("%s is not the reference of the commands: run go test ./internal/cli -run TestTheReferenceIsCurrent -update", referencePath)
	}
}

// The reference lists the exit statuses and every command.
func TestTheReference(t *testing.T) {
	var b bytes.Buffer
	app := newHarness(t).app(nil, nil)
	if err := Reference(&b, app); err != nil {
		t.Fatal(err)
	}
	page := b.String()
	for _, s := range failure.ExitStatuses() {
		if !strings.Contains(page, "| `"+strconv.Itoa(s.Code)+"` | "+s.Meaning) {
			t.Errorf("the reference does not list exit %d", s.Code)
		}
	}
	for _, cmd := range clidoc.Commands(app.Command()) {
		if !strings.Contains(page, "\n## "+cmd.CommandPath()+"\n") {
			t.Errorf("the reference has no section for %s", cmd.CommandPath())
		}
	}
}
