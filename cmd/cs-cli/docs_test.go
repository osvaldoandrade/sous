package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/doccheck"
)

// Every `cs` command the documentation shows exists, with every flag it is
// shown with. The roadmap is left out: it describes work proposed before it
// was done.
func TestTheDocumentedCommandsExist(t *testing.T) {
	setupConfigHome(t)
	root, err := doccheck.Root()
	if err != nil {
		t.Fatal(err)
	}
	docs, err := doccheck.Documents(root)
	if err != nil {
		t.Fatal(err)
	}
	var problems []string
	checked := 0
	for _, d := range docs {
		if strings.HasPrefix(d.Path, "roadmap/") {
			continue
		}
		for _, c := range doccheck.Commands(d) {
			checked++
			if err := checkDocumentedCommand(c.Args); err != nil {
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

func checkDocumentedCommand(args []string) error {
	if len(args) == 0 || isHelpFlag(args[0]) || args[0] == "--version" || placeholder(args[0]) {
		return nil
	}
	c, rest, ok := lookup(args)
	if !ok {
		g := longestGroup(args)
		if g == "" {
			return fmt.Errorf("no command %q", args[0])
		}
		rest := args[len(strings.Fields(g)):]
		if len(rest) == 0 || placeholder(rest[0]) || isHelpFlag(rest[0]) {
			return nil
		}
		return fmt.Errorf("no command %q", g+" "+rest[0])
	}
	f := describe(c)
	if f == nil {
		return fmt.Errorf("cs %s did not describe its flags", c.path)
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
		if f.Lookup(name) == nil {
			return fmt.Errorf("cs %s has no flag --%s", c.path, name)
		}
	}
	return nil
}

func TestCheckDocumentedCommand(t *testing.T) {
	setupConfigHome(t)
	good := []string{
		"fn publish hello --draft d1 --alias prod",
		"fn publish <name> [--alias <alias>]",
		"fn invoke hello@prod -o json",
		"fn --help",
		"fn <subcommand>",
		"auth login --credential-file=k",
		"--version",
		"<command> --help",
	}
	for _, g := range good {
		if err := checkDocumentedCommand(strings.Fields(g)); err != nil {
			t.Errorf("cs %s: %v", g, err)
		}
	}
	bad := map[string]string{
		"fn list":                       `no command "fn list"`,
		"fn check-determinism":          `no command "fn check-determinism"`,
		"logs activations":              `no command "logs"`,
		"fn publish hello --kind x":     "cs fn publish has no flag --kind",
		"cadence worker list":           `no command "cadence worker list"`,
		"fn draft upload x --workflow":  "cs fn draft upload has no flag --workflow",
		"schedule create t --cron=* --": "cs schedule create has no flag --cron",
	}
	for b, want := range bad {
		err := checkDocumentedCommand(strings.Fields(b))
		if err == nil || err.Error() != want {
			t.Errorf("cs %s: %v, want %q", b, err, want)
		}
	}
}
