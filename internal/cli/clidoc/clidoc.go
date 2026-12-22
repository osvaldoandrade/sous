// Package clidoc writes the reference of a command line built on cobra as
// a Markdown page: a section for each command that its help lists, with
// the usage line, the description, the examples, the flags and the
// operations of the API the command calls. The page is generated, so that it
// says what the commands say about themselves.
package clidoc

import (
	"bytes"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Options say what the page has besides the commands.
type Options struct {
	// Title is the heading of the page.
	Title string
	// Preamble is the Markdown between the heading and the commands.
	Preamble string
	// Operations returns the operations of the API a command calls; nil
	// when there are none to show.
	Operations func(cmd *cobra.Command) []string
	// OperationLink returns the link of an operation, or "" for none.
	OperationLink func(operation string) string
}

// Markdown writes the reference of the commands under root to w.
func Markdown(w io.Writer, root *cobra.Command, opts Options) error {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# %s\n\n", opts.Title)
	if opts.Preamble != "" {
		b.WriteString(strings.TrimSpace(opts.Preamble) + "\n\n")
	}
	if flags := root.PersistentFlags(); flags.HasAvailableFlags() {
		b.WriteString("## Global flags\n\nEvery command takes these flags.\n\n")
		writeFlags(&b, flags)
	}
	for _, cmd := range Commands(root) {
		writeCommand(&b, cmd, opts)
	}
	_, err := w.Write(bytes.TrimRight(b.Bytes(), "\n"))
	if err == nil {
		_, err = io.WriteString(w, "\n")
	}
	return err
}

// Commands returns the commands under root that its help lists, the groups
// before what they group, in the order of their paths.
func Commands(root *cobra.Command) []*cobra.Command {
	var out []*cobra.Command
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		for _, child := range c.Commands() {
			if !child.IsAvailableCommand() || child.IsAdditionalHelpTopicCommand() {
				continue
			}
			out = append(out, child)
			walk(child)
		}
	}
	walk(root)
	sort.SliceStable(out, func(i, j int) bool { return out[i].CommandPath() < out[j].CommandPath() })
	return out
}

func writeCommand(b *bytes.Buffer, cmd *cobra.Command, opts Options) {
	fmt.Fprintf(b, "## %s\n\n", cmd.CommandPath())
	b.WriteString(sentence(cmd.Short) + "\n\n")
	if cmd.HasAvailableSubCommands() {
		b.WriteString("| Command | Does |\n| --- | --- |\n")
		for _, child := range cmd.Commands() {
			if child.IsAvailableCommand() {
				fmt.Fprintf(b, "| [`%s`](#%s) | %s |\n", child.CommandPath(), anchor(child.CommandPath()), cell(sentence(child.Short)))
			}
		}
		b.WriteString("\n")
		return
	}
	fmt.Fprintf(b, "```text\n%s\n```\n\n", cmd.UseLine())
	if long := strings.TrimSpace(cmd.Long); long != "" && long != strings.TrimSpace(sentence(cmd.Short)) {
		b.WriteString(unwrap(long) + "\n\n")
	}
	if example := strings.TrimRight(cmd.Example, "\n"); example != "" {
		b.WriteString("Examples:\n\n```bash\n")
		for _, line := range strings.Split(example, "\n") {
			b.WriteString(strings.TrimPrefix(line, "  ") + "\n")
		}
		b.WriteString("```\n\n")
	}
	if flags := cmd.NonInheritedFlags(); flags.HasAvailableFlags() {
		writeFlags(b, flags)
	}
	if opts.Operations != nil {
		if ops := opts.Operations(cmd); len(ops) > 0 {
			names := make([]string, len(ops))
			for i, op := range ops {
				names[i] = "`" + op + "`"
				if opts.OperationLink != nil {
					if link := opts.OperationLink(op); link != "" {
						names[i] = "[" + names[i] + "](" + link + ")"
					}
				}
			}
			b.WriteString("Calls " + strings.Join(names, ", ") + ".\n\n")
		}
	}
}

func writeFlags(b *bytes.Buffer, flags *pflag.FlagSet) {
	b.WriteString("| Flag | Default | Meaning |\n| --- | --- | --- |\n")
	flags.VisitAll(func(f *pflag.Flag) {
		if f.Hidden || f.Name == "help" {
			return
		}
		long := "--" + f.Name
		if typ, _ := pflag.UnquoteUsage(f); typ != "" {
			long += " <" + typ + ">"
		}
		name := "`" + long + "`"
		if f.Shorthand != "" {
			name = "`-" + f.Shorthand + "`, " + name
		}
		def := ""
		if f.DefValue != "" && f.DefValue != "false" && f.DefValue != "0" && f.DefValue != "[]" {
			def = "`" + f.DefValue + "`"
		}
		_, usage := pflag.UnquoteUsage(f)
		fmt.Fprintf(b, "| %s | %s | %s |\n", name, def, cell(sentence(usage)))
	})
	b.WriteString("\n")
}

// sentence ends s with a full stop.
func sentence(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || strings.HasSuffix(s, ".") || strings.HasSuffix(s, "?") {
		return s
	}
	return s + "."
}

// unwrap joins the lines of each paragraph of a help text, which wraps them
// for a terminal, into one.
func unwrap(text string) string {
	paragraphs := strings.Split(text, "\n\n")
	for i, p := range paragraphs {
		paragraphs[i] = strings.Join(strings.Fields(p), " ")
	}
	return strings.Join(paragraphs, "\n\n")
}

// cell keeps text in one cell of a table.
func cell(s string) string { return strings.ReplaceAll(s, "|", `\|`) }

// anchor is the anchor GitHub gives a heading.
func anchor(heading string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(heading) {
		switch {
		case r == ' ':
			b.WriteRune('-')
		case r == '-' || r == '_' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9':
			b.WriteRune(r)
		}
	}
	return b.String()
}
