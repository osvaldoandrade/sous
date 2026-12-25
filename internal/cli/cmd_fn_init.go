package cli

import (
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/cli/templates"
)

// templateEntry is a template as cs fn init --list prints it.
type templateEntry struct {
	Runtime     string `json:"runtime"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// initialized is what cs fn init prints.
type initialized struct {
	Dir      string   `json:"dir"`
	Runtime  string   `json:"runtime"`
	Template string   `json:"template"`
	Files    []string `json:"files"`
}

func (c *cli) fnInitCommand() *cobra.Command {
	var runtimeFlag, templateName string
	var listTemplates bool
	cmd := &cobra.Command{
		Use:   "init <dir>",
		Short: "Write a new function from a template",
		Long: "Write a new function into a directory, created if needed: its manifest.json, the\n" +
			"code of a template and the declarations of what its runtime gives it, cs.d.ts for\n" +
			"js and cs.pyi, the module cs, for python; the packages @osvaldoandrade/sous-function\n" +
			"(npm) and sous-function (PyPI) ship the same declarations. A wasm function is a Rust\n" +
			"crate on the crate sous-function of this release, Cargo.toml and src/lib.rs, with a\n" +
			"README on building module.wasm. The name of the function is that of the directory.",
		Example: "  cs fn init hello\n  cs fn init greeter --runtime python\n  cs fn init nightly --template scheduled-job\n  cs fn init --list",
		Args: func(cmd *cobra.Command, args []string) error {
			if listTemplates {
				return positional()(cmd, args)
			}
			return positional("<dir>")(cmd, args)
		},
		RunE: func(_ *cobra.Command, args []string) error {
			if listTemplates {
				return c.listTemplates()
			}
			return c.initFunction(args[0], runtimeFlag, templateName)
		},
	}
	f := cmd.Flags()
	f.StringVar(&runtimeFlag, "runtime", "js", "Runtime: js, python or wasm")
	f.StringVar(&templateName, "template", templates.Default, "Template (see --list)")
	f.BoolVar(&listTemplates, "list", false, "List the templates of every runtime")
	_ = cmd.RegisterFlagCompletionFunc("runtime", cobra.FixedCompletions(runtimeFlags(), cobra.ShellCompDirectiveNoFileComp))
	return cmd
}

func (c *cli) listTemplates() error {
	var entries []templateEntry
	for _, rt := range templates.Runtimes() {
		for _, name := range templates.Names(rt) {
			entries = append(entries, templateEntry{Runtime: rt, Name: name, Description: templates.Description(rt, name)})
		}
	}
	return output.Many(c.printer, entries, output.View[templateEntry]{Columns: []column[templateEntry]{
		{Name: "runtime", Value: func(e templateEntry) string { return e.Runtime }},
		{Name: "template", Value: func(e templateEntry) string { return e.Name }},
		{Name: "description", Value: func(e templateEntry) string { return e.Description }},
	}})
}

func (c *cli) initFunction(dir, runtimeFlag, templateName string) error {
	rt, err := runtimeName(runtimeFlag)
	if err != nil {
		return err
	}
	if !templates.Exists(rt, templateName) {
		return failure.Usage("unknown template "+quote(templateName)+" for "+runtimeFlag,
			"use one of "+strings.Join(templates.Names(rt), ", ")+"; cs fn init --list shows them all")
	}
	// The base name of the directory as a deploy takes it, so that the
	// function of "." is named after the working directory.
	abs, err := filepath.Abs(dir)
	if err != nil {
		return failure.Wrap(err, "could not tell the name of the directory "+dir, "")
	}
	files, err := templates.Render(rt, templateName, templates.Variables{
		Name:       filepath.Base(abs),
		SDKVersion: templates.SDKVersion(c.app.Version.Version),
	})
	if err != nil {
		return err
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		dest := filepath.Join(dir, filepath.FromSlash(name))
		// The new function is source code the user shares and commits, so it
		// gets the modes of any checkout.
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil { //nolint:gosec // G301: source code, readable by everyone as in a checkout
			return failure.Wrap(err, "could not create "+filepath.Dir(dest), "")
		}
		if err := os.WriteFile(dest, files[name], 0o644); err != nil { //nolint:gosec // G306: source code, readable by everyone as in a checkout
			return failure.Wrap(err, "could not write "+dest, "")
		}
	}
	result := initialized{Dir: dir, Runtime: rt, Template: templateName, Files: names}
	return output.One(c.printer, result, output.View[initialized]{Columns: []column[initialized]{
		{Name: "dir", Value: func(i initialized) string { return i.Dir }},
		{Name: "runtime", Value: func(i initialized) string { return i.Runtime }},
		{Name: "template", Value: func(i initialized) string { return i.Template }},
		{Name: "files", Value: func(i initialized) string { return list(i.Files) }},
	}})
}
