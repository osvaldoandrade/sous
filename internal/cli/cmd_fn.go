package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

func (c *cli) fnCommand() *cobra.Command {
	return newGroup("fn", "Write, test, deploy and manage functions",
		c.fnInitCommand(),
		c.fnTestCommand(),
		c.fnCreateCommand(),
		c.fnGetCommand(),
		c.fnListCommand(),
		c.fnDeleteCommand(),
		c.fnDeployCommand(),
		c.fnVersionsCommand(),
		c.fnSBOMCommand(),
		c.fnRollbackCommand(),
	)
}

// collect reads every item of a list, page after page.
func collect[T any](items func(yield func(T, error) bool)) ([]T, error) {
	out := []T{}
	for item, err := range items {
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

// collectAtMost reads the items of a list, page after page, up to limit of
// them, or every one when limit is 0.
func collectAtMost[T any](items func(yield func(T, error) bool), limit int) ([]T, error) {
	out := []T{}
	for item, err := range items {
		if err != nil {
			return nil, err
		}
		out = append(out, item)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out, nil
}

func (c *cli) fnCreateCommand() *cobra.Command {
	var runtimeFlag string
	cmd := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a function",
		Long: "Create a function in the namespace. Creating a function that exists with the same\n" +
			"runtime answers with it; with another runtime it fails with CS_ALREADY_EXISTS.",
		Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			rt, err := runtimeName(runtimeFlag)
			if err != nil {
				return err
			}
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			fn, err := s.Functions.Create(cmd.Context(), api.CreateFunctionRequest{
				Name: args[0], Runtime: rt, Entry: bundle.EntryFile(rt), Handler: "default",
			}, client.IdempotencyKey(client.NewIdempotencyKey()))
			if err != nil {
				return err
			}
			return output.One(c.printer, fn, functionView())
		},
	}
	cmd.Flags().StringVar(&runtimeFlag, "runtime", "js", "Runtime: js, python or wasm")
	_ = cmd.RegisterFlagCompletionFunc("runtime", cobra.FixedCompletions(runtimeFlags(), cobra.ShellCompDirectiveNoFileComp))
	return calls(cmd, "createFunction")
}

func (c *cli) fnGetCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get <name>",
		Short: "Show a function, its aliases and its latest version",
		Args:  positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			detail, err := s.Functions.Get(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return output.One(c.printer, detail, functionDetailView())
		},
	}
	return calls(cmd, "getFunction")
}

func (c *cli) fnListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the functions of the namespace",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			fns, err := collect(s.Functions.List(cmd.Context(), client.ListOptions{}))
			if err != nil {
				return err
			}
			return output.Many(c.printer, fns, functionView())
		},
	}
	return calls(cmd, "listFunctions")
}

// deleted is what a delete prints.
type deleted struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

func (c *cli) printDeleted(kind, name string) error {
	return output.One(c.printer, deleted{Kind: kind, Name: name}, output.View[deleted]{Columns: []column[deleted]{
		{Name: "deleted", Value: func(d deleted) string { return d.Kind + " " + d.Name }},
	}})
}

func (c *cli) fnDeleteCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a function, its versions, aliases and triggers",
		Args:  positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			if err := s.Functions.Delete(cmd.Context(), args[0]); err != nil {
				return err
			}
			return c.printDeleted("function", args[0])
		},
	}
	return calls(cmd, "deleteFunction")
}

// publishFlags are the flags of what a publish sends besides the code: the
// alias, the configuration of the version and its signature.
type publishFlags struct {
	alias                                  string
	httpRoles, scheduleRoles, cadenceRoles []string
	timeoutMS, memoryMB, maxConcurrency    int
	env, secrets                           []string
	signKey                                string
}

func (p *publishFlags) add(f *pflag.FlagSet) {
	f.StringVar(&p.alias, "alias", "", "Alias to point at the new version")
	f.StringSliceVar(&p.httpRoles, "invoke-http-roles", nil, "Roles allowed to invoke through the API and the gateway, comma separated; without any, nobody can")
	f.StringSliceVar(&p.scheduleRoles, "invoke-schedule-roles", nil, "Roles allowed to invoke from a schedule, comma separated")
	f.StringSliceVar(&p.cadenceRoles, "invoke-cadence-roles", nil, "Roles allowed to invoke from Cadence, comma separated")
	f.IntVar(&p.timeoutMS, "timeout-ms", 0, "Timeout in milliseconds (default: limits.timeoutMs of the manifest)")
	f.IntVar(&p.memoryMB, "memory-mb", 0, "Memory in MiB (default: limits.memoryMb of the manifest)")
	f.IntVar(&p.maxConcurrency, "max-concurrency", 0, "Runs of the version at once (default: limits.maxConcurrency of the manifest)")
	f.StringArrayVar(&p.env, "env", nil, "Variable of the function as NAME=VALUE; repeat for more")
	f.StringArrayVar(&p.secrets, "secret", nil, "Secret of the function: NAME, NAME=provider/path or NAME=provider/path#json-field:<key>; repeat for more")
	f.StringVar(&p.signKey, "sign-key", "", "Sign the publish with this key file, which cs signing-key rotate --out writes")
}

// config is the configuration of the version the flags give. Limits left
// at 0 take the manifest's.
func (p publishFlags) config() (api.VersionConfig, error) {
	env, err := parseEnv(p.env)
	if err != nil {
		return api.VersionConfig{}, err
	}
	return api.VersionConfig{
		TimeoutMS:      p.timeoutMS,
		MemoryMB:       p.memoryMB,
		MaxConcurrency: p.maxConcurrency,
		Env:            env,
		Secrets:        p.secrets,
		Authz: api.VersionAuthz{
			InvokeHTTPRoles:     p.httpRoles,
			InvokeScheduleRoles: p.scheduleRoles,
			InvokeCadenceRoles:  p.cadenceRoles,
		},
	}, nil
}

// options are the options of a deploy of the function name that the flags
// give: the alias, the configuration and the signer of --sign-key.
func (p publishFlags) options(name string) (client.DeployOptions, error) {
	config, err := p.config()
	if err != nil {
		return client.DeployOptions{}, err
	}
	opts := client.DeployOptions{Name: name, Alias: p.alias, Config: config}
	if p.signKey != "" {
		if opts.Sign, err = loadSigner(p.signKey); err != nil {
			return opts, err
		}
	}
	return opts, nil
}

func (c *cli) fnDeployCommand() *cobra.Command {
	var p publishFlags
	var name string
	cmd := &cobra.Command{
		Use:   "deploy [<dir>]",
		Short: "Create the function of a directory if needed, upload its code and publish it",
		Long: "Deploy the function in a directory, the current one by default: read its\n" +
			"manifest.json, create the function when it does not exist, upload a draft of its\n" +
			"files (the manifest, the entry file of its runtime and the files its imports name\n" +
			"by path), and publish it as a new version, which --alias then points at. The\n" +
			"name of the function is the one of --name, or else the name in the manifest, or\n" +
			"else the name of the directory.",
		Example: "  cs fn deploy examples/hello --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http",
		Args:    positional("[<dir>]"),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) > 0 {
				dir = args[0]
			}
			return c.deploy(cmd.Context(), dir, name, p)
		},
	}
	cmd.Flags().StringVar(&name, "name", "", "Name of the function (default: the name in the manifest, or else the name of the directory)")
	p.add(cmd.Flags())
	return calls(cmd, "getFunction", "createFunction", "uploadDraft", "publishVersion")
}

// deployed is what cs fn deploy prints.
type deployed struct {
	Function string   `json:"function"`
	Created  bool     `json:"created"`
	Files    []string `json:"files"`
	DraftID  string   `json:"draft_id"`
	SHA256   string   `json:"sha256"`
	Version  int64    `json:"version"`
	Alias    string   `json:"alias,omitempty"`
}

func deployedView() output.View[deployed] {
	return output.View[deployed]{Columns: []column[deployed]{
		{Name: "function", Value: func(d deployed) string { return d.Function }},
		{Name: "version", Value: func(d deployed) string { return num(d.Version) }},
		{Name: "alias", Value: func(d deployed) string { return d.Alias }},
		{Name: "created", Value: func(d deployed) string { return fmt.Sprint(d.Created) }},
		{Name: "sha256", Value: func(d deployed) string { return d.SHA256 }},
		{Name: "files", Value: func(d deployed) string { return list(d.Files) }},
	}}
}

func (c *cli) deploy(ctx context.Context, dir, name string, p publishFlags) error {
	opts, err := p.options(name)
	if err != nil {
		return err
	}
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	res, err := s.Functions.Deploy(ctx, dir, opts)
	if err != nil {
		return err
	}
	return output.One(c.printer, deployed{
		Function: res.Function.Name, Created: res.Created, Files: res.Files, DraftID: res.Draft.DraftID,
		SHA256: res.Version.SHA256, Version: res.Version.Version, Alias: res.Alias,
	}, deployedView())
}

func (c *cli) fnVersionsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "versions <name> [<version>]",
		Short: "List the versions of a function, or show one",
		Args:  positional("<name>", "[<version>]"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			if len(args) == 2 {
				v, err := parseVersion(args[1])
				if err != nil {
					return err
				}
				version, err := s.Versions.Get(cmd.Context(), args[0], v)
				if err != nil {
					return err
				}
				return output.One(c.printer, version, versionView())
			}
			versions, err := collect(s.Versions.List(cmd.Context(), args[0], client.ListOptions{}))
			if err != nil {
				return err
			}
			return output.Many(c.printer, versions, versionView())
		},
	}
	return calls(cmd, "listVersions", "getVersion")
}

func (c *cli) fnSBOMCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sbom <name> <version>",
		Short: "Print the CycloneDX SBOM of a version",
		Args:  positional("<name>", "<version>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			v, err := parseVersion(args[1])
			if err != nil {
				return err
			}
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			sbom, err := s.Versions.SBOM(cmd.Context(), args[0], v)
			if err != nil {
				return err
			}
			if c.printer.Format() == output.YAML {
				return output.One(c.printer, json.RawMessage(sbom), output.View[json.RawMessage]{})
			}
			_, err = fmt.Fprintln(c.app.Stdout, strings.TrimSpace(string(sbom)))
			return err
		},
	}
	return calls(cmd, "getVersionSBOM")
}

// rolledBack is what cs fn rollback prints.
type rolledBack struct {
	Function string `json:"function"`
	Alias    string `json:"alias"`
	From     int64  `json:"from"`
	To       int64  `json:"to"`
}

func (c *cli) fnRollbackCommand() *cobra.Command {
	var alias string
	var to int64
	cmd := &cobra.Command{
		Use:   "rollback <name>",
		Short: "Point an alias back at the version before the one it points at",
		Long: "Point an alias back at an earlier version: the newest version older than the one\n" +
			"it points at, or the version --to names.",
		Example: "  cs fn rollback hello --alias prod\n  cs fn rollback hello --alias prod --to 3",
		Args:    positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			res, err := rollback(cmd.Context(), s.Client, args[0], alias, to)
			if err != nil {
				return err
			}
			return output.One(c.printer, res, output.View[rolledBack]{Columns: []column[rolledBack]{
				{Name: "function", Value: func(r rolledBack) string { return r.Function }},
				{Name: "alias", Value: func(r rolledBack) string { return r.Alias }},
				{Name: "from", Value: func(r rolledBack) string { return num(r.From) }},
				{Name: "to", Value: func(r rolledBack) string { return num(r.To) }},
			}})
		},
	}
	cmd.Flags().StringVar(&alias, "alias", "prod", "Alias to move")
	cmd.Flags().Int64Var(&to, "to", 0, "Version to point the alias at (default: the one before its version)")
	return calls(cmd, "getAlias", "listVersions", "setAlias")
}

// rollback points alias of function at to, or at the newest version older
// than the one it points at.
func rollback(ctx context.Context, cl *client.Client, function, alias string, to int64) (rolledBack, error) {
	current, err := cl.Aliases.Get(ctx, function, alias)
	if err != nil {
		return rolledBack{}, err
	}
	res := rolledBack{Function: function, Alias: alias, From: current.Version, To: to}
	if res.To == 0 {
		for v, err := range cl.Versions.List(ctx, function, client.ListOptions{}) {
			if err != nil {
				return res, err
			}
			if v.Version < current.Version && v.Version > res.To {
				res.To = v.Version
			}
		}
		if res.To == 0 {
			return res, failure.Usage(fmt.Sprintf("%s@%s points at version %d, and no version is older", function, alias, current.Version),
				"publish another version, or name one with --to")
		}
	}
	if _, err := cl.Aliases.Set(ctx, function, alias, res.To); err != nil {
		return res, err
	}
	return res, nil
}
