package cli

import (
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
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

// pending is the run of a command that the SDK is to carry out.
func pending(cmd *cobra.Command, _ []string) error {
	return failure.NotImplemented(cmd.CommandPath())
}

func (c *cli) fnCreateCommand() *cobra.Command {
	var runtimeFlag string
	cmd := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a function",
		Long: "Create a function in the namespace. Creating a function that exists with the same\n" +
			"runtime answers with it; with another runtime it fails with CS_ALREADY_EXISTS.",
		Args: positional("<name>"),
		RunE: pending,
	}
	cmd.Flags().StringVar(&runtimeFlag, "runtime", "js", "Runtime: js, python or wasm")
	return calls(cmd, "createFunction")
}

func (c *cli) fnGetCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get <name>",
		Short: "Show a function, its aliases and its latest version",
		Args:  positional("<name>"),
		RunE:  pending,
	}
	return calls(cmd, "getFunction")
}

func (c *cli) fnListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the functions of the namespace",
		Args:  positional(),
		RunE:  pending,
	}
	return calls(cmd, "listFunctions")
}

func (c *cli) fnDeleteCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a function, its versions, aliases and triggers",
		Args:  positional("<name>"),
		RunE:  pending,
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

func (p *publishFlags) add(f *pflag.FlagSet, alias string) {
	f.StringVar(&p.alias, "alias", alias, "Alias to point at the new version")
	f.StringSliceVar(&p.httpRoles, "invoke-http-roles", nil, "Roles allowed to invoke through the API and the gateway, comma separated; without any, nobody can")
	f.StringSliceVar(&p.scheduleRoles, "invoke-schedule-roles", nil, "Roles allowed to invoke from a schedule, comma separated")
	f.StringSliceVar(&p.cadenceRoles, "invoke-cadence-roles", nil, "Roles allowed to invoke from Cadence, comma separated")
	f.IntVar(&p.timeoutMS, "timeout-ms", 0, "Timeout in milliseconds (default: limits.timeoutMs of the manifest)")
	f.IntVar(&p.memoryMB, "memory-mb", 0, "Memory in MiB (default: limits.memoryMb of the manifest)")
	f.IntVar(&p.maxConcurrency, "max-concurrency", 0, "Runs of the version at once (default: limits.maxConcurrency of the manifest)")
	f.StringArrayVar(&p.env, "env", nil, "Variable of the function as NAME=VALUE; repeat for more")
	f.StringArrayVar(&p.secrets, "secret", nil, "Secret of the function: NAME, NAME=provider/path or NAME=provider/path#field; repeat for more")
	f.StringVar(&p.signKey, "sign-key", "", "Sign the publish with this key file, which cs signing-key rotate --out writes")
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
			"by path), and publish it as a new version, which the alias then points at.",
		Example: "  cs fn deploy examples/hello --alias prod --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http",
		Args:    positional("[<dir>]"),
		RunE:    pending,
	}
	cmd.Flags().StringVar(&name, "name", "", "Name of the function (default: the name of the directory)")
	p.add(cmd.Flags(), "")
	return calls(cmd, "getFunction", "createFunction", "uploadDraft", "publishVersion")
}

func (c *cli) fnVersionsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "versions <name> [<version>]",
		Short: "List the versions of a function, or show one",
		Args:  positional("<name>", "[<version>]"),
		RunE:  pending,
	}
	return calls(cmd, "listVersions", "getVersion")
}

func (c *cli) fnSBOMCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sbom <name> <version>",
		Short: "Print the CycloneDX SBOM of a version",
		Args:  positional("<name>", "<version>"),
		RunE:  pending,
	}
	return calls(cmd, "getVersionSBOM")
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
		RunE:    pending,
	}
	cmd.Flags().StringVar(&alias, "alias", "prod", "Alias to move")
	cmd.Flags().Int64Var(&to, "to", 0, "Version to point the alias at (default: the one before its version)")
	return calls(cmd, "getAlias", "listVersions", "setAlias")
}
