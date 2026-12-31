package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/cli/localrun"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// fnTestOptions are the flags of cs fn test.
type fnTestOptions struct {
	event, data, trigger string
	env                  []string
	// stack is the configuration file of the installation whose services the
	// function reaches, or empty for an offline run; tenant is whom the
	// function runs as there.
	stack, tenant string
}

func (c *cli) fnTestCommand() *cobra.Command {
	var o fnTestOptions
	cmd := &cobra.Command{
		Use:   "test [<dir>]",
		Short: "Run the function of a directory on this machine",
		Long: "Run the function in a directory, the current one by default, on the runtime its\n" +
			"manifest names, with the limits and the capability checks of the platform, and\n" +
			"print its outcome as cs invoke prints it; its log goes to standard error.\n\n" +
			"Without --stack the run is offline, as the tenant local: a call of the function\n" +
			"to cs.kv, cs.codeq, cs.http or Cadence (cs.cadence.startWorkflow and the calls\n" +
			"beside it) fails with an error that says so.\n\n" +
			"With --stack the function still runs on this machine, and those calls reach the\n" +
			"services of a Sous installation: the one whose server the file configures, such\n" +
			"as the file make stack-config prints for the local stack. The file holds the\n" +
			"credentials of the installation, so this is for a stack of one's own. The\n" +
			"function runs as --tenant, in the namespace of --namespace. cs.kv reads and\n" +
			"writes the keys of that tenant, the ones its deployed functions see, and\n" +
			"cs.codeq.publish publishes to its topics; the platform's own topics are refused.\n" +
			"cs.http.fetch makes real requests, under the manifest's allowHosts, the egress\n" +
			"policy of the tenant and the block of private addresses. The calls to Cadence\n" +
			"start and talk to real workflows, of the Cadence the file names\n" +
			"(cs_cadence_poller.cadence.addr), on the domains it gives the tenant\n" +
			"(cs_cadence_poller.tenant_domains); a file that names no Cadence fails them with\n" +
			"CS_CADENCE_UNAVAILABLE.\n\n" +
			"The imports the manifest names by path are resolved as a publish resolves them; a\n" +
			"function that imports by url is tested with cs fn deploy and cs invoke.\n\n" +
			"cs.invoke works in neither: cs fn test runs one function, and a function that\n" +
			"calls others is tested with cs fn deploy and cs invoke. A cs-python function\n" +
			"needs a python3 on the PATH.",
		Example: "  cs fn test examples/hello --event examples/hello/event.json\n" +
			"  cs fn test . --data '{\"name\":\"ada\"}' --trigger http --env GREETING=hi\n" +
			"  cs fn test . --stack .stack/run/sous.yaml --tenant acme-dev",
		Args: positional("[<dir>]"),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) > 0 {
				dir = args[0]
			}
			return c.testFunction(cmd.Context(), dir, o)
		},
	}
	f := cmd.Flags()
	f.StringVar(&o.event, "event", "", "File with the event, in JSON; - reads standard input")
	f.StringVar(&o.data, "data", "", "The event, in JSON")
	f.StringVar(&o.trigger, "trigger", localrun.TriggerAPI, "Trigger the run comes from: "+strings.Join(localrun.Triggers(), ", "))
	f.StringArrayVar(&o.env, "env", nil, "Variable of the function as NAME=VALUE; repeat for more")
	f.StringVar(&o.stack, "stack", "", "Configuration file of a Sous server, whose services the function then reaches")
	f.StringVar(&o.tenant, "tenant", "", "Tenant the function runs as with --stack (default: $"+EnvTenant+", or the profile's)")
	_ = cmd.RegisterFlagCompletionFunc("trigger", cobra.FixedCompletions(localrun.Triggers(), cobra.ShellCompDirectiveNoFileComp))
	return cmd
}

func (c *cli) testFunction(ctx context.Context, dir string, o fnTestOptions) error {
	if o.stack != "" && c.app.Stack == nil {
		return failure.Usage("this build of cs cannot run a function on a stack",
			"run it offline, without --stack, or on the platform with cs fn deploy and cs invoke")
	}
	// Whatever is wrong with the command is said before a service is asked
	// for anything.
	env, err := parseEnv(o.env)
	if err != nil {
		return err
	}
	event, err := c.readJSON(o.event, o.data, "event")
	if err != nil {
		return err
	}
	if err := localrun.CheckTrigger(o.trigger); err != nil {
		return err
	}
	in := localrun.Input{Event: event, Trigger: o.trigger, Env: env}
	if in.Tenant, in.Namespace, err = c.runsAs(o); err != nil {
		return err
	}
	fn, err := fundir.Read(dir)
	if err != nil {
		return err
	}
	runner := localrun.Offline(c.app.Runtimes, c.app.Now)
	if o.stack != "" {
		services, err := c.openStack(ctx, o.stack, in.Tenant)
		if err != nil {
			return err
		}
		defer c.closeStack(o.stack, services)
		in.Egress = services.Egress
		runner = localrun.OnStack(c.app.Runtimes, services.Wiring, c.app.Now)
	}
	res, err := runner.Run(ctx, fn, in)
	if err != nil {
		return err
	}
	for _, line := range res.Logs {
		_, _ = fmt.Fprintln(c.app.Stderr, line)
	}
	if err := output.One(c.printer, res.Invocation, invokeResultView()); err != nil {
		return err
	}
	inv := res.Invocation
	if failed := failure.FromActivation(inv.ActivationID, inv.Status, inv.Error); failed != nil {
		failed.Hint = "the log of the run is above, on standard error"
		return failed
	}
	return nil
}

// runsAs is whom the function of a run on a stack runs as: the tenant of
// --tenant, of the environment or of the profile, in the namespace of the
// command. An offline run names neither, and runs as the tenant local.
func (c *cli) runsAs(o fnTestOptions) (tenant, namespace string, err error) {
	if o.stack == "" {
		if o.tenant != "" {
			return "", "", failure.Usage("--tenant names whom the function runs as on a stack", "pass --stack <file> too, or leave --tenant out for an offline run")
		}
		return "", "", nil
	}
	t, err := c.target()
	if err != nil {
		return "", "", err
	}
	tenant, namespace = cmp.Or(o.tenant, t.Profile.Tenant), t.Profile.Namespace
	switch {
	case tenant == "":
		return "", "", failure.Usage("no tenant to run the function as", "pass --tenant, set "+EnvTenant+", or log in with cs auth login")
	case domain.ValidateTenant(tenant) != nil:
		return "", "", failure.Usagef("%q is not a tenant: a tenant is a lowercase name, such as acme-dev", tenant)
	case domain.ValidateNamespace(namespace) != nil:
		return "", "", failure.Usagef("%q is not a namespace: a namespace is a lowercase name of 3 to 64 letters, digits, _ and -", namespace)
	}
	return tenant, namespace, nil
}

// openStack opens the services of the installation that file configures,
// as a function of tenant reaches them. A file that cannot be used is a
// failure of this machine, and services that do not answer one that
// repeating the command may cure.
func (c *cli) openStack(ctx context.Context, file, tenant string) (StackServices, error) {
	services, err := c.app.Stack(ctx, file, tenant)
	var unusable *StackConfigError
	switch {
	case err == nil:
		return services, nil
	case errors.Is(err, context.Canceled):
		return StackServices{}, err
	case errors.As(err, &unusable):
		return StackServices{}, failure.Wrap(unusable.Err, file+" cannot be used as the configuration of a Sous server",
			"give --stack the configuration file of the server, such as the one make stack-config prints")
	default:
		return StackServices{}, &failure.Error{
			Kind:    failure.Unavailable,
			Message: "the services that " + file + " names do not answer",
			Hint:    "check that they run, as make stack-up starts those of the local stack, then repeat the command",
			Err:     err,
		}
	}
}

// closeStack closes what openStack opened for file. A close that fails is
// reported, and the command ends as its function did.
func (c *cli) closeStack(file string, services StackServices) {
	if services.Close == nil {
		return
	}
	if err := services.Close(); err != nil {
		_, _ = fmt.Fprintf(c.app.Stderr, "warning: could not close the services of %s: %v\n", file, err)
	}
}
