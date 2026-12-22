package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/cli/localrun"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

// fnTestOptions are the flags of cs fn test.
type fnTestOptions struct {
	event, data, trigger string
	env                  []string
	stack                string
}

func (c *cli) fnTestCommand() *cobra.Command {
	var o fnTestOptions
	cmd := &cobra.Command{
		Use:   "test [<dir>]",
		Short: "Run the function of a directory on this machine, without the platform",
		Long: "Run the function in a directory, the current one by default, on the runtime its\n" +
			"manifest names, with the limits and the capability checks of the platform, and\n" +
			"print its outcome as cs invoke prints it; its log goes to standard error.\n\n" +
			"Without the platform, a call of the function to cs.kv, cs.codeq or cs.http fails\n" +
			"with an error that says so. With --stack they reach the services of a local\n" +
			"stack. A cs-python function needs a python3 on the PATH.",
		Example: "  cs fn test examples/hello --event examples/hello/event.json\n" +
			"  cs fn test . --data '{\"name\":\"ada\"}' --trigger http --env GREETING=hi",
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
	f.StringVar(&o.stack, "stack", "", "Configuration of a local stack (hack/stack/stack.sh config) whose services the function uses")
	_ = cmd.RegisterFlagCompletionFunc("trigger", cobra.FixedCompletions(localrun.Triggers(), cobra.ShellCompDirectiveNoFileComp))
	return cmd
}

func (c *cli) testFunction(ctx context.Context, dir string, o fnTestOptions) error {
	env, err := parseEnv(o.env)
	if err != nil {
		return err
	}
	event, err := c.readJSON(o.event, o.data, "event")
	if err != nil {
		return err
	}
	fn, err := fundir.Read(dir)
	if err != nil {
		return err
	}
	if o.stack != "" {
		return failure.NotImplemented("cs fn test --stack")
	}
	runner := localrun.Offline(c.app.Runtimes, c.app.Now)
	res, err := runner.Run(ctx, fn, localrun.Input{Event: event, Trigger: o.trigger, Env: env})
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
