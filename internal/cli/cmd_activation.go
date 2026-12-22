package cli

import (
	"github.com/spf13/cobra"
)

// activationListOptions are the flags of cs activation list.
type activationListOptions struct {
	function, status string
	since, until     int64
	allNamespaces    bool
	limit            int
}

func (c *cli) activationCommand() *cobra.Command {
	get := calls(&cobra.Command{
		Use:   "get <activation>",
		Short: "Show an activation: a run of a function, with its outcome",
		Args:  positional("<activation>"),
		RunE:  pending,
	}, "getActivation")

	var o activationListOptions
	list := calls(&cobra.Command{
		Use:   "list",
		Short: "List the finished activations of the namespace, newest first",
		Example: "  cs activation list --function hello --status error --since 1h\n" +
			"  cs activation list --all-namespaces --limit 20",
		Args: positional(),
		RunE: pending,
	}, "listActivations")
	f := list.Flags()
	f.StringVar(&o.function, "function", "", "Only the activations of this function")
	f.StringVar(&o.status, "status", "", "Only the activations with this status: success, error or timeout")
	f.Var(timeValue{ms: &o.since, now: c.app.Now}, "since", "Only the activations that started from then: a time, or a duration before now such as 1h")
	f.Var(timeValue{ms: &o.until, now: c.app.Now}, "until", "Only the activations that started before then: a time, or a duration before now")
	f.BoolVarP(&o.allNamespaces, "all-namespaces", "A", false, "The activations of every namespace")
	f.IntVar(&o.limit, "limit", 0, "Print no more than this many activations (default: all)")

	tree := calls(&cobra.Command{
		Use:   "tree <activation>",
		Short: "Show the activations that the code of an activation triggered, as a tree",
		Args:  positional("<activation>"),
		RunE:  pending,
	}, "getActivationTree")
	return newGroup("activation", "Read the runs of functions", get, list, tree)
}

func (c *cli) logsCommand() *cobra.Command {
	var follow bool
	cmd := &cobra.Command{
		Use:   "logs <activation>",
		Short: "Print the log of an activation",
		Long: "Print the log of an activation, every page of it. With --follow, wait for the lines\n" +
			"of an activation that has not ended yet, and stop when it ends. With -o json each\n" +
			"line is a JSON object {offset, line} of its own.",
		Example: "  cs logs 6f1c0d9e-8a1b-4a4e-9d55-2f8f3c4b9a10\n  cs logs $(cs invoke hello@prod --async -o json | jq -r .activation_id) --follow",
		Args:    positional("<activation>"),
		RunE:    pending,
	}
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "Wait for new lines until the activation ends")
	return calls(cmd, "getActivationLogs")
}
