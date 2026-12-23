package cli

import (
	"context"
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/output"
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
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			activation, err := s.Activations.Get(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return output.One(c.printer, activation, activationView())
		},
	}, "getActivation")

	var o activationListOptions
	list := calls(&cobra.Command{
		Use:   "list",
		Short: "List the finished activations of the namespace, newest first",
		Example: "  cs activation list --function hello --status error --since 1h\n" +
			"  cs activation list --all-namespaces --limit 20",
		Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			opts := client.ActivationListOptions{Function: o.function, Status: o.status, Since: millis(o.since), Until: millis(o.until)}
			if !o.allNamespaces {
				opts.Namespace = s.Namespace()
			}
			activations, err := collectAtMost(s.Activations.List(cmd.Context(), opts), o.limit)
			if err != nil {
				return err
			}
			return output.Many(c.printer, activations, activationView())
		},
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
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			tree, err := s.Activations.Tree(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return output.One(c.printer, tree, activationTreeView())
		},
	}, "getActivationTree")
	return newGroup("activation", "Read the runs of functions", get, list, tree)
}

// millis is a time in Unix milliseconds, the zero time for 0.
func millis(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func (c *cli) logsCommand() *cobra.Command {
	var follow bool
	cmd := &cobra.Command{
		Use:   "logs <activation>",
		Short: "Print the log of an activation",
		Long: "Print the log of an activation, every page of it. With --follow, wait for the lines\n" +
			"of an activation that has not ended yet, which come as they are written when its\n" +
			"function's log is live, and stop when it ends or at Ctrl-C. With -o json each line\n" +
			"is a JSON object {offset, line} of its own.",
		Example: "  cs logs 6f1c0d9e-8a1b-4a4e-9d55-2f8f3c4b9a10\n  cs logs 6f1c0d9e-8a1b-4a4e-9d55-2f8f3c4b9a10 --follow",
		Args:    positional("<activation>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.logs(cmd.Context(), args[0], follow)
		},
	}
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "Wait for new lines until the activation ends")
	return calls(cmd, "getActivationLogs")
}

func (c *cli) logs(ctx context.Context, activation string, follow bool) error {
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	lines := s.Logs.List(ctx, activation, client.ListOptions{})
	if follow {
		lines = s.Logs.Follow(ctx, activation, client.ListOptions{})
	}
	stream := output.NewStream(c.printer, logEntryView())
	for entry, err := range lines {
		if err != nil {
			// Ctrl-C ends a log that is followed; nothing failed.
			if follow && errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		if err := stream.Write(entry); err != nil {
			return err
		}
	}
	return nil
}
