package cli

import (
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// scheduleOptions are the flags of cs schedule create.
type scheduleOptions struct {
	function, cron, tz, overlap string
	every                       int
	jitter                      int
	payload, data               string
}

func (c *cli) scheduleCommand() *cobra.Command {
	var o scheduleOptions
	create := calls(&cobra.Command{
		Use:   "create <name>",
		Short: "Run a function at an interval or on a cron rule",
		Example: "  cs schedule create reconcile --function reconcile@prod --every 30s\n" +
			"  cs schedule create nightly --function report@prod --cron '0 3 * * *' --tz Europe/Lisbon",
		Args: positional("<name>"),
		RunE: pending,
	}, "createSchedule")
	f := create.Flags()
	f.StringVar(&o.function, "function", "", "Function to run, as <function>@<alias|version>")
	f.Var(secondsValue{n: &o.every}, "every", "Interval, such as 30s or 5m, or a number of seconds")
	f.StringVar(&o.cron, "cron", "", "Cron rule of five fields, instead of --every")
	f.StringVar(&o.tz, "tz", "", "IANA time zone of the cron rule (default: UTC)")
	f.StringVar(&o.overlap, "overlap", "skip", "What a tick does while the last run goes on: skip, queue or parallel")
	f.Var(secondsValue{n: &o.jitter}, "jitter", "Most a tick may be delayed at random, such as 5s")
	f.StringVar(&o.payload, "payload", "", "File with the event of each run, in JSON; - reads standard input")
	f.StringVar(&o.data, "data", "", "The event of each run, in JSON")
	_ = create.MarkFlagRequired("function")
	create.MarkFlagsMutuallyExclusive("every", "cron")
	create.MarkFlagsOneRequired("every", "cron")

	return newGroup("schedule", "Run functions at intervals or on cron rules",
		create,
		calls(&cobra.Command{Use: "list", Short: "List the schedules of the namespace", Args: positional(), RunE: pending}, "listSchedules"),
		calls(&cobra.Command{Use: "get <name>", Short: "Show a schedule", Args: positional("<name>"), RunE: pending}, "getSchedule"),
		calls(&cobra.Command{Use: "delete <name>", Short: "Delete a schedule", Args: positional("<name>"), RunE: pending}, "deleteSchedule"),
	)
}

// subscriptionOptions are the flags of cs subscription create and update.
type subscriptionOptions struct {
	topic, function, filter, mode string
	maxConcurrency                int
}

func (o *subscriptionOptions) add(f *pflag.FlagSet) {
	f.StringVar(&o.topic, "topic", "", "codeQ topic to consume")
	f.StringVar(&o.function, "function", "", "Function to run for each message, as <function>@<alias|version>")
	f.StringVar(&o.filter, "filter", "", "Expression a message must match (default: every message)")
	f.StringVar(&o.mode, "mode", "ordered", "ordered, one message at a time, or unordered")
	f.IntVar(&o.maxConcurrency, "max-concurrency", 0, "Messages handled at once in unordered mode")
}

func (c *cli) subscriptionCommand() *cobra.Command {
	var create, update subscriptionOptions
	createCmd := calls(&cobra.Command{
		Use:     "create <name>",
		Short:   "Run a function for each message on a codeQ topic",
		Example: "  cs subscription create orders --topic orders.created --function fulfil@prod",
		Args:    positional("<name>"),
		RunE:    pending,
	}, "createSubscription")
	create.add(createCmd.Flags())
	updateCmd := calls(&cobra.Command{
		Use:   "update <name>",
		Short: "Replace what a subscription consumes and runs",
		Args:  positional("<name>"),
		RunE:  pending,
	}, "updateSubscription")
	update.add(updateCmd.Flags())
	for _, cmd := range []*cobra.Command{createCmd, updateCmd} {
		_ = cmd.MarkFlagRequired("topic")
		_ = cmd.MarkFlagRequired("function")
	}
	return newGroup("subscription", "Run functions for the messages of codeQ topics (also cs codeq subscription)",
		createCmd,
		calls(&cobra.Command{Use: "list", Short: "List the subscriptions of the namespace", Args: positional(), RunE: pending}, "listSubscriptions"),
		calls(&cobra.Command{Use: "get <name>", Short: "Show a subscription", Args: positional("<name>"), RunE: pending}, "getSubscription"),
		updateCmd,
		calls(&cobra.Command{Use: "delete <name>", Short: "Delete a subscription", Args: positional("<name>"), RunE: pending}, "deleteSubscription"),
		calls(&cobra.Command{Use: "enable <name>", Short: "Run the function of a subscription again", Args: positional("<name>"), RunE: pending}, "enableSubscription"),
		calls(&cobra.Command{
			Use: "disable <name>", Short: "Stop running the function of a subscription; its messages wait on the topic",
			Args: positional("<name>"), RunE: pending,
		}, "disableSubscription"),
	)
}

// workerOptions are the flags of cs worker create and update.
type workerOptions struct {
	domain, tasklist, workerID string
	activities                 []string
	kind                       string
	pollers, maxInflight       int
	inputCodec, outputCodec    string
	disabled                   bool
}

func (o *workerOptions) add(f *pflag.FlagSet) {
	f.StringVar(&o.domain, "domain", "", "Cadence domain")
	f.StringVar(&o.tasklist, "tasklist", "", "Cadence task list")
	f.StringVar(&o.workerID, "worker-id", "", "Identity of the worker in Cadence")
	f.StringArrayVar(&o.activities, "activity", nil, "Activity or workflow type and the function that runs it, as <type>=<function>@<alias|version>; repeat for more")
	f.StringVar(&o.kind, "kind", "activity", "What the task list carries: activity or workflow")
	f.IntVar(&o.pollers, "pollers", 0, "Pollers of activity tasks (default: 1)")
	f.IntVar(&o.maxInflight, "max-inflight", 0, "Most tasks in flight (default: the platform's)")
	f.StringVar(&o.inputCodec, "input-codec", "", "Codec of the input: json, msgpack or raw (default: json)")
	f.StringVar(&o.outputCodec, "output-codec", "", "Codec of the output: json, msgpack or raw (default: json)")
	f.BoolVar(&o.disabled, "disabled", false, "Keep the binding without polling for it")
}

func (c *cli) workerCommand() *cobra.Command {
	var create, update workerOptions
	createCmd := calls(&cobra.Command{
		Use:   "create <name>",
		Short: "Run functions as the activities or workflows of a Cadence task list",
		Example: "  cs worker create payments --domain payments --tasklist payments-activities \\\n" +
			"    --worker-id sous-1 --activity ChargeCard=charge@prod",
		Args: positional("<name>"),
		RunE: pending,
	}, "createWorkerBinding")
	create.add(createCmd.Flags())
	updateCmd := calls(&cobra.Command{
		Use:   "update <name>",
		Short: "Replace a worker binding",
		Args:  positional("<name>"),
		RunE:  pending,
	}, "updateWorkerBinding")
	update.add(updateCmd.Flags())
	for _, cmd := range []*cobra.Command{createCmd, updateCmd} {
		for _, name := range []string{"domain", "tasklist", "worker-id", "activity"} {
			_ = cmd.MarkFlagRequired(name)
		}
	}
	return newGroup("worker", "Run functions for Cadence task lists (also cs cadence worker)",
		createCmd,
		calls(&cobra.Command{Use: "list", Short: "List the worker bindings of the namespace", Args: positional(), RunE: pending}, "listWorkerBindings"),
		calls(&cobra.Command{Use: "get <name>", Short: "Show a worker binding", Args: positional("<name>"), RunE: pending}, "getWorkerBinding"),
		updateCmd,
		calls(&cobra.Command{Use: "delete <name>", Short: "Delete a worker binding", Args: positional("<name>"), RunE: pending}, "deleteWorkerBinding"),
	)
}
