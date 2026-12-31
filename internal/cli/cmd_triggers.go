package cli

import (
	"context"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

// scheduleOptions are the flags of cs schedule create and update.
type scheduleOptions struct {
	function, cron, tz, overlap string
	every                       int
	jitter                      int
	payload, data               string
}

func (o *scheduleOptions) add(f *pflag.FlagSet) {
	f.StringVar(&o.function, "function", "", "Function to run, as <function>@<alias|version>")
	f.Var(secondsValue{n: &o.every}, "every", "Interval, such as 30s or 5m, or a number of seconds")
	f.StringVar(&o.cron, "cron", "", "Cron rule of five fields, instead of --every")
	f.StringVar(&o.tz, "tz", "", "IANA time zone of the cron rule (default: UTC)")
	f.StringVar(&o.overlap, "overlap", "skip", "What a tick does while the last run goes on: skip, queue or parallel")
	f.Var(secondsValue{n: &o.jitter}, "jitter", "Most a tick may be delayed, such as 5s; the delay is always the same for one schedule")
	f.StringVar(&o.payload, "payload", "", "File with the event of each run, in JSON; - reads standard input")
	f.StringVar(&o.data, "data", "", "The event of each run, in JSON")
}

// scheduleTarget reads the function the flags name and the event of its
// runs.
func (c *cli) scheduleTarget(o scheduleOptions) (api.FunctionRef, any, error) {
	ref, err := parseRef(o.function)
	if err != nil {
		return api.FunctionRef{}, nil, err
	}
	payload, err := c.readJSON(o.payload, o.data, "payload")
	return ref, payload, err
}

func (c *cli) scheduleCommand() *cobra.Command {
	var create, update scheduleOptions
	createCmd := calls(&cobra.Command{
		Use:   "create <name>",
		Short: "Run a function at an interval or on a cron rule",
		Example: "  cs schedule create reconcile --function reconcile@prod --every 30s\n" +
			"  cs schedule create nightly --function report@prod --cron '0 3 * * *' --tz Europe/Lisbon",
		Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, payload, err := c.scheduleTarget(create)
			if err != nil {
				return err
			}
			req := api.CreateScheduleRequest{
				Name: args[0], EverySeconds: create.every, OverlapPolicy: create.overlap, Ref: ref, Payload: payload,
				Cron: create.cron, TZ: create.tz, JitterMs: int64(create.jitter) * 1000,
			}
			return c.scheduleDo(cmd.Context(), func(ctx context.Context, s *session) (api.Schedule, error) {
				return s.Schedules.Create(ctx, req, client.IdempotencyKey(client.NewIdempotencyKey()))
			})
		},
	}, "createSchedule")
	create.add(createCmd.Flags())
	updateCmd := calls(&cobra.Command{
		Use:   "update <name>",
		Short: "Replace the rule of a schedule and what it runs",
		Long: "Replace the rule of a schedule, its overlap policy, its function and its event.\n\n" +
			"The flags are those of cs schedule create, and one left out takes its default\n" +
			"as there: the schedule is replaced, not patched. Its name, its time of creation\n" +
			"and whether it is enabled stay.",
		Example: "  cs schedule update nightly --function report@prod --cron '0 4 * * *' --tz Europe/Lisbon",
		Args:    positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, payload, err := c.scheduleTarget(update)
			if err != nil {
				return err
			}
			req := api.UpdateScheduleRequest{
				EverySeconds: update.every, OverlapPolicy: update.overlap, Ref: ref, Payload: payload,
				Cron: update.cron, TZ: update.tz, JitterMs: int64(update.jitter) * 1000,
			}
			return c.scheduleDo(cmd.Context(), func(ctx context.Context, s *session) (api.Schedule, error) {
				return s.Schedules.Update(ctx, args[0], req)
			})
		},
	}, "updateSchedule")
	update.add(updateCmd.Flags())
	for _, cmd := range []*cobra.Command{createCmd, updateCmd} {
		_ = cmd.MarkFlagRequired("function")
		cmd.MarkFlagsMutuallyExclusive("every", "cron")
		cmd.MarkFlagsOneRequired("every", "cron")
	}

	list := calls(&cobra.Command{
		Use: "list", Short: "List the schedules of the namespace", Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				schedules, err := collect(s.Schedules.List(ctx, client.ListOptions{}))
				if err != nil {
					return err
				}
				return output.Many(c.printer, schedules, scheduleView())
			})
		},
	}, "listSchedules")
	get := calls(&cobra.Command{
		Use: "get <name>", Short: "Show a schedule", Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				schedule, err := s.Schedules.Get(ctx, args[0])
				if err != nil {
					return err
				}
				return output.One(c.printer, schedule, scheduleView())
			})
		},
	}, "getSchedule")
	del := calls(&cobra.Command{
		Use: "delete <name>", Short: "Delete a schedule", Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				if err := s.Schedules.Delete(ctx, args[0]); err != nil {
					return err
				}
				return c.printDeleted("schedule", args[0])
			})
		},
	}, "deleteSchedule")
	return newGroup("schedule", "Run functions at intervals or on cron rules", createCmd, list, get, updateCmd, del)
}

// scheduleDo runs do with the session of the command and prints the schedule
// it returns.
func (c *cli) scheduleDo(ctx context.Context, do func(context.Context, *session) (api.Schedule, error)) error {
	return c.withSession(ctx, func(ctx context.Context, s *session) error {
		schedule, err := do(ctx, s)
		if err != nil {
			return err
		}
		return output.One(c.printer, schedule, scheduleView())
	})
}

// withSession runs do with the session of the command.
func (c *cli) withSession(ctx context.Context, do func(context.Context, *session) error) error {
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	return do(ctx, s)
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
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, err := parseRef(create.function)
			if err != nil {
				return err
			}
			req := api.CreateSubscriptionRequest{
				Name: args[0], Topic: create.topic, Filter: create.filter, Ref: ref, Mode: create.mode, MaxConcurrency: create.maxConcurrency,
			}
			return c.subscriptionDo(cmd.Context(), func(ctx context.Context, s *session) (api.Subscription, error) {
				return s.Subscriptions.Create(ctx, req, client.IdempotencyKey(client.NewIdempotencyKey()))
			})
		},
	}, "createSubscription")
	create.add(createCmd.Flags())
	updateCmd := calls(&cobra.Command{
		Use:   "update <name>",
		Short: "Replace what a subscription consumes and runs",
		Args:  positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, err := parseRef(update.function)
			if err != nil {
				return err
			}
			req := api.UpdateSubscriptionRequest{Topic: update.topic, Filter: update.filter, Ref: ref, Mode: update.mode, MaxConcurrency: update.maxConcurrency}
			return c.subscriptionDo(cmd.Context(), func(ctx context.Context, s *session) (api.Subscription, error) {
				return s.Subscriptions.Update(ctx, args[0], req)
			})
		},
	}, "updateSubscription")
	update.add(updateCmd.Flags())
	for _, cmd := range []*cobra.Command{createCmd, updateCmd} {
		_ = cmd.MarkFlagRequired("topic")
		_ = cmd.MarkFlagRequired("function")
	}
	byName := func(use, short, operation string, do func(context.Context, *session, string) (api.Subscription, error)) *cobra.Command {
		return calls(&cobra.Command{
			Use: use + " <name>", Short: short, Args: positional("<name>"),
			RunE: func(cmd *cobra.Command, args []string) error {
				return c.subscriptionDo(cmd.Context(), func(ctx context.Context, s *session) (api.Subscription, error) {
					return do(ctx, s, args[0])
				})
			},
		}, operation)
	}
	list := calls(&cobra.Command{
		Use: "list", Short: "List the subscriptions of the namespace", Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				subs, err := collect(s.Subscriptions.List(ctx, client.ListOptions{}))
				if err != nil {
					return err
				}
				return output.Many(c.printer, subs, subscriptionView())
			})
		},
	}, "listSubscriptions")
	del := calls(&cobra.Command{
		Use: "delete <name>", Short: "Delete a subscription", Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				if err := s.Subscriptions.Delete(ctx, args[0]); err != nil {
					return err
				}
				return c.printDeleted("subscription", args[0])
			})
		},
	}, "deleteSubscription")
	return newGroup("subscription", "Run functions for the messages of codeQ topics (also cs codeq subscription)",
		createCmd, list,
		byName("get", "Show a subscription", "getSubscription", func(ctx context.Context, s *session, name string) (api.Subscription, error) {
			return s.Subscriptions.Get(ctx, name)
		}),
		updateCmd, del,
		byName("enable", "Run the function of a subscription again", "enableSubscription", func(ctx context.Context, s *session, name string) (api.Subscription, error) {
			return s.Subscriptions.Enable(ctx, name)
		}),
		byName("disable", "Stop running the function of a subscription; its messages wait on the topic", "disableSubscription",
			func(ctx context.Context, s *session, name string) (api.Subscription, error) {
				return s.Subscriptions.Disable(ctx, name)
			}),
	)
}

// subscriptionDo runs do with the session of the command and prints the
// subscription it returns.
func (c *cli) subscriptionDo(ctx context.Context, do func(context.Context, *session) (api.Subscription, error)) error {
	return c.withSession(ctx, func(ctx context.Context, s *session) error {
		sub, err := do(ctx, s)
		if err != nil {
			return err
		}
		return output.One(c.printer, sub, subscriptionView())
	})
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

// request is the binding the flags describe, named name.
func (o workerOptions) request(name string) (api.CreateWorkerBindingRequest, error) {
	req := api.CreateWorkerBindingRequest{
		Name: name, Domain: o.domain, Tasklist: o.tasklist, WorkerID: o.workerID,
		ActivityMap: map[string]api.FunctionRef{}, Kind: o.kind, InputCodec: o.inputCodec, OutputCodec: o.outputCodec,
	}
	req.Pollers.Activity = o.pollers
	req.Limits.MaxInflightTasks = o.maxInflight
	if o.disabled {
		enabled := false
		req.Enabled = &enabled
	}
	for _, a := range o.activities {
		typ, target, ok := strings.Cut(a, "=")
		if !ok || typ == "" {
			return req, failure.Usagef("--activity %q: write <type>=<function>@<alias|version>", a)
		}
		ref, err := parseRef(target)
		if err != nil {
			return req, err
		}
		req.ActivityMap[typ] = ref
	}
	return req, nil
}

func (c *cli) workerCommand() *cobra.Command {
	var create, update workerOptions
	createCmd := calls(&cobra.Command{
		Use:   "create <name>",
		Short: "Run functions as the activities or workflows of a Cadence task list",
		Example: "  cs worker create payments --domain payments --tasklist payments-activities \\\n" +
			"    --worker-id sous-1 --activity ChargeCard=charge@prod",
		Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			req, err := create.request(args[0])
			if err != nil {
				return err
			}
			return c.workerDo(cmd.Context(), func(ctx context.Context, s *session) (api.WorkerBinding, error) {
				return s.Workers.Create(ctx, req, client.IdempotencyKey(client.NewIdempotencyKey()))
			})
		},
	}, "createWorkerBinding")
	create.add(createCmd.Flags())
	updateCmd := calls(&cobra.Command{
		Use:   "update <name>",
		Short: "Replace a worker binding",
		Args:  positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			req, err := update.request(args[0])
			if err != nil {
				return err
			}
			return c.workerDo(cmd.Context(), func(ctx context.Context, s *session) (api.WorkerBinding, error) {
				return s.Workers.Update(ctx, args[0], req)
			})
		},
	}, "updateWorkerBinding")
	update.add(updateCmd.Flags())
	for _, cmd := range []*cobra.Command{createCmd, updateCmd} {
		for _, name := range []string{"domain", "tasklist", "worker-id", "activity"} {
			_ = cmd.MarkFlagRequired(name)
		}
	}
	list := calls(&cobra.Command{
		Use: "list", Short: "List the worker bindings of the namespace", Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				workers, err := collect(s.Workers.List(ctx, client.ListOptions{}))
				if err != nil {
					return err
				}
				return output.Many(c.printer, workers, workerView())
			})
		},
	}, "listWorkerBindings")
	get := calls(&cobra.Command{
		Use: "get <name>", Short: "Show a worker binding", Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.workerDo(cmd.Context(), func(ctx context.Context, s *session) (api.WorkerBinding, error) {
				return s.Workers.Get(ctx, args[0])
			})
		},
	}, "getWorkerBinding")
	del := calls(&cobra.Command{
		Use: "delete <name>", Short: "Delete a worker binding", Args: positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				if err := s.Workers.Delete(ctx, args[0]); err != nil {
					return err
				}
				return c.printDeleted("worker binding", args[0])
			})
		},
	}, "deleteWorkerBinding")
	return newGroup("worker", "Run functions for Cadence task lists (also cs cadence worker)", createCmd, list, get, updateCmd, del)
}

// workerDo runs do with the session of the command and prints the binding
// it returns.
func (c *cli) workerDo(ctx context.Context, do func(context.Context, *session) (api.WorkerBinding, error)) error {
	return c.withSession(ctx, func(ctx context.Context, s *session) error {
		w, err := do(ctx, s)
		if err != nil {
			return err
		}
		return output.One(c.printer, w, workerView())
	})
}
