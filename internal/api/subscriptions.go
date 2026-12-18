package api

// SubscriptionBinding describes a codeQ subscription that triggers a function
// once per matching envelope on a topic. Bindings are owned by cs-control and
// consumed by an in-process subscription worker. The wire shape is documented
// in wiki/Event-Sources-codeQ-Topics.md ("Subscription triggers").
//
// Fields:
//   - Tenant / Namespace / Name: identity. (tenant, namespace, name) is unique.
//   - Topic: topic of the tenant's own codeQ queues to consume. codeQ hands
//     each message to one consumer, so a topic has at most one subscription.
//   - Filter: minimal expression string (see wiki/Event-Sources-codeQ-Topics.md);
//     empty means "match every envelope". Examples: `event.tenant == "t_x"`,
//     `body.kind != "ignored"`.
//   - FunctionRef: function to invoke per matching message.
//   - Mode: "ordered" handles one message at a time in each cs-control
//     replica; "unordered" handles up to `max_concurrency`. codeQ redelivers
//     a failed message later, so neither mode guarantees a global order.
//   - MaxConcurrency: messages in flight in unordered mode. Ignored for ordered.
//     Defaults to 1 when 0; bounded to a configurable cap by cs-control.
//   - CreatedAtMS / DeletedAtMS: lifecycle timestamps.
//   - Enabled: false stops the consumer without deleting the binding.
type SubscriptionBinding struct {
	Tenant         string      `json:"tenant"`
	Namespace      string      `json:"namespace"`
	Name           string      `json:"name"`
	Topic          string      `json:"topic"`
	Filter         string      `json:"filter,omitempty"`
	FunctionRef    ScheduleRef `json:"function_ref"`
	Mode           string      `json:"mode"`
	MaxConcurrency int         `json:"max_concurrency,omitempty"`
	CreatedAtMS    int64       `json:"created_at_ms"`
	DeletedAtMS    *int64      `json:"deleted_at_ms,omitempty"`
	Enabled        bool        `json:"enabled"`
}

// CreateSubscriptionRequest is the API payload accepted by cs-control when a
// subscription is created via POST /v1/.../subscriptions. Fields mirror
// SubscriptionBinding minus the timestamps and enabled flag.
type CreateSubscriptionRequest struct {
	Name           string      `json:"name"`
	Topic          string      `json:"topic"`
	Filter         string      `json:"filter,omitempty"`
	FunctionRef    ScheduleRef `json:"function_ref"`
	Mode           string      `json:"mode"`
	MaxConcurrency int         `json:"max_concurrency,omitempty"`
}

// Subscription delivery modes.
const (
	SubscriptionModeOrdered   = "ordered"
	SubscriptionModeUnordered = "unordered"
)
