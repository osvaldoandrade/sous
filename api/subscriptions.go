package api

// CreateSubscriptionRequest is the body of POST .../subscriptions.
type CreateSubscriptionRequest struct {
	Name  string `json:"name"`
	Topic string `json:"topic"`
	// Filter is an expression a message must match; empty matches all.
	Filter string `json:"filter,omitempty"`
	// Ref names the function that runs for each message.
	Ref FunctionRef `json:"ref"`
	// Mode is ordered (also when empty) or unordered.
	Mode string `json:"mode"`
	// MaxConcurrency bounds the messages handled at once in unordered mode.
	MaxConcurrency int `json:"max_concurrency,omitempty"`
}

// UpdateSubscriptionRequest is the body of PUT .../subscriptions/{name}. It
// replaces what the subscription consumes and runs; the name, the time of
// creation and whether it is enabled stay.
type UpdateSubscriptionRequest struct {
	Topic string `json:"topic"`
	// Filter is an expression a message must match; empty matches all.
	Filter string `json:"filter,omitempty"`
	// Ref names the function that runs for each message.
	Ref FunctionRef `json:"ref"`
	// Mode is ordered (also when empty) or unordered.
	Mode string `json:"mode"`
	// MaxConcurrency bounds the messages handled at once in unordered mode.
	MaxConcurrency int `json:"max_concurrency,omitempty"`
}

// Subscription runs a function for each message on a codeQ topic. It is the
// answer of the routes of .../subscriptions/{name} but DELETE, and of POST
// .../subscriptions; GET .../subscriptions lists them in a List.
type Subscription struct {
	Tenant         string      `json:"tenant"`
	Namespace      string      `json:"namespace"`
	Name           string      `json:"name"`
	Topic          string      `json:"topic"`
	Filter         string      `json:"filter,omitempty"`
	Ref            FunctionRef `json:"ref"`
	Mode           string      `json:"mode"`
	MaxConcurrency int         `json:"max_concurrency,omitempty"`
	CreatedAtMS    int64       `json:"created_at_ms"`
	DeletedAtMS    *int64      `json:"deleted_at_ms,omitempty"`
	// Enabled is false while the subscription is disabled: its function
	// runs for no message, and the messages wait on the topic.
	Enabled bool `json:"enabled"`
}
