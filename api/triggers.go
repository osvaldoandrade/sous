package api

// CreateScheduleRequest is the body of POST .../schedules.
type CreateScheduleRequest struct {
	Name string `json:"name"`
	// EverySeconds is the interval of an interval schedule.
	EverySeconds int `json:"every_seconds"`
	// OverlapPolicy is skip (also when empty), queue or parallel.
	OverlapPolicy string      `json:"overlap_policy"`
	Ref           FunctionRef `json:"ref"`
	// Payload is the event the function receives, any JSON value.
	Payload any `json:"payload"`
	// Kind is interval or cron. When empty it is cron if Cron is set, and
	// interval otherwise.
	Kind string `json:"kind,omitempty"`
	// Cron is a 5-field cron rule, for kind cron.
	Cron string `json:"cron,omitempty"`
	// TZ is the IANA time zone of the cron rule, UTC when empty.
	TZ       string `json:"tz,omitempty"`
	JitterMs int64  `json:"jitter_ms,omitempty"`
}

// Schedule runs a function at an interval or on a cron rule. It is the answer
// of POST .../schedules.
type Schedule struct {
	Tenant        string      `json:"tenant"`
	Namespace     string      `json:"namespace"`
	Name          string      `json:"name"`
	EverySeconds  int         `json:"every_seconds"`
	OverlapPolicy string      `json:"overlap_policy"`
	Ref           FunctionRef `json:"ref"`
	Payload       any         `json:"payload,omitempty"`
	Enabled       bool        `json:"enabled"`
	CreatedAtMS   int64       `json:"created_at_ms"`
	Kind          string      `json:"kind,omitempty"`
	Cron          string      `json:"cron,omitempty"`
	TZ            string      `json:"tz,omitempty"`
	JitterMs      int64       `json:"jitter_ms,omitempty"`
}

// CreateWorkerBindingRequest is the body of POST .../cadence/workers.
type CreateWorkerBindingRequest struct {
	Name     string `json:"name"`
	Domain   string `json:"domain"`
	Tasklist string `json:"tasklist"`
	WorkerID string `json:"worker_id"`
	// ActivityMap names the function each activity type runs.
	ActivityMap map[string]FunctionRef `json:"activity_map"`
	Pollers     WorkerPollers          `json:"pollers"`
	Limits      WorkerLimits           `json:"limits"`
	// InputCodec and OutputCodec are accepted, but the binding uses JSON.
	InputCodec  string `json:"input_codec,omitempty"`
	OutputCodec string `json:"output_codec,omitempty"`
}

// WorkerBinding ties a Cadence domain and task list to functions. It is the
// answer of POST .../cadence/workers.
type WorkerBinding struct {
	Tenant      string                 `json:"tenant"`
	Namespace   string                 `json:"namespace"`
	Name        string                 `json:"name"`
	Domain      string                 `json:"domain"`
	Tasklist    string                 `json:"tasklist"`
	WorkerID    string                 `json:"worker_id"`
	ActivityMap map[string]FunctionRef `json:"activity_map"`
	Pollers     WorkerPollers          `json:"pollers"`
	Limits      WorkerLimits           `json:"limits"`
	Enabled     bool                   `json:"enabled"`
	// InputCodec and OutputCodec are json, msgpack or raw; json when empty.
	InputCodec  string `json:"input_codec,omitempty"`
	OutputCodec string `json:"output_codec,omitempty"`
	// Kind is activity or workflow; activity when empty.
	Kind string `json:"kind,omitempty"`
}

// WorkerPollers are the pollers of a worker binding.
type WorkerPollers struct {
	// Activity is the number of pollers of activity tasks; 0 means 1.
	Activity int `json:"activity"`
}

// WorkerLimits are the limits of a worker binding.
type WorkerLimits struct {
	// MaxInflightTasks bounds the tasks in flight; 0 means the default.
	MaxInflightTasks int `json:"max_inflight_tasks"`
}

// CreateSubscriptionRequest is the body of POST .../subscriptions.
type CreateSubscriptionRequest struct {
	Name  string `json:"name"`
	Topic string `json:"topic"`
	// Filter is an expression a message must match; empty matches all.
	Filter      string      `json:"filter,omitempty"`
	FunctionRef FunctionRef `json:"function_ref"`
	// Mode is ordered (also when empty) or unordered.
	Mode string `json:"mode"`
	// MaxConcurrency bounds the messages handled at once in unordered mode.
	MaxConcurrency int `json:"max_concurrency,omitempty"`
}

// Subscription runs a function for each message on a codeQ topic. It is the
// answer of POST and GET .../subscriptions/{name}.
type Subscription struct {
	Tenant         string      `json:"tenant"`
	Namespace      string      `json:"namespace"`
	Name           string      `json:"name"`
	Topic          string      `json:"topic"`
	Filter         string      `json:"filter,omitempty"`
	FunctionRef    FunctionRef `json:"function_ref"`
	Mode           string      `json:"mode"`
	MaxConcurrency int         `json:"max_concurrency,omitempty"`
	CreatedAtMS    int64       `json:"created_at_ms"`
	DeletedAtMS    *int64      `json:"deleted_at_ms,omitempty"`
	Enabled        bool        `json:"enabled"`
}

// SubscriptionList is the answer of GET .../subscriptions.
type SubscriptionList struct {
	Subscriptions []Subscription `json:"subscriptions"`
}
