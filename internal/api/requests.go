// Package api holds the bodies of the requests and answers of the Sous HTTP
// API that are not records of the domain.
package api

import "github.com/osvaldoandrade/sous/internal/domain"

// CreateFunctionRequest is the body of POST .../functions.
type CreateFunctionRequest struct {
	Name    string `json:"name"`
	Runtime string `json:"runtime"`
	Entry   string `json:"entry"`
	Handler string `json:"handler"`
}

// UploadDraftRequest is the body of PUT .../functions/{name}/draft: the files
// of the bundle by path, each base64.
type UploadDraftRequest struct {
	Files map[string]string `json:"files"`
}

// PublishVersionRequest is the body of POST .../functions/{name}/versions.
type PublishVersionRequest struct {
	DraftID string               `json:"draft_id"`
	Config  domain.VersionConfig `json:"config"`
	Alias   string               `json:"alias,omitempty"`
}

// SetAliasRequest is the body of PUT .../functions/{name}/aliases/{alias}.
type SetAliasRequest struct {
	Version int64 `json:"version"`
}

// InvokeAPIRequest is the body of POST .../functions/{name}:invoke.
type InvokeAPIRequest struct {
	Ref struct {
		Alias   string `json:"alias,omitempty"`
		Version int64  `json:"version,omitempty"`
	} `json:"ref"`
	Mode  string `json:"mode"`
	Event any    `json:"event"`
}

// CreateScheduleRequest is the body of POST .../schedules.
type CreateScheduleRequest struct {
	Name          string     `json:"name"`
	EverySeconds  int        `json:"every_seconds"`
	OverlapPolicy string     `json:"overlap_policy"`
	Ref           domain.Ref `json:"ref"`
	Payload       any        `json:"payload"`
	// E4.01: optional cron trigger inputs. Mixing Cron with EverySeconds
	// is rejected by validateScheduleRequest in cs-control. Kind defaults
	// to "interval" when EverySeconds is set and "cron" when Cron is set.
	Kind     string `json:"kind,omitempty"`
	Cron     string `json:"cron,omitempty"`
	TZ       string `json:"tz,omitempty"`
	JitterMs int64  `json:"jitter_ms,omitempty"`
}

// CreateWorkerBindingRequest is the body of POST .../cadence/workers.
type CreateWorkerBindingRequest struct {
	Name        string                `json:"name"`
	Domain      string                `json:"domain"`
	Tasklist    string                `json:"tasklist"`
	WorkerID    string                `json:"worker_id"`
	ActivityMap map[string]domain.Ref `json:"activity_map"`
	Pollers     struct {
		Activity int `json:"activity"`
	} `json:"pollers"`
	Limits struct {
		MaxInflightTasks int `json:"max_inflight_tasks"`
	} `json:"limits"`
	// InputCodec / OutputCodec mirror WorkerBinding fields and let a
	// caller pin per-tasklist payload codecs at binding-create time.
	// Validated against the codec registry — unknown values are rejected
	// with CS_VALIDATION_UNSUPPORTED_CODEC.
	InputCodec  string `json:"input_codec,omitempty"`
	OutputCodec string `json:"output_codec,omitempty"`
}

// CreateSubscriptionRequest is the API payload accepted by cs-control when a
// subscription is created via POST /v1/.../subscriptions. Fields mirror
// SubscriptionBinding minus the timestamps and enabled flag.
type CreateSubscriptionRequest struct {
	Name           string     `json:"name"`
	Topic          string     `json:"topic"`
	Filter         string     `json:"filter,omitempty"`
	FunctionRef    domain.Ref `json:"function_ref"`
	Mode           string     `json:"mode"`
	MaxConcurrency int        `json:"max_concurrency,omitempty"`
}
