package api

// InvokeAPIRequest is the body of POST .../functions/{name}:invoke.
type InvokeAPIRequest struct {
	Ref InvokeRef `json:"ref"`
	// Mode is sync, the default, to run the invocation now, or async to queue
	// it, either in any case. Any other value is refused with 400.
	Mode string `json:"mode"`
	// Event is what the function receives, any JSON value.
	Event any `json:"event"`
}

// InvokeRef names the version to run: the version when it is greater than 0,
// or else the version the alias points to.
type InvokeRef struct {
	Alias   string `json:"alias,omitempty"`
	Version int64  `json:"version,omitempty"`
}

// InvokeResult is the answer of an invocation run now (status 200): its
// outcome, also when the function failed.
type InvokeResult struct {
	ActivationID string `json:"activation_id"`
	DurationMS   int64  `json:"duration_ms"`
	// Error says why the function failed, or is nil.
	Error *InvocationError `json:"error"`
	// Result is what the function returned, or nil.
	Result *FunctionResponse `json:"result"`
	// Status is the outcome, such as success, error or timeout.
	Status string `json:"status"`
}

// InvokeQueued is the answer of a queued invocation (status 202). Its
// header Location is the path of the activation, which reads queued at once.
type InvokeQueued struct {
	ActivationID string `json:"activation_id"`
	// Status is queued.
	Status string `json:"status"`
}

// InvokeStatusQueued is the Status of an InvokeQueued.
const InvokeStatusQueued = "queued"

// FunctionResponse is what a function returns: the status code, the headers
// and the body of the HTTP answer it means.
type FunctionResponse struct {
	StatusCode int               `json:"statusCode"`
	Headers    map[string]string `json:"headers,omitempty"`
	Body       string            `json:"body,omitempty"`
	// IsBase64Encoded is true when Body is base64.
	IsBase64Encoded bool `json:"isBase64Encoded,omitempty"`
}

// InvocationError says why a function failed.
type InvocationError struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
	// Code is the code the function chose for its failure, such as
	// CARD_DECLINED, when it chose one. A failure the platform detected has
	// none.
	Code string `json:"code,omitempty"`
	// Retryable says whether the function said its work may succeed when it
	// runs again; nil when it said nothing.
	Retryable *bool `json:"retryable,omitempty"`
}

// HeaderAnswerFrom is the header of an answer of the HTTP gateway that says
// who wrote it. The gateway sets it to AnswerFromFunction on every answer
// that a function returned, stored answers included, over any value the
// function gave it, and never on an error of its own. An answer without it is
// the gateway's own, or comes from a gateway older than the header: there,
// only a body in the error envelope tells an error of the gateway.
const HeaderAnswerFrom = "X-CS-Answer-From"

// AnswerFromFunction is the value of HeaderAnswerFrom on the answer of a
// function.
const AnswerFromFunction = "function"
