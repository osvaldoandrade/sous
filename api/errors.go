package api

// ErrorCode identifies an error for clients, which branch on it. Its values
// never change meaning. The HTTP status of an error follows from its code;
// wiki/Reference-Error-Codes.md says what each code means and what a client
// does about it.
type ErrorCode string

// The codes of the errors of the API. The comment of each ends with the HTTP
// status the code is answered with.
//
//nolint:gosec // G101: the names of error codes such as CS_AUTHN_INVALID_TOKEN are not credentials.
const (
	// CodeAuthnMissingToken: the request has no bearer token. 401.
	CodeAuthnMissingToken ErrorCode = "CS_AUTHN_MISSING_TOKEN"
	// CodeAuthnInvalidToken: the token is not one the installation accepts. 401.
	CodeAuthnInvalidToken ErrorCode = "CS_AUTHN_INVALID_TOKEN"
	// CodeAuthnExpiredToken: the token expired. 401.
	CodeAuthnExpiredToken ErrorCode = "CS_AUTHN_EXPIRED_TOKEN"
	// CodeIdentityUnavailable: the signing keys of the identity provider
	// could not be read, so the token could be neither accepted nor refused. 503.
	CodeIdentityUnavailable ErrorCode = "CS_IDENTITY_UNAVAILABLE"
	// CodeAuthzDenied: no role of the token grants the action. 403.
	CodeAuthzDenied ErrorCode = "CS_AUTHZ_DENIED"
	// CodeAuthzRoleMissing: the version lists none of the token's roles. 403.
	CodeAuthzRoleMissing ErrorCode = "CS_AUTHZ_ROLE_MISSING"
	// CodeAuthzResourceMismatch: the tenant of the path is not the token's. 403.
	CodeAuthzResourceMismatch ErrorCode = "CS_AUTHZ_RESOURCE_MISMATCH"
	// CodeValidationFailed: the request is malformed or breaks a rule. 400.
	CodeValidationFailed ErrorCode = "CS_VALIDATION_FAILED"
	// CodeValidationManifestInvalid: the manifest of the bundle is invalid. 400.
	CodeValidationManifestInvalid ErrorCode = "CS_VALIDATION_MANIFEST_INVALID"
	// CodeValidationBundleTooLarge: the bundle breaks a size rule. 400.
	CodeValidationBundleTooLarge ErrorCode = "CS_VALIDATION_BUNDLE_TOO_LARGE"
	// CodeValidationNameInvalid: a name breaks the rule of names. 400.
	CodeValidationNameInvalid ErrorCode = "CS_VALIDATION_NAME_INVALID"
	// CodeBundleTooLarge: the bundle is larger than the limit. 413.
	CodeBundleTooLarge ErrorCode = "CS_BUNDLE_TOO_LARGE"
	// CodeBodyTooLarge: the request body is larger than the limit. 413.
	CodeBodyTooLarge ErrorCode = "CS_BODY_TOO_LARGE"
	// CodeResultTooLarge: the result of the function is larger than the limit. 413.
	CodeResultTooLarge ErrorCode = "CS_RESULT_TOO_LARGE"
	// CodeLogLimitExceeded: the log of the activation reached its limit. 413.
	CodeLogLimitExceeded ErrorCode = "CS_LOG_LIMIT_EXCEEDED"
	// CodeRateLimited: the tenant sent too many requests; nothing ran. 429.
	CodeRateLimited ErrorCode = "CS_RATE_LIMITED"
	// CodeTenantInflightLimit: the tenant runs too many invocations. 429.
	CodeTenantInflightLimit ErrorCode = "CS_TENANT_INFLIGHT_LIMIT"
	// CodeConcurrencyLimit: the function or the invoker is at its limit;
	// nothing ran and the request may be repeated. 429.
	CodeConcurrencyLimit ErrorCode = "CS_CONCURRENCY_LIMIT"
	// CodeInvokerUnavailable: no invoker could be reached. 503.
	CodeInvokerUnavailable ErrorCode = "CS_INVOKER_UNAVAILABLE"
	// CodeIdempotencyConflict: the Idempotency-Key was used with another
	// request, or the first request with it is still in progress, or a
	// draft was published before with other code or configuration. 409.
	CodeIdempotencyConflict ErrorCode = "CS_IDEMPOTENCY_CONFLICT"
	// CodeAlreadyExists: another record holds the place of the one to
	// create, such as a function of the same name with another runtime, or
	// a topic that another subscription consumes. 409.
	CodeAlreadyExists ErrorCode = "CS_ALREADY_EXISTS"
	// CodeMethodNotAllowed: the route does not serve the method; Allow
	// lists the ones it serves. 405.
	CodeMethodNotAllowed ErrorCode = "CS_METHOD_NOT_ALLOWED"
	// CodeActivationTTLExpired: the activation ended and its record expired. 410.
	CodeActivationTTLExpired ErrorCode = "CS_ACTIVATION_TTL_EXPIRED"
	// CodeStorageUnavailable: the storage cannot be reached. 503.
	CodeStorageUnavailable ErrorCode = "CS_STORAGE_UNAVAILABLE"
	// CodeStorageWriteFailed: a write to the storage failed. 500.
	CodeStorageWriteFailed ErrorCode = "CS_STORAGE_WRITE_FAILED"
	// CodeStorageReadFailed: a read from the storage failed. 500.
	CodeStorageReadFailed ErrorCode = "CS_STORAGE_READ_FAILED"
	// CodeStorageCASFailed: a conditional write to the storage failed. 500.
	CodeStorageCASFailed ErrorCode = "CS_STORAGE_CAS_FAILED"
	// CodeCodeQPublishFailed: a message could not be published on codeQ. 500.
	CodeCodeQPublishFailed ErrorCode = "CS_CODEQ_PUBLISH_FAILED"
	// CodeCodeQSubscribeFailed: a topic of codeQ could not be consumed. 500.
	CodeCodeQSubscribeFailed ErrorCode = "CS_CODEQ_SUBSCRIBE_FAILED"
	// CodeCodeQCorrelationTimeout: codeQ did not answer in time. 504.
	CodeCodeQCorrelationTimeout ErrorCode = "CS_CODEQ_CORRELATION_TIMEOUT"
	// CodeCodeQNotConnected: the tenant's codeQ credential is missing or
	// was refused. 409.
	CodeCodeQNotConnected ErrorCode = "CS_CODEQ_NOT_CONNECTED"
	// CodeCodeQUnavailable: codeQ cannot be reached or is not ready. 503.
	CodeCodeQUnavailable ErrorCode = "CS_CODEQ_UNAVAILABLE"
	// CodeRuntimeTimeout: the function did not end by its deadline. 504.
	CodeRuntimeTimeout ErrorCode = "CS_RUNTIME_TIMEOUT"
	// CodeRuntimeMemoryLimit: the function went over its memory. 500.
	CodeRuntimeMemoryLimit ErrorCode = "CS_RUNTIME_MEMORY_LIMIT"
	// CodeRuntimeException: the function threw. 500.
	CodeRuntimeException ErrorCode = "CS_RUNTIME_EXCEPTION"
	// CodeRuntimeCapabilityDenied: the function used a capability its
	// manifest does not declare. 500.
	CodeRuntimeCapabilityDenied ErrorCode = "CS_RUNTIME_CAPABILITY_DENIED"
	// CodeCadencePollFailed: a poll of Cadence failed. 500.
	CodeCadencePollFailed ErrorCode = "CS_CADENCE_POLL_FAILED"
	// CodeCadenceRespondFailed: an answer to Cadence failed. 500.
	CodeCadenceRespondFailed ErrorCode = "CS_CADENCE_RESPOND_FAILED"
	// CodeCadenceHeartbeatFailed: a heartbeat to Cadence failed. 500.
	CodeCadenceHeartbeatFailed ErrorCode = "CS_CADENCE_HEARTBEAT_FAILED"
	// CodeCadenceCanceled: a heartbeat of an activity found that the
	// workflow asked to cancel it. 500.
	CodeCadenceCanceled ErrorCode = "CS_CADENCE_CANCELED"
	// CodeCadenceUnavailable: a call of a function to the workflow API of
	// Cadence found Cadence out of reach, or Cadence failed it without a
	// reason of its own. 503.
	CodeCadenceUnavailable ErrorCode = "CS_CADENCE_UNAVAILABLE"
	// CodeCadenceQueryFailed: the workflow a function queried answered the
	// query with a failure. 500.
	CodeCadenceQueryFailed ErrorCode = "CS_CADENCE_QUERY_FAILED"
	// CodeCadenceWorkflowFailed: the run whose result a function read closed
	// without one: it failed, timed out, was canceled or was terminated. 500.
	CodeCadenceWorkflowFailed ErrorCode = "CS_CADENCE_WORKFLOW_FAILED"
	// CodeSchedulerStateWriteFailed: the state of a schedule could not be
	// written. 500.
	CodeSchedulerStateWriteFailed ErrorCode = "CS_SCHEDULER_STATE_WRITE_FAILED"
	// CodeRuntimeUnsupported: the manifest names a runtime that is not
	// installed. 400.
	CodeRuntimeUnsupported ErrorCode = "CS_RUNTIME_UNSUPPORTED"
	// CodeValidationUnsupportedCodec: a worker binding names an unknown
	// codec. 400.
	CodeValidationUnsupportedCodec ErrorCode = "CS_VALIDATION_UNSUPPORTED_CODEC"
	// CodeRetryExhausted: an asynchronous invocation used all its retries. 502.
	CodeRetryExhausted ErrorCode = "CS_RETRY_EXHAUSTED"
	// CodeImportNotFound: the code imports a module the bundle does not
	// declare. 422.
	CodeImportNotFound ErrorCode = "CS_IMPORT_NOT_FOUND"
	// CodeWorkflowNonDeterministic: a workflow calls APIs that break its
	// replay; the answer is a WorkflowNonDeterministicError. 422.
	CodeWorkflowNonDeterministic ErrorCode = "CS_WORKFLOW_NON_DETERMINISTIC"
	// CodeSecretNotFound: a secret of the version does not exist. 404.
	CodeSecretNotFound ErrorCode = "CS_SECRET_NOT_FOUND"
	// CodeSecretUnavailable: the secret provider cannot be reached. 503.
	CodeSecretUnavailable ErrorCode = "CS_SECRET_UNAVAILABLE"
	// CodeEgressDenied: the egress policy refused an outbound call. 403.
	CodeEgressDenied ErrorCode = "CS_EGRESS_DENIED"
	// CodeHTTPFetchFailed: a request of a function could not be completed.
	// A function sees it; an uncaught one fails the function with
	// CS_RUNTIME_EXCEPTION. 500.
	CodeHTTPFetchFailed ErrorCode = "CS_HTTP_FETCH_FAILED"
	// CodeInvokeFailed: a function that another one called with cs.invoke
	// failed. A function sees it; an uncaught one fails the function with
	// CS_RUNTIME_EXCEPTION. 500.
	CodeInvokeFailed ErrorCode = "CS_INVOKE_FAILED"
	// CodeInvokeDepthExceeded: a call of cs.invoke would go deeper than the
	// invoker allows. A function sees it; an uncaught one fails the function
	// with CS_RUNTIME_EXCEPTION. 500.
	CodeInvokeDepthExceeded ErrorCode = "CS_INVOKE_DEPTH_EXCEEDED"
	// CodeSignatureMissing: the publish needs a signature and has none. 400.
	CodeSignatureMissing ErrorCode = "CS_SIGNATURE_MISSING"
	// CodeSignatureInvalid: the signature does not verify. 400.
	CodeSignatureInvalid ErrorCode = "CS_SIGNATURE_INVALID"
	// CodeSignatureKeyNotFound: the tenant has no signing key. 404.
	CodeSignatureKeyNotFound ErrorCode = "CS_SIGNATURE_KEY_NOT_FOUND"
	// CodeNotFound: a record the request names does not exist, or no route
	// has the path of the request. 404.
	CodeNotFound ErrorCode = "CS_NOT_FOUND"
	// CodeInternal: the server failed; the message does not carry the
	// cause, which the log of the server keeps under the request ID. 500.
	CodeInternal ErrorCode = "CS_INTERNAL"
)

// ErrorEnvelope is the body of every error answer.
type ErrorEnvelope struct {
	Error ErrorBody `json:"error"`
}

// ErrorBody is what an error answer says: its code, a message for people,
// the request it answers and, for an invalid request, the fields at fault.
type ErrorBody struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
	// RequestID is the request's X-Request-Id. It is left out when unknown.
	RequestID string `json:"request_id,omitempty"`
	// Details name the fields of the request that are at fault, when the
	// error is about some. It is left out otherwise.
	Details []ErrorDetail `json:"details,omitempty"`
}

// ErrorDetail is what is wrong with one field of a request.
type ErrorDetail struct {
	// Field is the path of the field in the request, such as name or
	// config.timeout_ms.
	Field   string `json:"field"`
	Message string `json:"message"`
}

// WorkflowNonDeterministicError is the error answer of a publish refused with
// CodeWorkflowNonDeterministic: the envelope, with the call sites that break
// the replay of the workflow.
type WorkflowNonDeterministicError struct {
	Error WorkflowNonDeterministicBody `json:"error"`
}

// WorkflowNonDeterministicBody is the ErrorBody of a
// WorkflowNonDeterministicError, with its violations.
type WorkflowNonDeterministicBody struct {
	Code       ErrorCode              `json:"code"`
	Message    string                 `json:"message"`
	RequestID  string                 `json:"request_id"`
	Details    []ErrorDetail          `json:"details,omitempty"`
	Violations []DeterminismViolation `json:"violations"`
}

// DeterminismViolation is a call site that breaks the replay of a workflow.
type DeterminismViolation struct {
	File   string `json:"file"`
	Line   int    `json:"line"`
	Column int    `json:"column"`
	// Pattern is the banned API, such as Date.now.
	Pattern string `json:"pattern"`
	Message string `json:"message"`
}
