// Package errors is the error vocabulary of Sous: the codes clients see,
// such as CS_NOT_FOUND or CS_RUNTIME_TIMEOUT, and the error type that carries
// one. It depends on the standard library alone; internal/httpx gives each
// code its HTTP status.
package errors

import (
	"errors"
	"fmt"
)

// Code identifies an error for clients. Its values never change meaning:
// clients branch on them.
type Code string

// The codes of Sous. wiki/Reference-Error-Codes.md says what each means and
// what a client does about it.
const (
	CSAuthnMissingToken Code = "CS_AUTHN_MISSING_TOKEN"
	CSAuthnInvalidToken Code = "CS_AUTHN_INVALID_TOKEN"
	CSAuthnExpiredToken Code = "CS_AUTHN_EXPIRED_TOKEN"
	// CSIdentityUnavailable means the identity provider's signing keys
	// could not be obtained, so a token could be neither accepted nor
	// rejected. It maps to 503, not 401: the caller's token may be valid.
	CSIdentityUnavailable Code = "CS_IDENTITY_UNAVAILABLE"
	CSAuthzDenied         Code = "CS_AUTHZ_DENIED"
	CSAuthzRoleMissing    Code = "CS_AUTHZ_ROLE_MISSING"
	CSAuthzResourceMis    Code = "CS_AUTHZ_RESOURCE_MISMATCH"
	CSValidationFailed    Code = "CS_VALIDATION_FAILED"
	CSValidationManifest  Code = "CS_VALIDATION_MANIFEST_INVALID"
	CSValidationBundle    Code = "CS_VALIDATION_BUNDLE_TOO_LARGE"
	CSValidationName      Code = "CS_VALIDATION_NAME_INVALID"
	// Size-limit errors carry HTTP 413 semantics. See wiki/Reference-Error-Codes.md and
	// wiki/Operators-Capacity-and-Limits.md.

	CSBundleTooLarge   Code = "CS_BUNDLE_TOO_LARGE"
	CSBodyTooLarge     Code = "CS_BODY_TOO_LARGE"
	CSResultTooLarge   Code = "CS_RESULT_TOO_LARGE"
	CSLogLimitExceeded Code = "CS_LOG_LIMIT_EXCEEDED"
	// Quota errors carry HTTP 429 semantics.

	CSRateLimited       Code = "CS_RATE_LIMITED"
	CSTenantInflightLim Code = "CS_TENANT_INFLIGHT_LIMIT"
	// CSConcurrencyLimit refuses an invocation whose caller waits because
	// the function already runs max_concurrency times, or the invoker is at
	// its own limit. Nothing was run; the caller may repeat the request.
	CSConcurrencyLimit Code = "CS_CONCURRENCY_LIMIT"
	// CSInvokerUnavailable means no invoker could be reached to run a
	// function for a caller that waits.
	CSInvokerUnavailable Code = "CS_INVOKER_UNAVAILABLE"
	// CSIdempotencyConflict refuses a request whose Idempotency-Key was
	// used with another request, or whose first request with the same key
	// is still in progress. HTTP 409.
	CSIdempotencyConflict Code = "CS_IDEMPOTENCY_CONFLICT"
	// CSAlreadyExists refuses to create a record whose place another one
	// holds: a function of the same name with another runtime, or whose
	// delete has not finished, or a topic another subscription consumes.
	// HTTP 409.
	CSAlreadyExists Code = "CS_ALREADY_EXISTS"
	// CSMethodNotAllowed answers a route that exists with a method it does
	// not serve. The answer lists the methods it serves in Allow. HTTP 405.
	CSMethodNotAllowed Code = "CS_METHOD_NOT_ALLOWED"
	// Activation TTL expiry carries HTTP 410 semantics.

	CSActivationTTLExpired Code = "CS_ACTIVATION_TTL_EXPIRED"
	CSStorageUnavailable   Code = "CS_STORAGE_UNAVAILABLE"
	CSStorageWriteFailed   Code = "CS_STORAGE_WRITE_FAILED"
	CSStorageReadFailed    Code = "CS_STORAGE_READ_FAILED"
	CSStorageCASFailed     Code = "CS_STORAGE_CAS_FAILED"
	CSCodeQPublishFailed   Code = "CS_CODEQ_PUBLISH_FAILED"
	CSCodeQSubFailed       Code = "CS_CODEQ_SUBSCRIBE_FAILED"
	CSCodeQTimeout         Code = "CS_CODEQ_CORRELATION_TIMEOUT"
	// CSCodeQNotConnected means a tenant's codeQ credential is missing or
	// was refused, so its queues cannot be used.
	CSCodeQNotConnected Code = "CS_CODEQ_NOT_CONNECTED"
	// CSCodeQUnavailable means codeQ could not be reached or is not ready.
	CSCodeQUnavailable  Code = "CS_CODEQ_UNAVAILABLE"
	CSRuntimeTimeout    Code = "CS_RUNTIME_TIMEOUT"
	CSRuntimeMemory     Code = "CS_RUNTIME_MEMORY_LIMIT"
	CSRuntimeException  Code = "CS_RUNTIME_EXCEPTION"
	CSRuntimeCapDenied  Code = "CS_RUNTIME_CAPABILITY_DENIED"
	CSCadencePollFailed Code = "CS_CADENCE_POLL_FAILED"
	CSCadenceRespFailed Code = "CS_CADENCE_RESPOND_FAILED"
	CSCadenceHBFailed   Code = "CS_CADENCE_HEARTBEAT_FAILED"
	// CSCadenceCanceled is what a heartbeat of an activity throws when the
	// workflow requested the activity's cancellation.
	CSCadenceCanceled Code = "CS_CADENCE_CANCELED"
	// CSCadenceUnavailable is what a call of a function to the workflow API
	// of Cadence (cs.cadence.startWorkflow and the calls beside it) fails
	// with when Cadence could not be reached, or failed the call without a
	// reason of its own: it did not answer in time, was too busy, or failed.
	// Making the call again may succeed.
	CSCadenceUnavailable Code = "CS_CADENCE_UNAVAILABLE"
	// CSCadenceQueryFailed is what cs.cadence.queryWorkflow fails with when
	// the workflow answered the query with a failure: its handler failed, or
	// it has no handler of that query type.
	CSCadenceQueryFailed Code = "CS_CADENCE_QUERY_FAILED"
	// CSCadenceWorkflowFailed is what cs.cadence.workflowResult fails with
	// when the run closed without a result: it failed, timed out, was
	// canceled or was terminated. The message says which, with what Cadence
	// recorded.
	CSCadenceWorkflowFailed Code = "CS_CADENCE_WORKFLOW_FAILED"
	CSSchedulerStateWrite   Code = "CS_SCHEDULER_STATE_WRITE_FAILED"
	// CSRuntimeUnsupported is returned when a manifest declares a runtime
	// that has no registered handler in the control plane. Carries HTTP 400
	// semantics. See wiki/Developers-REST-API.md and wiki/Creating-Functions-JavaScript.md.
	CSRuntimeUnsupported Code = "CS_RUNTIME_UNSUPPORTED"
	// CSValidationUnsupportedCodec is returned when a WorkerBinding
	// references a codec name not registered with internal/cadence. It
	// carries HTTP 400 semantics via the CS_VALIDATION_ prefix.
	CSValidationUnsupportedCodec Code = "CS_VALIDATION_UNSUPPORTED_CODEC"
	// CSRetryExhausted is surfaced when a trigger-level RetryPolicy has
	// consumed all attempts for an async invocation and the last result
	// still carries a retryable error. The original payload is then
	// forwarded to the DLQ topic and the metric cs_invoke_dlq_total
	// is incremented. Carries HTTP 502 semantics: the platform exhausted
	// its retry budget against an unreachable downstream. See
	// wiki/Managing-Functions-Retries.md "Retry & DLQ" and wiki/Event-Sources-codeQ-Topics.md.
	CSRetryExhausted Code = "CS_RETRY_EXHAUSTED"
	// CSImportNotFound is returned when cs-js function code attempts to
	// resolve a bare specifier that is not present in the frozen import
	// map of the bundle. The control plane freezes the import map at
	// publish time (see wiki/Creating-Functions-JavaScript.md and roadmap task E5.01);
	// the runtime refuses any specifier the publisher did not declare.
	// Carries HTTP 422 (Unprocessable Entity) semantics.
	CSImportNotFound Code = "CS_IMPORT_NOT_FOUND"
	// CSWorkflowNonDeterministic is returned when cs-control runs the
	// publish-time static determinism linter against a workflow-kind
	// function and detects banned-API usage (Date.now, Math.random,
	// setTimeout, etc.). The error body carries a structured
	// violations[] list so the publishing agent can fix each call site.
	// Carries HTTP 422 (Unprocessable Entity) semantics. See
	// internal/cadence/determinism and wiki/Development-Tools-Determinism-Linter.md
	// "Determinism rules" (roadmap task E8.03).
	CSWorkflowNonDeterministic Code = "CS_WORKFLOW_NON_DETERMINISTIC"
	// CSSecretNotFound is surfaced by the cs-invoker-pool secret
	// provider chain (E6.01) when a VersionConfig.Secrets entry resolves
	// to a path that does not exist in the configured external vault.
	// The activation fails before user code runs so the function never
	// observes a half-injected env. Carries HTTP 404 semantics: the
	// reference is well-formed but the backing material is missing.
	// See internal/plugins/secrets and wiki/Operators-Security.md "Secrets".
	CSSecretNotFound Code = "CS_SECRET_NOT_FOUND"
	// CSSecretUnavailable indicates the secret provider could not be
	// reached or rejected the request (transport error, auth failure,
	// 5xx from the vault). Distinct from CSSecretNotFound so a probe
	// can tell "vault is down" from "secret is missing". Carries HTTP
	// 503 semantics so the gateway / scheduler can retry the activation
	// against a healthier replica.
	CSSecretUnavailable Code = "CS_SECRET_UNAVAILABLE"
	// CSEgressDenied is returned when an outbound network call from
	// user code is rejected by the per-tenant egress allowlist
	// (roadmap E6.02). The runtime layers this check on top of the
	// existing manifest http.allowHosts list and the non-negotiable
	// private-IP block from wiki/Operators-Security.md. The error
	// message names the policy hit so operators can audit denials
	// from the activation log. Carries HTTP 403 (Forbidden)
	// semantics. See wiki/Operators-Security.md "Network egress".
	CSEgressDenied Code = "CS_EGRESS_DENIED"
	// CSHTTPFetchFailed is what a request of a function (cs.http.fetch)
	// fails with when it could not be completed: the host could not be
	// resolved or reached, the connection or TLS failed, too many
	// redirects, or the request ran out of its timeout. Repeating it may
	// succeed. A function that does not catch it fails with
	// CS_RUNTIME_EXCEPTION.
	CSHTTPFetchFailed Code = "CS_HTTP_FETCH_FAILED"
	// CSInvokeFailed is what a call of another function (cs.invoke) fails
	// with when that function failed. It carries the code and the word on
	// retrying of a failure the called function chose. A function that does
	// not catch it fails with CS_RUNTIME_EXCEPTION.
	CSInvokeFailed Code = "CS_INVOKE_FAILED"
	// CSInvokeDepthExceeded refuses a call of another function (cs.invoke)
	// that would go deeper than cs_invoker_pool.limits.invoke_depth from
	// the first function of the chain. The function was not run.
	CSInvokeDepthExceeded Code = "CS_INVOKE_DEPTH_EXCEEDED"
	// E5.02 signed-bundle errors. See wiki/Operators-Security.md "Signing".

	CSSignatureMissing     Code = "CS_SIGNATURE_MISSING"
	CSSignatureInvalid     Code = "CS_SIGNATURE_INVALID"
	CSSignatureKeyNotFound Code = "CS_SIGNATURE_KEY_NOT_FOUND"
	// CSNotFound is the resource named by the request (a function, an
	// alias, a schedule, a binding...) that does not exist. HTTP 404.
	CSNotFound Code = "CS_NOT_FOUND"
	// CSInternal is a failure of the server itself. Its message never
	// carries the internal cause, which stays in the server's log. HTTP 500.
	CSInternal Code = "CS_INTERNAL"
)

// CSError is an error with a code. Message is what a client may read;
// Cause, when set, stays on the server. Details, when set, name the fields of
// the request that are at fault.
type CSError struct {
	Code      Code
	Message   string
	RequestID string
	Cause     error
	Details   []FieldError
}

// FieldError is what is wrong with one field of a request. Field is its
// path in the request, such as name or config.timeout_ms.
type FieldError struct {
	Field   string
	Message string
}

// Error returns the code, the message and the cause.
func (e *CSError) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap returns the cause.
func (e *CSError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// New returns an error with code and message.
func New(code Code, message string) *CSError {
	return &CSError{Code: code, Message: message}
}

// Wrap returns an error with code and message, caused by err.
func Wrap(code Code, message string, err error) *CSError {
	return &CSError{Code: code, Message: message, Cause: err}
}

// Invalid returns the CS_VALIDATION_FAILED error of a request whose field is
// at fault: its message is the field and what is wrong with it, and its
// details name them.
func Invalid(field, message string) *CSError {
	return &CSError{Code: CSValidationFailed, Message: field + ": " + message, Details: []FieldError{{Field: field, Message: message}}}
}

// WithDetails returns a copy of e that names the fields at fault.
func (e *CSError) WithDetails(details ...FieldError) *CSError {
	clone := *e
	clone.Details = append(append([]FieldError(nil), e.Details...), details...)
	return &clone
}

// WithRequestID returns a copy of the CSError in err's chain that carries
// requestID, or err itself when it has none. err is not changed.
func WithRequestID(err error, requestID string) error {
	var csErr *CSError
	if errors.As(err, &csErr) {
		clone := *csErr
		clone.RequestID = requestID
		return &clone
	}
	return err
}
