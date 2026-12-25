use serde::{Deserialize, Serialize};

use super::enums::string_enum;
use super::wire;

string_enum! {
    /// Schema `ErrorCode`: the code of an error, which sets its HTTP status.
    pub enum ErrorCode {
        /// `CS_AUTHN_MISSING_TOKEN`: the call has no access token. 401.
        AuthnMissingToken = "CS_AUTHN_MISSING_TOKEN",
        /// `CS_AUTHN_INVALID_TOKEN`: the installation does not accept the token. 401.
        AuthnInvalidToken = "CS_AUTHN_INVALID_TOKEN",
        /// `CS_AUTHN_EXPIRED_TOKEN`: the token expired. 401.
        AuthnExpiredToken = "CS_AUTHN_EXPIRED_TOKEN",
        /// `CS_IDENTITY_UNAVAILABLE`: the signing keys of Tikti are out of reach. 503.
        IdentityUnavailable = "CS_IDENTITY_UNAVAILABLE",
        /// `CS_AUTHZ_DENIED`: no role of the token grants the action. 403.
        AuthzDenied = "CS_AUTHZ_DENIED",
        /// `CS_AUTHZ_ROLE_MISSING`: the version's roles list none of the token's. 403.
        AuthzRoleMissing = "CS_AUTHZ_ROLE_MISSING",
        /// `CS_AUTHZ_RESOURCE_MISMATCH`: the tenant of the path is not the token's. 403.
        AuthzResourceMismatch = "CS_AUTHZ_RESOURCE_MISMATCH",
        /// `CS_VALIDATION_FAILED`: the request is invalid. 400.
        ValidationFailed = "CS_VALIDATION_FAILED",
        /// `CS_VALIDATION_MANIFEST_INVALID`: the manifest of the draft is invalid. 400.
        ValidationManifestInvalid = "CS_VALIDATION_MANIFEST_INVALID",
        /// `CS_VALIDATION_BUNDLE_TOO_LARGE`. 400.
        ValidationBundleTooLarge = "CS_VALIDATION_BUNDLE_TOO_LARGE",
        /// `CS_VALIDATION_NAME_INVALID`: a name breaks its rule. 400.
        ValidationNameInvalid = "CS_VALIDATION_NAME_INVALID",
        /// `CS_BUNDLE_TOO_LARGE`. 413.
        BundleTooLarge = "CS_BUNDLE_TOO_LARGE",
        /// `CS_BODY_TOO_LARGE`. 413.
        BodyTooLarge = "CS_BODY_TOO_LARGE",
        /// `CS_RESULT_TOO_LARGE`. 413.
        ResultTooLarge = "CS_RESULT_TOO_LARGE",
        /// `CS_LOG_LIMIT_EXCEEDED`. 413.
        LogLimitExceeded = "CS_LOG_LIMIT_EXCEEDED",
        /// `CS_RATE_LIMITED`: the tenant is over its request rate. 429.
        RateLimited = "CS_RATE_LIMITED",
        /// `CS_TENANT_INFLIGHT_LIMIT`. 429.
        TenantInflightLimit = "CS_TENANT_INFLIGHT_LIMIT",
        /// `CS_CONCURRENCY_LIMIT`. 429.
        ConcurrencyLimit = "CS_CONCURRENCY_LIMIT",
        /// `CS_INVOKER_UNAVAILABLE`. 503.
        InvokerUnavailable = "CS_INVOKER_UNAVAILABLE",
        /// `CS_IDEMPOTENCY_CONFLICT`. 409.
        IdempotencyConflict = "CS_IDEMPOTENCY_CONFLICT",
        /// `CS_ALREADY_EXISTS`. 409.
        AlreadyExists = "CS_ALREADY_EXISTS",
        /// `CS_METHOD_NOT_ALLOWED`. 405.
        MethodNotAllowed = "CS_METHOD_NOT_ALLOWED",
        /// `CS_ACTIVATION_TTL_EXPIRED`. 410.
        ActivationTtlExpired = "CS_ACTIVATION_TTL_EXPIRED",
        /// `CS_STORAGE_UNAVAILABLE`. 503.
        StorageUnavailable = "CS_STORAGE_UNAVAILABLE",
        /// `CS_STORAGE_WRITE_FAILED`. 500.
        StorageWriteFailed = "CS_STORAGE_WRITE_FAILED",
        /// `CS_STORAGE_READ_FAILED`. 500.
        StorageReadFailed = "CS_STORAGE_READ_FAILED",
        /// `CS_STORAGE_CAS_FAILED`. 500.
        StorageCasFailed = "CS_STORAGE_CAS_FAILED",
        /// `CS_CODEQ_PUBLISH_FAILED`. 500.
        CodeQPublishFailed = "CS_CODEQ_PUBLISH_FAILED",
        /// `CS_CODEQ_SUBSCRIBE_FAILED`. 500.
        CodeQSubscribeFailed = "CS_CODEQ_SUBSCRIBE_FAILED",
        /// `CS_CODEQ_CORRELATION_TIMEOUT`. 504.
        CodeQCorrelationTimeout = "CS_CODEQ_CORRELATION_TIMEOUT",
        /// `CS_CODEQ_NOT_CONNECTED`. 409.
        CodeQNotConnected = "CS_CODEQ_NOT_CONNECTED",
        /// `CS_CODEQ_UNAVAILABLE`. 503.
        CodeQUnavailable = "CS_CODEQ_UNAVAILABLE",
        /// `CS_RUNTIME_TIMEOUT`: the function did not end by its deadline. 504.
        RuntimeTimeout = "CS_RUNTIME_TIMEOUT",
        /// `CS_RUNTIME_MEMORY_LIMIT`. 500.
        RuntimeMemoryLimit = "CS_RUNTIME_MEMORY_LIMIT",
        /// `CS_RUNTIME_EXCEPTION`. 500.
        RuntimeException = "CS_RUNTIME_EXCEPTION",
        /// `CS_RUNTIME_CAPABILITY_DENIED`. 500.
        RuntimeCapabilityDenied = "CS_RUNTIME_CAPABILITY_DENIED",
        /// `CS_CADENCE_POLL_FAILED`. 500.
        CadencePollFailed = "CS_CADENCE_POLL_FAILED",
        /// `CS_CADENCE_RESPOND_FAILED`. 500.
        CadenceRespondFailed = "CS_CADENCE_RESPOND_FAILED",
        /// `CS_CADENCE_HEARTBEAT_FAILED`. 500.
        CadenceHeartbeatFailed = "CS_CADENCE_HEARTBEAT_FAILED",
        /// `CS_CADENCE_CANCELED`. 500.
        CadenceCanceled = "CS_CADENCE_CANCELED",
        /// `CS_CADENCE_UNAVAILABLE`: a call of a function to the workflow API
        /// of Cadence found it out of reach, or it failed the call. 503.
        CadenceUnavailable = "CS_CADENCE_UNAVAILABLE",
        /// `CS_CADENCE_QUERY_FAILED`: a workflow answered a query with a
        /// failure. 500.
        CadenceQueryFailed = "CS_CADENCE_QUERY_FAILED",
        /// `CS_CADENCE_WORKFLOW_FAILED`: a run closed without a result. 500.
        CadenceWorkflowFailed = "CS_CADENCE_WORKFLOW_FAILED",
        /// `CS_SCHEDULER_STATE_WRITE_FAILED`. 500.
        SchedulerStateWriteFailed = "CS_SCHEDULER_STATE_WRITE_FAILED",
        /// `CS_RUNTIME_UNSUPPORTED`. 400.
        RuntimeUnsupported = "CS_RUNTIME_UNSUPPORTED",
        /// `CS_VALIDATION_UNSUPPORTED_CODEC`. 400.
        ValidationUnsupportedCodec = "CS_VALIDATION_UNSUPPORTED_CODEC",
        /// `CS_RETRY_EXHAUSTED`. 502.
        RetryExhausted = "CS_RETRY_EXHAUSTED",
        /// `CS_IMPORT_NOT_FOUND`. 422.
        ImportNotFound = "CS_IMPORT_NOT_FOUND",
        /// `CS_WORKFLOW_NON_DETERMINISTIC`: see [`Error::Api`](crate::Error::Api)'s
        /// `violations`. 422.
        WorkflowNonDeterministic = "CS_WORKFLOW_NON_DETERMINISTIC",
        /// `CS_SECRET_NOT_FOUND`. 404.
        SecretNotFound = "CS_SECRET_NOT_FOUND",
        /// `CS_SECRET_UNAVAILABLE`. 503.
        SecretUnavailable = "CS_SECRET_UNAVAILABLE",
        /// `CS_EGRESS_DENIED`. 403.
        EgressDenied = "CS_EGRESS_DENIED",
        /// `CS_HTTP_FETCH_FAILED`: a request of a function could not be
        /// completed. 500.
        HttpFetchFailed = "CS_HTTP_FETCH_FAILED",
        /// `CS_INVOKE_FAILED`: a function that another one called with
        /// `cs.invoke` failed. 500.
        InvokeFailed = "CS_INVOKE_FAILED",
        /// `CS_INVOKE_DEPTH_EXCEEDED`: a call of `cs.invoke` would go deeper
        /// than the invoker allows. 500.
        InvokeDepthExceeded = "CS_INVOKE_DEPTH_EXCEEDED",
        /// `CS_SIGNATURE_MISSING`. 400.
        SignatureMissing = "CS_SIGNATURE_MISSING",
        /// `CS_SIGNATURE_INVALID`. 400.
        SignatureInvalid = "CS_SIGNATURE_INVALID",
        /// `CS_SIGNATURE_KEY_NOT_FOUND`. 404.
        SignatureKeyNotFound = "CS_SIGNATURE_KEY_NOT_FOUND",
        /// `CS_NOT_FOUND`: a record the request names does not exist. 404.
        NotFound = "CS_NOT_FOUND",
        /// `CS_INTERNAL`: a failure of the server, or an answer that is not an
        /// error envelope. 500.
        Internal = "CS_INTERNAL",
    }
}

/// Schema `ErrorEnvelope`: the body of every error.
///
/// [`Error::Api`](crate::Error::Api) holds its fields; the type is here for
/// those who read error bodies themselves.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ErrorEnvelope {
    /// The error.
    pub error: ErrorBody,
}

/// Schema `ErrorBody`: an error of the API.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ErrorBody {
    /// The code of the error.
    pub code: ErrorCode,
    /// What went wrong, for people.
    pub message: String,
    /// The request's `X-Request-Id`. Absent when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The fields of the request at fault, for an invalid request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Vec<ErrorDetail>>,
}

/// Schema `ErrorDetail`: what is wrong with one field of a request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct ErrorDetail {
    /// The path of the field in the request, such as `name` or
    /// `config.timeout_ms`.
    pub field: String,
    /// What is wrong with it.
    pub message: String,
}

/// Schema `WorkflowNonDeterministicError`: the error envelope of a publish
/// refused with `CS_WORKFLOW_NON_DETERMINISTIC`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct WorkflowNonDeterministicError {
    /// The error, with its violations.
    pub error: WorkflowNonDeterministicBody,
}

/// The `error` of [`WorkflowNonDeterministicError`]: an [`ErrorBody`] with the
/// call sites that break replay.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct WorkflowNonDeterministicBody {
    /// `CS_WORKFLOW_NON_DETERMINISTIC`.
    pub code: ErrorCode,
    /// What went wrong, for people.
    pub message: String,
    /// The request's `X-Request-Id`.
    pub request_id: String,
    /// The fields of the request at fault, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Vec<ErrorDetail>>,
    /// Each call site that breaks replay.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub violations: Vec<DeterminismViolation>,
}

/// Schema `DeterminismViolation`: a call site that breaks the replay of a
/// workflow.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct DeterminismViolation {
    /// The file of the call.
    pub file: String,
    /// Its line.
    pub line: i64,
    /// Its column.
    pub column: i64,
    /// The banned API, such as `Date.now`.
    pub pattern: String,
    /// Why it breaks replay.
    pub message: String,
}
