/*
 * cs_host.h: the host ABI of cs-wasm, the WebAssembly runtime of Sous,
 * cs-wasm@1 of the host contract (spec/cs.host.v1.json).
 *
 * A function is a module for wasm32 (wasm32-unknown-unknown, not WASI) that
 * imports only the functions declared here, from the module "env", and
 * exports its memory, cs_alloc and handle; cs_free is optional. The tests of
 * internal/runtime/wasm keep this header in step with the runtime: every
 * import, its type and every constant.
 *
 * Conventions:
 *
 *  - Pointers and lengths are 32 bits. Bytes pass as a pointer and a
 *    length; text is UTF-8 and JSON is UTF-8 text.
 *  - Every import returns a status, but cs_fail and cs_fail_last, which do
 *    not return, and cs_kv_get and cs_http_fetch of the first ABI: CS_OK or
 *    CS_NONE when the call succeeded, a negative CS_ERR_ when it failed.
 *    cs_last_error then answers why, as
 *    {"code": "...", "message": "...", "retryable": false}, with
 *    "functionError" when a function cs_invoke called failed with a code it
 *    chose; cs_fail_last fails the invocation with it.
 *  - A call that answers bytes takes out, a cs_buf it fills in. The host
 *    checks out first: NULL, or a cs_buf beyond the memory, fails the call
 *    with CS_ERR_INVALID_ARG before it does anything. On CS_OK the host has
 *    called cs_alloc for room, copied the bytes there and written where
 *    they are and how many; no bytes are {0, 0}, without a call to cs_alloc.
 *    On any other status out is {0, 0}. The bytes are the module's to free.
 *  - When cs_alloc answers 0, or room beyond the memory, the call fails with
 *    CS_ERR_INVALID_ARG; when cs_alloc traps, the invocation ends.
 *  - handle gets the request, {"event": ..., "ctx": ...} as JSON, and
 *    answers the response packed as (ptr << 32) | len (cs_pack), or 0 for an
 *    empty 200. A JSON object with a numeric statusCode is that HTTP
 *    response; any other JSON value answers 200 with it as JSON; bytes that
 *    are not JSON are the body of a 200.
 *
 * See wiki/Creating-Functions-WebAssembly.md.
 */
#ifndef CS_HOST_H
#define CS_HOST_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__wasm__)
#define CS_IMPORT(name) __attribute__((import_module("env"), import_name(#name)))
#define CS_EXPORT(name) __attribute__((export_name(#name)))
#else
#define CS_IMPORT(name)
#define CS_EXPORT(name)
#endif
#define CS_NORETURN __attribute__((noreturn))

/* Statuses. */
#define CS_OK 0                 /* The call succeeded. */
#define CS_NONE 1               /* It succeeded with nothing to answer: no value, no such secret, a condition that did not hold, a workflow that answered nothing, no failure yet. */
#define CS_ERR_INVALID_ARG (-1) /* An argument the host cannot take: bytes beyond the memory, no room for the result, CS_VALIDATION_FAILED. */
#define CS_ERR_CAP_DENIED (-2)  /* Refused: CS_RUNTIME_CAPABILITY_DENIED or CS_EGRESS_DENIED. */
#define CS_ERR_HOST_FAILURE (-3) /* Anything else: the storage, codeQ or a request failed. */
#define CS_ERR_CANCELED (-4)    /* The workflow asked to cancel the Cadence activity: CS_CADENCE_CANCELED, from cs_cadence_heartbeat alone. */

/* Levels of cs_log_write; any other level is info. */
#define CS_LOG_INFO 0
#define CS_LOG_WARN 1
#define CS_LOG_ERROR 2

/* Conditions of cs_kv_set_if. */
#define CS_KV_IF_ABSENT 0 /* Write where the key has no value. */
#define CS_KV_IF_EQUALS 1 /* Write where the key holds the expected value, compared as JSON. */

/* Bytes the host answers: where they are in the memory of the module, and how many. */
typedef struct cs_buf {
	uint32_t ptr;
	uint32_t len;
} cs_buf;

#ifndef __cplusplus
_Static_assert(sizeof(cs_buf) == 8, "a cs_buf is two little-endian u32");
#endif

/* The bytes of buf. */
static inline uint8_t *cs_buf_ptr(cs_buf buf) { return (uint8_t *)(uintptr_t)buf.ptr; }

/* (ptr << 32) | len, as handle answers. */
static inline uint64_t cs_pack(const void *ptr, uint32_t len) { return ((uint64_t)(uint32_t)(uintptr_t)ptr << 32) | len; }

/* The pointer and the length of a packed answer. */
static inline uint8_t *cs_packed_ptr(uint64_t packed) { return (uint8_t *)(uintptr_t)(uint32_t)(packed >> 32); }
static inline uint32_t cs_packed_len(uint64_t packed) { return (uint32_t)packed; }

/* Log: writes the line "[level] message" of the activation, with the secrets of the version replaced by [redacted]. */
CS_IMPORT(cs_log_write) int32_t cs_log_write(int32_t level, const uint8_t *msg, uint32_t msg_len);

/* Keys: the key-value store of the tenant, under capabilities.kv of the manifest. Values are bytes, JSON by convention. */
/* The value of key in out, or CS_NONE when it has none. Op get. */
CS_IMPORT(cs_kv_get2) int32_t cs_kv_get2(const uint8_t *key, uint32_t key_len, cs_buf *out);
/* Stores value under key, for ttl_seconds when positive. Op set. */
CS_IMPORT(cs_kv_set) int32_t cs_kv_set(const uint8_t *key, uint32_t key_len, const uint8_t *value, uint32_t value_len, int32_t ttl_seconds);
/* Removes key. Op del. */
CS_IMPORT(cs_kv_del) int32_t cs_kv_del(const uint8_t *key, uint32_t key_len);
/* Adds by to the integer under key, 0 when it has none, atomically, and writes the sum at sum. Op incr. */
CS_IMPORT(cs_kv_incr) int32_t cs_kv_incr(const uint8_t *key, uint32_t key_len, int64_t by, int32_t ttl_seconds, int64_t *sum);
/* Stores value under key where condition holds, atomically: CS_OK when it wrote, CS_NONE when not. Op setIf. */
CS_IMPORT(cs_kv_set_if) int32_t cs_kv_set_if(const uint8_t *key, uint32_t key_len, const uint8_t *value, uint32_t value_len, int32_t condition, const uint8_t *expected, uint32_t expected_len, int32_t ttl_seconds);

/* codeQ: publishes payload, JSON or text, on a topic of capabilities.codeq.publishTopics. */
CS_IMPORT(cs_codeq_publish) int32_t cs_codeq_publish(const uint8_t *topic, uint32_t topic_len, const uint8_t *payload, uint32_t payload_len);

/* HTTP: takes {url, method, headers, body, isBase64Encoded, timeoutMs} as JSON and answers {status, headers, body, isBase64Encoded} in out. */
CS_IMPORT(cs_http_fetch2) int32_t cs_http_fetch2(const uint8_t *request, uint32_t request_len, cs_buf *out);

/* Secrets of the version: the value of name in out, or CS_NONE for a name it does not have; the names as a JSON array. */
CS_IMPORT(cs_env_get) int32_t cs_env_get(const uint8_t *name, uint32_t name_len, cs_buf *out);
CS_IMPORT(cs_env_list) int32_t cs_env_list(cs_buf *out);

/* Errors: the last failure of a host call as JSON {code, message, retryable, functionError} in out, or CS_NONE.
 * functionError, only for a function cs_invoke called that failed with a code it chose, is that failure as cs_fail takes it. */
CS_IMPORT(cs_last_error) int32_t cs_last_error(cs_buf *out);
/* Fails the invocation with {"code", "message", "retryable"} as JSON, a failure of the function's own. It does not return. */
CS_IMPORT(cs_fail) CS_NORETURN void cs_fail(const uint8_t *failure, uint32_t failure_len);
/* Fails the invocation with the last failure of a host call, the one cs_last_error answers, as an error the function did
 * not handle: as a cs-js function fails that lets the error of a host call through. It does not return. */
CS_IMPORT(cs_fail_last) CS_NORETURN void cs_fail_last(void);

/* Functions: calls a function of capabilities.invoke with {ref, event, timeoutMs} as JSON and answers in out
 * {activationId, statusCode, headers, body, isBase64Encoded}, an HTTP response the module may answer as its own.
 * A called function that failed is CS_ERR_HOST_FAILURE, CS_INVOKE_FAILED in cs_last_error. */
CS_IMPORT(cs_invoke) int32_t cs_invoke(const uint8_t *request, uint32_t request_len, cs_buf *out);

/* Cadence: records details, any JSON value, or no bytes for none, as the progress of the activity the invocation runs.
 * A long activity calls it more often than its heartbeat timeout; the invoker bounds how many heartbeats of an activity
 * go to Cadence a second, and a call that comes sooner returns at once. The statuses:
 *   CS_OK                recorded, and the workflow has not asked to cancel the activity;
 *   CS_ERR_CANCELED      the workflow asked to cancel it (CS_CADENCE_CANCELED), and every later call says so: clean up
 *                        and end with cs_fail_last, which ends the invocation as canceled, as a cs-js function ends that
 *                        does not catch the error of its heartbeat; a module that answers completes the activity;
 *   CS_ERR_CAP_DENIED    the invocation is no Cadence activity (CS_RUNTIME_CAPABILITY_DENIED);
 *   CS_ERR_INVALID_ARG   the details are beyond the memory or are not JSON (CS_VALIDATION_FAILED);
 *   CS_ERR_HOST_FAILURE  Cadence could not be told (CS_CADENCE_HEARTBEAT_FAILED); calling again may succeed. */
CS_IMPORT(cs_cadence_heartbeat) int32_t cs_cadence_heartbeat(const uint8_t *details, uint32_t details_len);

/* Cadence workflows: the workflow API, on a domain of capabilities.cadence.domains that is still the tenant's. Each takes the
 * request of its call as JSON, the members the host contract gives the call (domain, workflowId, runId, ...), and those
 * that answer bytes take out. The statuses: CS_OK; CS_ERR_INVALID_ARG for a request beyond the memory, that is not
 * JSON of the members of the call, or misses one it needs (CS_VALIDATION_FAILED); CS_ERR_CAP_DENIED for a domain the
 * manifest does not list, or no longer the tenant's (CS_RUNTIME_CAPABILITY_DENIED); CS_ERR_HOST_FAILURE when Cadence
 * refused or failed the call: CS_ALREADY_EXISTS, CS_NOT_FOUND, CS_CADENCE_QUERY_FAILED, CS_CADENCE_WORKFLOW_FAILED,
 * CS_RUNTIME_TIMEOUT or CS_CADENCE_UNAVAILABLE, which cs_last_error tells apart. */
/* Starts a run: {domain, workflowId, workflowType, taskList, input, executionStartToCloseTimeoutSeconds, ...}, with
 * searchAttributes, an object of the search attributes of the run, among the members it may have; answers
 * {workflowId, runId} in out. */
CS_IMPORT(cs_cadence_start_workflow) int32_t cs_cadence_start_workflow(const uint8_t *request, uint32_t request_len, cs_buf *out);
/* Sends a signal: {domain, workflowId, runId, signalName, input}. */
CS_IMPORT(cs_cadence_signal_workflow) int32_t cs_cadence_signal_workflow(const uint8_t *request, uint32_t request_len);
/* Sends a signal to the open run of workflowId, starting one first when it has none: the members of a start, signalName
 * and signalInput; answers {workflowId, runId} in out. */
CS_IMPORT(cs_cadence_signal_with_start_workflow) int32_t cs_cadence_signal_with_start_workflow(const uint8_t *request, uint32_t request_len, cs_buf *out);
/* Asks a query: {domain, workflowId, runId, queryType, args}; answers what the workflow answered in out, or CS_NONE. */
CS_IMPORT(cs_cadence_query_workflow) int32_t cs_cadence_query_workflow(const uint8_t *request, uint32_t request_len, cs_buf *out);
/* Asks a run to cancel itself: {domain, workflowId, runId, cause}; asking twice is no failure. */
CS_IMPORT(cs_cadence_cancel_workflow) int32_t cs_cadence_cancel_workflow(const uint8_t *request, uint32_t request_len);
/* Ends a run at once: {domain, workflowId, runId, reason, details}. */
CS_IMPORT(cs_cadence_terminate_workflow) int32_t cs_cadence_terminate_workflow(const uint8_t *request, uint32_t request_len);
/* Describes a run: {domain, workflowId, runId}; answers {workflowId, runId, workflowType, taskList, status, closeStatus,
 * startTimeMs, closeTimeMs, memo, searchAttributes} in out. */
CS_IMPORT(cs_cadence_describe_workflow) int32_t cs_cadence_describe_workflow(const uint8_t *request, uint32_t request_len, cs_buf *out);
/* Waits until a run closes: {domain, workflowId, runId, timeoutMs}; answers what it completed with in out, or CS_NONE. */
CS_IMPORT(cs_cadence_workflow_result) int32_t cs_cadence_workflow_result(const uint8_t *request, uint32_t request_len, cs_buf *out);

/* The first ABI, for the modules built against it: the answer packed as (ptr << 32) | len, 0 for nothing or a failure. */
CS_IMPORT(cs_kv_get) uint64_t cs_kv_get(const uint8_t *key, uint32_t key_len);
CS_IMPORT(cs_http_fetch) uint64_t cs_http_fetch(const uint8_t *request, uint32_t request_len);

/* Exports the module provides. */
/* Room for size bytes, which the host fills; 0 when there is none. Required. */
CS_EXPORT(cs_alloc) uint8_t *cs_alloc(uint32_t size);
/* Frees what handle answered, once the host read it. Optional. */
CS_EXPORT(cs_free) void cs_free(uint8_t *ptr, uint32_t size);
/* The function: the request in, the response packed out. Required. */
CS_EXPORT(handle) uint64_t handle(const uint8_t *request, uint32_t request_len);

#ifdef __cplusplus
}
#endif

#endif /* CS_HOST_H */
