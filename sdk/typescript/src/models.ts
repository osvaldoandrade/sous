// The types of the v1 API under the names of its schemas. They come from
// src/generated/openapi.ts, which `npm run generate` writes from
// api/openapi/openapi.yaml.
import type { components, operations } from "./generated/openapi.js";

type Schemas = components["schemas"];

export type ErrorEnvelope = Schemas["ErrorEnvelope"];
export type ErrorBody = Schemas["ErrorBody"];
export type ErrorDetail = Schemas["ErrorDetail"];
export type ErrorCode = Schemas["ErrorCode"];
export type DeterminismViolation = Schemas["DeterminismViolation"];

export type HealthStatus = Schemas["HealthStatus"];
export type ReadyStatus = Schemas["ReadyStatus"];
export type Info = Schemas["Info"];
export type InfoLimits = Schemas["InfoLimits"];
export type InfoFeatures = Schemas["InfoFeatures"];
export type LoginInfo = Schemas["LoginInfo"];
export type Whoami = Schemas["Whoami"];

export type Namespace = Schemas["Namespace"];
export type CreateFunctionRequest = Schemas["CreateFunctionRequest"];
/** The record of a function, schema `Function`, named so as not to hide the global `Function`. */
export type FunctionRecord = Schemas["Function"];
export type FunctionDetail = Schemas["FunctionDetail"];
export type UploadDraftRequest = Schemas["UploadDraftRequest"];
export type DraftUploaded = Schemas["DraftUploaded"];

export type PublishVersionRequest = Schemas["PublishVersionRequest"];
export type VersionConfig = Schemas["VersionConfig"];
export type VersionAuthz = Schemas["VersionAuthz"];
export type Version = Schemas["Version"];
export type BundleSignature = Schemas["BundleSignature"];
export type VersionPublished = Schemas["VersionPublished"];
export type SetAliasRequest = Schemas["SetAliasRequest"];
export type Alias = Schemas["Alias"];

export type InvokeAPIRequest = Schemas["InvokeAPIRequest"];
export type InvokeResult = Schemas["InvokeResult"];
export type InvokeQueued = Schemas["InvokeQueued"];
export type FunctionResponse = Schemas["FunctionResponse"];
export type InvocationError = Schemas["InvocationError"];

export type Activation = Schemas["Activation"];
export type FunctionRef = Schemas["FunctionRef"];
export type Trigger = Schemas["Trigger"];
export type SamplingPolicy = Schemas["SamplingPolicy"];
export type ActivationLogs = Schemas["ActivationLogs"];
export type LogEntry = Schemas["LogEntry"];
export type LogTrailer = Schemas["LogTrailer"];
export type ActivationTree = Schemas["ActivationTree"];
export type ActivationTreeNode = Schemas["ActivationTreeNode"];

export type ScheduleRef = Schemas["ScheduleRef"];
export type CreateScheduleRequest = Schemas["CreateScheduleRequest"];
export type UpdateScheduleRequest = Schemas["UpdateScheduleRequest"];
export type Schedule = Schemas["Schedule"];

export type WorkerBindingRef = Schemas["WorkerBindingRef"];
export type CreateWorkerBindingRequest = Schemas["CreateWorkerBindingRequest"];
export type WorkerBinding = Schemas["WorkerBinding"];

export type CreateSubscriptionRequest = Schemas["CreateSubscriptionRequest"];
export type UpdateSubscriptionRequest = Schemas["UpdateSubscriptionRequest"];
export type Subscription = Schemas["Subscription"];

export type EgressPolicy = Schemas["EgressPolicy"];
export type AppliedEgressPolicy = Schemas["AppliedEgressPolicy"];
/** The body of a put of the egress policy. */
export type PutEgressPolicyRequest = operations["putEgressPolicy"]["requestBody"]["content"]["application/json"];

export type AuditEvent = Schemas["AuditEvent"];
export type SigningKey = Schemas["SigningKey"];
export type RotatedSigningKey = Schemas["RotatedSigningKey"];

/**
 * A page of a list, `api.List[T]`: every list route pages with
 * `?limit=&cursor=`, and `next_cursor` is empty after the last page.
 */
export interface List<T> {
  items: T[];
  next_cursor: string;
}
