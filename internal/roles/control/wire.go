package control

// The mapping between the records of the server and the public types of
// package api, which are the wire format of the control plane. The domain
// stays internal: a handler hands its use case domain values and answers
// with api values. A slice or map that is nil stays nil, so that the JSON of
// an answer, null or absent, is the one the record would have.

import (
	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/app/publish"
	"github.com/osvaldoandrade/sous/internal/cadence/determinism"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// functionOf is the wire form of a function.
func functionOf(f domain.Function) api.Function {
	return api.Function{
		Tenant: f.Tenant, Namespace: f.Namespace, Name: f.Name,
		Runtime: f.Runtime, Entry: f.Entry, Handler: f.Handler,
		CreatedAtMS: f.CreatedAtMS, DeletedAtMS: f.DeletedAtMS,
	}
}

// functionDetailOf is the answer of a read of a function.
func functionDetailOf(v functions.View) api.FunctionDetail {
	out := api.FunctionDetail{Aliases: aliasesOf(v.Aliases), Function: functionOf(v.Function)}
	if v.LatestVersion != nil {
		latest := versionOf(*v.LatestVersion)
		out.LatestVersion = &latest
	}
	return out
}

// draftUploadedOf is the answer of a draft upload.
func draftUploadedOf(r functions.DraftReceipt) api.DraftUploaded {
	return api.DraftUploaded{DraftID: r.DraftID, ExpiresAtMS: r.ExpiresAtMS, SHA256: r.SHA256, SizeBytes: r.SizeBytes}
}

// versionPublishedOf is the answer of a publish.
func versionPublishedOf(r publish.Result) api.VersionPublished {
	return api.VersionPublished{PublishedAtMS: r.PublishedAtMS, SHA256: r.SHA256, Version: r.Version}
}

// versionOf is the wire form of a version.
func versionOf(v domain.Version) api.Version {
	out := api.Version{Version: v.Version, SHA256: v.SHA256, Config: versionConfigOf(v.Config), PublishedAtMS: v.PublishedAtMS}
	if s := v.Signature; s != nil {
		out.Signature = &api.BundleSignature{KID: s.KID, Algorithm: s.Algorithm, Sig: s.Sig, SignedAt: s.SignedAt}
	}
	return out
}

// versionConfigOf is the wire form of the configuration of a version.
func versionConfigOf(c domain.VersionConfig) api.VersionConfig {
	return api.VersionConfig{
		TimeoutMS: c.TimeoutMS, MemoryMB: c.MemoryMB, MaxConcurrency: c.MaxConcurrency,
		Env: c.Env, Capabilities: c.Capabilities, Secrets: c.Secrets, Durability: c.Durability, Logs: c.Logs,
		Sampling: samplingOf(c.Sampling),
		Authz: api.VersionAuthz{
			InvokeHTTPRoles:     c.Authz.InvokeHTTPRoles,
			InvokeScheduleRoles: c.Authz.InvokeScheduleRoles,
			InvokeCadenceRoles:  c.Authz.InvokeCadenceRoles,
		},
	}
}

// versionConfigToDomain is the configuration a publish request asks for.
func versionConfigToDomain(c api.VersionConfig) domain.VersionConfig {
	return domain.VersionConfig{
		TimeoutMS: c.TimeoutMS, MemoryMB: c.MemoryMB, MaxConcurrency: c.MaxConcurrency,
		Env: c.Env, Capabilities: c.Capabilities, Secrets: c.Secrets, Durability: c.Durability, Logs: c.Logs,
		Sampling: samplingToDomain(c.Sampling),
		Authz: domain.VersionAuthz{
			InvokeHTTPRoles:     c.Authz.InvokeHTTPRoles,
			InvokeScheduleRoles: c.Authz.InvokeScheduleRoles,
			InvokeCadenceRoles:  c.Authz.InvokeCadenceRoles,
		},
	}
}

// aliasOf is the wire form of an alias.
func aliasOf(a domain.Alias) api.Alias {
	return api.Alias{Alias: a.Alias, Version: a.Version, UpdatedAtMS: a.UpdatedAtMS}
}

// aliasesOf is the wire form of a list of aliases.
func aliasesOf(list []domain.Alias) []api.Alias {
	return mapSlice(list, aliasOf)
}

// refOf is the wire form of a reference to a version.
func refOf(r domain.Ref) api.FunctionRef {
	return api.FunctionRef{Function: r.Function, Alias: r.Alias, Version: r.Version}
}

// refToDomain is the reference a request names.
func refToDomain(r api.FunctionRef) domain.Ref {
	return domain.Ref{Function: r.Function, Alias: r.Alias, Version: r.Version}
}

// invokeResultOf is the answer of an invocation that ran now.
func invokeResultOf(r domain.InvocationResult) api.InvokeResult {
	return api.InvokeResult{
		ActivationID: r.ActivationID, DurationMS: r.DurationMS,
		Error: invocationErrorOf(r.Error), Result: functionResponseOf(r.Result), Status: r.Status,
	}
}

// functionResponseOf is the wire form of what a function returned.
func functionResponseOf(r *domain.FunctionResponse) *api.FunctionResponse {
	if r == nil {
		return nil
	}
	return &api.FunctionResponse{StatusCode: r.StatusCode, Headers: r.Headers, Body: r.Body, IsBase64Encoded: r.IsBase64Encoded}
}

// invocationErrorOf is the wire form of why a function failed.
func invocationErrorOf(e *domain.InvocationError) *api.InvocationError {
	if e == nil {
		return nil
	}
	return &api.InvocationError{Type: e.Type, Message: e.Message, Stack: e.Stack, Code: e.Code, Retryable: e.Retryable}
}

// nonDeterministicOf is the error answer of a workflow refused at publish.
func nonDeterministicOf(err *publish.NonDeterministicError, code api.ErrorCode, reqID string) api.WorkflowNonDeterministicError {
	return api.WorkflowNonDeterministicError{Error: api.WorkflowNonDeterministicBody{
		Code: code, Message: err.Error(), RequestID: reqID,
		Violations: mapSlice(err.Violations, func(v determinism.Violation) api.DeterminismViolation {
			return api.DeterminismViolation{File: v.File, Line: v.Line, Column: v.Column, Pattern: v.Pattern, Message: v.Message}
		}),
	}}
}

// mapSlice maps each element of list, and keeps a nil list nil.
func mapSlice[T, U any](list []T, f func(T) U) []U {
	if list == nil {
		return nil
	}
	out := make([]U, len(list))
	for i, v := range list {
		out[i] = f(v)
	}
	return out
}
