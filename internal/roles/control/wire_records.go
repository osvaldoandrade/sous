package control

import (
	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/activations"
	appegress "github.com/osvaldoandrade/sous/internal/app/egress"
	appsigning "github.com/osvaldoandrade/sous/internal/app/signing"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// activationOf is the wire form of an activation.
func activationOf(a domain.Activation) api.Activation {
	return api.Activation{
		ActivationID: a.ActivationID, Tenant: a.Tenant, Namespace: a.Namespace, Function: a.Function,
		Ref: refOf(a.Ref), Trigger: triggerOf(a.Trigger), Status: a.Status,
		StartMS: a.StartMS, EndMS: a.EndMS, DurationMS: a.DurationMS, ResultTruncated: a.ResultTruncated,
		Error: invocationErrorOf(a.Error), Result: functionResponseOf(a.Result),
		RequestID: a.RequestID, ResolvedVersion: a.ResolvedVersion,
		ParentActivationID: a.ParentActivationID, RootActivationID: a.RootActivationID, SamplingDecision: a.SamplingDecision,
	}
}

// triggerOf is the wire form of what started an activation.
func triggerOf(t domain.Trigger) api.Trigger {
	return api.Trigger{Type: t.Type, Source: t.Source, Sampling: samplingOf(t.Sampling)}
}

// samplingOf is the wire form of a sampling policy, nil for none.
func samplingOf(s *domain.SamplingPolicy) *api.SamplingPolicy {
	if s == nil {
		return nil
	}
	return &api.SamplingPolicy{
		Mode: s.Mode, HeadPerMinute: s.HeadPerMinute, TailOnError: s.TailOnError,
		TailOnSlowMs: s.TailOnSlowMs, Probability: s.Probability,
	}
}

// samplingToDomain is the sampling policy a request asks for, nil for none.
func samplingToDomain(s *api.SamplingPolicy) *domain.SamplingPolicy {
	if s == nil {
		return nil
	}
	return &domain.SamplingPolicy{
		Mode: s.Mode, HeadPerMinute: s.HeadPerMinute, TailOnError: s.TailOnError,
		TailOnSlowMs: s.TailOnSlowMs, Probability: s.Probability,
	}
}

// activationLogsOf is the JSON answer of a page of a log. Cursor, the
// legacy name that existing CLIs read, always holds the offset after the
// page; NextCursor, the documented one, is empty after the last page.
func activationLogsOf(page activations.Logs) api.ActivationLogs {
	out := api.ActivationLogs{Chunks: page.Lines, Cursor: encodeCursor(page.Next), Truncated: page.Truncated}
	if page.More {
		out.NextCursor = encodeCursor(page.Next)
	}
	return out
}

// activationTreeOf is the answer of a read of the tree of activationID.
func activationTreeOf(activationID string, tree activations.Tree) api.ActivationTree {
	return api.ActivationTree{
		ActivationID: activationID,
		MaxDepth:     activationTreeMaxDepth,
		MaxNodes:     activationTreeMaxNodes,
		Tree:         treeNodeOf(tree.Root),
		Truncated:    tree.Truncated,
	}
}

// treeNodeOf is the wire form of a node and its children.
func treeNodeOf(n *activations.Node) *api.ActivationTreeNode {
	out := &api.ActivationTreeNode{
		ActivationID:       n.ActivationID,
		ParentActivationID: n.ParentActivationID,
		RootActivationID:   n.RootActivationID,
		Function:           n.Function,
		Version:            n.Version,
		TriggerType:        n.TriggerType,
		Status:             n.Status,
		StartMS:            n.StartMS,
		DurationMS:         n.DurationMS,
	}
	for _, child := range n.Children {
		out.Children = append(out.Children, treeNodeOf(child))
	}
	return out
}

// scheduleOf is the wire form of a schedule.
func scheduleOf(s domain.Schedule) api.Schedule {
	return api.Schedule{
		Tenant: s.Tenant, Namespace: s.Namespace, Name: s.Name,
		EverySeconds: s.EverySeconds, OverlapPolicy: s.OverlapPolicy, Ref: refOf(s.Ref), Payload: s.Payload,
		Enabled: s.Enabled, CreatedAtMS: s.CreatedAtMS, Kind: s.Kind, Cron: s.Cron, TZ: s.TZ, JitterMs: s.JitterMs,
	}
}

// workerBindingOf is the wire form of a worker binding.
func workerBindingOf(b domain.WorkerBinding) api.WorkerBinding {
	return api.WorkerBinding{
		Tenant: b.Tenant, Namespace: b.Namespace, Name: b.Name,
		Domain: b.Domain, Tasklist: b.Tasklist, WorkerID: b.WorkerID,
		ActivityMap: mapValues(b.ActivityMap, refOf),
		Pollers:     api.WorkerPollers{Activity: b.Pollers.Activity},
		Limits:      api.WorkerLimits{MaxInflightTasks: b.Limits.MaxInflightTasks},
		Enabled:     b.Enabled, InputCodec: b.InputCodec, OutputCodec: b.OutputCodec, Kind: b.Kind,
	}
}

// refsToDomain is the activity map a request names.
func refsToDomain(refs map[string]api.FunctionRef) map[string]domain.Ref {
	return mapValues(refs, refToDomain)
}

// subscriptionOf is the wire form of a subscription. It is the stored record
// but for the name of the function it runs, ref on the wire and
// function_ref in the record.
func subscriptionOf(s domain.Subscription) api.Subscription {
	return api.Subscription{
		Tenant: s.Tenant, Namespace: s.Namespace, Name: s.Name, Topic: s.Topic, Filter: s.Filter,
		Ref: refOf(s.Ref), Mode: s.Mode, MaxConcurrency: s.MaxConcurrency,
		CreatedAtMS: s.CreatedAtMS, DeletedAtMS: s.DeletedAtMS, Enabled: s.Enabled,
	}
}

// appliedEgressOf is the answer of the egress routes.
func appliedEgressOf(a appegress.Applied) api.AppliedEgressPolicy {
	p := a.Policy
	return api.AppliedEgressPolicy{
		EgressPolicy: api.EgressPolicy{
			AllowedHosts: p.AllowedHosts, AllowedCIDRs: p.AllowedCIDRs, DeniedHosts: p.DeniedHosts,
			DefaultDeny: p.DefaultDeny, UpdatedAtMS: p.UpdatedAtMS,
		},
		Configured: a.Configured,
	}
}

// egressPolicyToDomain is the policy a PUT asks for.
func egressPolicyToDomain(p api.EgressPolicy) domain.EgressPolicy {
	return domain.EgressPolicy{
		AllowedHosts: p.AllowedHosts, AllowedCIDRs: p.AllowedCIDRs, DeniedHosts: p.DeniedHosts,
		DefaultDeny: p.DefaultDeny, UpdatedAtMS: p.UpdatedAtMS,
	}
}

// auditEventOf is the wire form of an audit event.
func auditEventOf(e domain.AuditEvent) api.AuditEvent {
	return api.AuditEvent{
		SchemaVersion: e.SchemaVersion, EventID: e.EventID, Timestamp: e.Timestamp, Tenant: e.Tenant,
		Actor: e.Actor, Action: e.Action, Resource: e.Resource, Outcome: string(e.Outcome),
		RequestID: e.RequestID, Detail: e.Detail,
	}
}

// signingKeyOf is the wire form of the public half of a signing key.
func signingKeyOf(k domain.SigningKey) api.SigningKey {
	return api.SigningKey{KID: k.KID, Algorithm: k.Algorithm, PublicKey: k.PublicKey, CreatedAtMS: k.CreatedAtMS, RevokedAtMS: k.RevokedAtMS}
}

// rotatedSigningKeyOf is the answer of a rotation: the only place the
// private key is ever returned.
func rotatedSigningKeyOf(r appsigning.Rotated) api.RotatedSigningKey {
	return api.RotatedSigningKey{
		KID: r.Key.KID, Algorithm: r.Key.Algorithm, PublicKey: r.Key.PublicKey,
		PrivateKey: r.PrivateKey, CreatedAtMS: r.Key.CreatedAtMS,
	}
}

// mapValues maps each value of m, and keeps a nil map nil.
func mapValues[K comparable, T, U any](m map[K]T, f func(T) U) map[K]U {
	if m == nil {
		return nil
	}
	out := make(map[K]U, len(m))
	for k, v := range m {
		out[k] = f(v)
	}
	return out
}
