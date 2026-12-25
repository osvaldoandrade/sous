//go:build unix

package worker

import (
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// kvOps are the ops of the manifest that the calls on keys need.
func kvOps() map[string]string {
	return map[string]string{
		opKVGet: domain.KVOpGet, opKVSet: domain.KVOpSet, opKVDel: domain.KVOpDel,
		opKVIncr: domain.KVOpIncr, opKVSetIf: domain.KVOpSetIf,
	}
}

// allowed checks call, from the process that runs job, against the
// capabilities of the function's manifest, with the checks runtime.Host
// applies in the process: the op and the prefix of a key, the topic of a
// message, the function a call names, that only a Cadence activity sends
// heartbeats, and the Cadence domain a call of the workflow API names. A
// process whose host did not check a call gets no more than the manifest
// grants, and is refused as the host would refuse it. That the domain is
// still the tenant's is checked where the call is made (Config.Workflows).
func allowed(job Job, call callMessage) error {
	caps := job.Capabilities
	if op, onKeys := kvOps()[call.Op]; onKeys {
		return runtime.KVCheck(caps.KV)(op, call.Key)
	}
	if name, onWorkflows := workflowOps()[call.Op]; onWorkflows {
		return runtime.CadenceDomainCheck(caps.Cadence)(name, workflowDomain(call.Workflow))
	}
	switch call.Op {
	case opCodeQPublish:
		return runtime.PublishCheck(caps.CodeQ.PublishTopics)(call.Topic)
	case opInvoke:
		if call.Call == nil {
			return nil // invoke refuses a call that names no function
		}
		return runtime.InvokeCheck(caps.Invoke, job.Request.Namespace)(call.Call.Namespace, call.Call.Ref.Function)
	case opCadenceHeartbeat:
		return runtime.HeartbeatCheck(job.Request)
	default:
		return nil
	}
}
