package runtime

import (
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// KVCheck returns the check every runtime applies to a cs.kv call against
// the manifest: the operation must be one it lists, and the key must start
// with one of its prefixes. A refusal is a capability denial.
func KVCheck(caps domain.ManifestKVCaps) func(op, key string) error {
	ops := make(map[string]struct{}, len(caps.Ops))
	for _, op := range caps.Ops {
		ops[op] = struct{}{}
	}
	prefixes := append([]string(nil), caps.Prefixes...)
	return func(op, key string) error {
		if _, ok := ops[op]; !ok {
			return cserrors.New(cserrors.CSRuntimeCapDenied, "kv op not allowed")
		}
		for _, p := range prefixes {
			if strings.HasPrefix(key, p) {
				return nil
			}
		}
		return cserrors.New(cserrors.CSRuntimeCapDenied, "kv prefix not allowed")
	}
}

// TopicAllowed reports whether a manifest that lists allowed lets a function
// publish on topic: one of them is topic, or ends in "*" and the rest of it
// starts topic. The platform's own topics are refused before this check (see
// IsReservedTopic), so that no wildcard opens them.
func TopicAllowed(allowed []string, topic string) bool {
	for _, allow := range allowed {
		if prefix, wildcard := strings.CutSuffix(allow, "*"); wildcard {
			if strings.HasPrefix(topic, prefix) {
				return true
			}
			continue
		}
		if topic == allow {
			return true
		}
	}
	return false
}

// PublishCheck returns the check every runtime applies to the topic of a
// cs.codeq.publish call against the manifest's topics: the platform's own
// topics are refused before the list is read, so that no wildcard opens
// them, and then the topic must be one the list allows. A refusal is a
// capability denial.
func PublishCheck(topics []string) func(topic string) error {
	allowed := append([]string(nil), topics...)
	return func(topic string) error {
		if IsReservedTopic(topic) {
			return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")
		}
		if !TopicAllowed(allowed, topic) {
			return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic not allowed")
		}
		return nil
	}
}

// InvokeCheck returns the check every runtime applies to the function a
// cs.invoke call names, in namespace, against the manifest's
// capabilities.invoke, for a caller in callerNamespace. A refusal is a
// capability denial.
func InvokeCheck(caps *domain.ManifestInvokeCaps, callerNamespace string) func(namespace, function string) error {
	return func(namespace, function string) error {
		if !caps.Allows(callerNamespace, namespace, function) {
			return cserrors.New(cserrors.CSRuntimeCapDenied,
				fmt.Sprintf("cs.invoke: %s/%s is not one of the functions of capabilities.invoke", namespace, function))
		}
		return nil
	}
}

// CadenceDomainCheck returns the check every runtime applies to the domain of
// a call of the workflow API of Cadence (cs.cadence.startWorkflow and the
// calls beside it), named call, against the manifest's
// capabilities.cadence.domains. A refusal is a capability denial. Whether
// the domain is still one of the tenant's is for whoever serves the call to
// check (CadenceWorkflows).
func CadenceDomainCheck(caps *domain.ManifestCadenceCaps) func(call, cadenceDomain string) error {
	return func(call, cadenceDomain string) error {
		if !caps.Allows(cadenceDomain) {
			return cserrors.New(cserrors.CSRuntimeCapDenied,
				fmt.Sprintf("%s: the Cadence domain %q is not one of capabilities.cadence.domains", call, cadenceDomain))
		}
		return nil
	}
}

// HeartbeatCheck is the check every runtime applies to a heartbeat of the
// invocation req: only a Cadence activity sends one, by the token of its
// task. A local activity of a workflow has no task and so no token: its
// heartbeats are allowed, and record nothing (Host.Heartbeat).
func HeartbeatCheck(req domain.InvocationRequest) error {
	if req.Trigger.Type != "cadence" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "cadence heartbeat only for cadence trigger")
	}
	if len(req.CadenceTaskToken) == 0 && !req.LocalActivity() {
		return cserrors.New(cserrors.CSCadenceHBFailed, "cadence heartbeat: the invocation has no task token")
	}
	return nil
}
