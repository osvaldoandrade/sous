package runtime

import (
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
