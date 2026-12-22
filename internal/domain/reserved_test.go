package domain

import (
	"strings"
	"testing"
)

func TestManifestRejectsReservedPublishTopics(t *testing.T) {
	const tmpl = `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":3000,"memoryMb":64,"maxConcurrency":1},
 "capabilities":{"kv":{"prefixes":[],"ops":[]},"codeq":{"publishTopics":[TOPICS]},"http":{"allowHosts":[],"timeoutMs":1000}}}`

	for _, topic := range []string{"cs.invoke", "cs.results", "cs.dlq.invoke", "cs.*"} {
		raw := strings.Replace(tmpl, "TOPICS", `"`+topic+`"`, 1)
		if _, err := ParseManifest([]byte(raw)); err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("topic %q must be rejected as reserved, got %v", topic, err)
		}
	}
	for _, topic := range []string{"jobs.*", "consumer.created", "csx.events"} {
		raw := strings.Replace(tmpl, "TOPICS", `"`+topic+`"`, 1)
		if _, err := ParseManifest([]byte(raw)); err != nil {
			t.Fatalf("topic %q must be accepted, got %v", topic, err)
		}
	}
}
