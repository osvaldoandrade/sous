package runtime

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The request document is the one every runtime handed its functions before
// it was built in one place, byte for byte; the retry policy of the trigger
// stays out of it.
func TestEncodeRequestKeepsTheDocumentOfEveryRuntime(t *testing.T) {
	request := domain.InvocationRequest{
		ActivationID: "act-1", RequestID: "req-1", Tenant: "acme", Namespace: "default",
		Ref:        domain.Ref{Function: "fn", Alias: "live", Version: 3},
		Trigger:    domain.Trigger{Type: "schedule", Source: map[string]any{"tick": "t1", "retry_policy": map[string]any{"max": 3}}},
		Principal:  domain.Principal{Sub: "user:1", Roles: []string{"role:app"}},
		Event:      map[string]any{"n": 3},
		DeadlineMS: 1700000000000,
	}
	raw, err := EncodeRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"ctx":{"activation_id":"act-1","deadline_ms":1700000000000,"function":"fn","namespace":"default",` +
		`"principal":{"roles":["role:app"],"sub":"user:1"},"ref":{"alias":"live","version":3},"tenant":"acme",` +
		`"trigger":{"source":{"tick":"t1"},"type":"schedule"}},"event":{"n":3}}`
	if string(raw) != want {
		t.Fatalf("request document =\n%s\nwant\n%s", raw, want)
	}
}
