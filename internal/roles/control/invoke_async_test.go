package control

import (
	"net/http"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A call that does not wait is answered with where its activation is, and
// the activation is there, queued, before any invoker took it.
func TestAnAsynchronousCallSaysWhereItsActivationIs(t *testing.T) {
	a := newInvokeAPI(t)
	status, header, answer := a.call(map[string]any{"mode": "ASYNC", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{"n": 1}})
	id, _ := answer["activation_id"].(string)
	if status != http.StatusAccepted || id == "" || answer["status"] != "queued" {
		t.Fatalf("%d %v", status, answer)
	}
	if got, want := header.Get("Location"), "/v1/tenants/acme-dev/activations/"+id; got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
	rec, err := a.store.GetActivation(t.Context(), "acme-dev", id)
	if err != nil || rec.Status != domain.ActivationQueued || rec.Function != "pay" || rec.ResolvedVersion != 1 || rec.StartMS == 0 || rec.Trigger.Source["mode"] != domain.InvokeModeAsync {
		t.Fatalf("the activation = %+v, %v", rec, err)
	}
	if len(a.published) != 1 || a.published[0].ActivationID != id || len(a.invoked) != 0 {
		t.Fatalf("%d messages on the queue, %d direct invocations", len(a.published), len(a.invoked))
	}
}

// A mode other than sync or async is refused, and nothing runs or is queued.
func TestAnUnknownModeIsRefused(t *testing.T) {
	a := newInvokeAPI(t)
	a.answer = func(req domain.InvocationRequest) (domain.InvocationResult, error) {
		return domain.InvocationResult{ActivationID: req.ActivationID, Status: "success"}, nil
	}
	for _, mode := range []any{"later", "asynchronous", " async"} {
		status, _, answer := a.call(map[string]any{"mode": mode, "ref": map[string]any{"alias": "prod"}})
		code, _ := answer["error"].(map[string]any)["code"].(string)
		if status != http.StatusBadRequest || code != string(cserrors.CSValidationFailed) {
			t.Errorf("mode %q: %d %v", mode, status, answer)
		}
	}
	if len(a.invoked) != 0 || len(a.published) != 0 {
		t.Fatalf("%d invocations, %d messages on the queue", len(a.invoked), len(a.published))
	}
}
