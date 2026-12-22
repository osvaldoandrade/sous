//go:build unix

package worker

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// kvBundle is a cs-js function that may use every operation on keys under
// app:.
func kvBundle(t *testing.T, source string) []byte {
	t.Helper()
	manifest := manifestFor(domain.RuntimeCSJS, 64)
	manifest.Capabilities.KV.Ops = domain.KVOps
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": raw})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// kv.incr and kv.setIf cross the process with what they take and what they
// answer, for the tenant of the invocation, and their errors keep their
// codes.
func TestIncrementsAndConditionalSetsCrossTheProcess(t *testing.T) {
	h := newHarness(t)
	raw := kvBundle(t, `export default function() {
  const seen = [cs.kv.incr("app:n", 5, { ttlSeconds: 60 }), cs.kv.incr("app:n")]
  seen.push(cs.kv.setIf("app:lock", "a", { ifAbsent: true, ttlSeconds: 30 }))
  seen.push(cs.kv.setIf("app:lock", "b", { ifAbsent: true }))
  seen.push(cs.kv.setIf("app:lock", "c", { equals: "a" }))
  cs.kv.set("app:text", "one")
  try { cs.kv.incr("app:text") } catch (e) { seen.push(String(e)) }
  return seen
}`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	var seen []any
	if err := json.Unmarshal([]byte(out.Result.Body), &seen); err != nil || len(seen) != 6 {
		t.Fatalf("body = %s", out.Result.Body)
	}
	if seen[0] != float64(5) || seen[1] != float64(6) || seen[2] != true || seen[3] != false || seen[4] != true ||
		!strings.Contains(seen[5].(string), string(cserrors.CSValidationFailed)) {
		t.Fatalf("the function saw %v", seen)
	}
	want := `incr acme app:n 5 60; incr acme app:n 1 0; setIf acme app:lock "a" 30; setIf acme app:lock "b" 0; setIf acme app:lock "c" 0; set acme app:text "one" 0; incr acme app:text 1 0`
	if calls := strings.Join(h.kv.calls, "; "); calls != want {
		t.Fatalf("the storage was asked:\n %s\nwant\n %s", calls, want)
	}
}
