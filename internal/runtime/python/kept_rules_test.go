package python

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// A kept interpreter serves an invocation only while what it has left of its
// processor time is at least the invocation's allowance, and at most a second
// more.
func TestAKeptInterpreterFitsAnInvocationByItsProcessorTime(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int
		used      float64
		allowance int
		fits      bool
	}{
		{"as it started", 5, 0.05, 4, true},
		{"with nothing used", 5, 0, 4, true},
		{"with its allowance left", 5, 1, 4, true},
		{"with less than its allowance left", 5, 1.01, 4, false},
		{"for a shorter deadline", 5, 0.5, 3, false},
		{"for a longer deadline", 5, 0.5, 5, false},
		{"for a long deadline", 32, 0.2, 31, true},
	} {
		if got := fits(tc.limit, tc.used, tc.allowance); got != tc.fits {
			t.Errorf("%s: fits(%d, %v, %d) = %v", tc.name, tc.limit, tc.used, tc.allowance, got)
		}
	}
}

// A kept interpreter is keyed as the invoker keys the function's process, by
// the tenant, the namespace, the function, the version and the bundle, and by
// the secrets, the memory and the interpreter it started with; not by what
// differs between two invocations of the same version.
func TestTheKeyOfAKeptInterpreter(t *testing.T) {
	req := defaultInvocation(time.Minute)
	env := map[string]string{"A": "1", "B": "2"}
	base := keyOf(req, sha256.Sum256([]byte("bundle")), env, 64, "/usr/bin/python3")

	same := req
	same.ActivationID, same.RequestID, same.DeadlineMS = "act-2", "req-2", req.DeadlineMS+1000
	same.Event = map[string]any{"other": true}
	same.Trigger.Type = "http"
	if got := keyOf(same, sha256.Sum256([]byte("bundle")), map[string]string{"B": "2", "A": "1"}, 64, "/usr/bin/python3"); got != base {
		t.Fatal("another invocation of the same version has another key")
	}

	with := func(change func(r *requestCopy)) string {
		r := requestCopy{req: req, bundle: []byte("bundle"), env: env, memoryMB: 64, python3: "/usr/bin/python3"}
		change(&r)
		return keyOf(r.req, sha256.Sum256(r.bundle), r.env, r.memoryMB, r.python3)
	}
	keys := map[string]string{"the version": base}
	for name, key := range map[string]string{
		"another tenant":    with(func(r *requestCopy) { r.req.Tenant = "t_other" }),
		"another namespace": with(func(r *requestCopy) { r.req.Namespace = "other" }),
		"another function":  with(func(r *requestCopy) { r.req.Ref.Function = "other" }),
		"another version":   with(func(r *requestCopy) { r.req.Ref.Version = 2 }),
		"another bundle":    with(func(r *requestCopy) { r.bundle = []byte("bundle2") }),
		"fewer secrets":     with(func(r *requestCopy) { r.env = map[string]string{"A": "1"} }),
		"no secrets":        with(func(r *requestCopy) { r.env = nil }),
		"another secret":    with(func(r *requestCopy) { r.env = map[string]string{"A": "1", "B": "3"} }),
		"secrets split":     with(func(r *requestCopy) { r.env = map[string]string{"A": "1B", "": "2"} }),
		"a tenant split":    with(func(r *requestCopy) { r.req.Tenant, r.req.Namespace = req.Tenant+req.Namespace, "" }),
		"another memory":    with(func(r *requestCopy) { r.memoryMB = 128 }),
		"another python3":   with(func(r *requestCopy) { r.python3 = "/opt/python/bin/python3" }),
	} {
		for other, seen := range keys {
			if key == seen {
				t.Errorf("%s has the key of %s", name, other)
			}
		}
		keys[name] = key
	}
}

// requestCopy is what a key is made of.
type requestCopy struct {
	req      domain.InvocationRequest
	bundle   []byte
	env      map[string]string
	memoryMB int
	python3  string
}
