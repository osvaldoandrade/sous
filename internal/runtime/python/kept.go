package python

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// A runner that keeps interpreters (Wiring.KeepPython) keeps the interpreter
// of an invocation, once it answered, for the next invocation of the same
// version of the same function: that one finds function.py loaded, its
// handler imported and its module as the last invocation left it. The
// interpreter stays in its sandbox and keeps the limits it started with; what
// is per invocation is the runner's, or put back by the interpreter before
// each request (cs_runtime.py).
//
// Processor time is the one limit the system counts over the whole life of a
// process. An interpreter that is kept starts with keptCPUSlack more than the
// allowance of the invocation that starts it, the time left until its deadline
// rounded up to whole seconds and one more (Runner.Execute). It serves a later
// invocation only while what it has left of that limit is at least the
// allowance of the invocation, so that the system never ends it before the
// invocation used its share, and at most keptCPUSlack more, so that the system
// ends an invocation that goes on past its share soon after. An invocation
// that answers having used more than its share fails all the same (settle).
//
// On Linux the runner measures what an interpreter used, from outside it
// (cpu_linux.go): as a request goes out, as it is answered, and before the
// interpreter serves the next one, so that what its threads used in between
// counts. One it cannot measure is not kept. Elsewhere it goes by what the
// interpreter reports with each answer, which the function, in the same
// process, can change, and which misses what its threads use after it.

// keptCPUSlack is how much processor time, beyond its allowance, an invocation
// of a kept interpreter may use before the system ends the interpreter: what
// the interpreter has left of its limit for the invocations after the first,
// and so how long it serves a function that computes before a fresh one takes
// its place. One second lets a handler that uses a millisecond serve a
// thousand invocations, the most a function's process runs (worker.Config),
// while a function whose threads use four processors is ended a quarter of a
// second past its share.
const keptCPUSlack = time.Second

// keptSlot is the interpreter a runner keeps, at most one: a function's
// process runs one function, one invocation at a time.
type keptSlot struct {
	mu     sync.Mutex
	p      *interp
	closed bool
}

// take returns the kept interpreter when it may serve key, an invocation whose
// allowance of processor time is allowance seconds, and nil otherwise. A kept
// interpreter that may not is ended.
func (s *keptSlot) take(key string, allowance int) *interp {
	s.mu.Lock()
	p := s.p
	s.p = nil
	s.mu.Unlock()
	if p == nil {
		return nil
	}
	if p.key == key && p.alive() {
		if used, known := p.usedNow(); known && fits(p.run.cpuSeconds, used, allowance) {
			return p
		}
	}
	p.stop()
	return nil
}

// put keeps p for the next invocation. It ends p instead when the slot holds
// another, which an invocation that ran at the same time put there, or was
// closed.
func (s *keptSlot) put(p *interp) {
	s.mu.Lock()
	kept := !s.closed && s.p == nil
	if kept {
		s.p = p
	}
	s.mu.Unlock()
	if !kept {
		p.stop()
	}
}

// close ends the kept interpreter, and has put end those to come.
func (s *keptSlot) close() {
	s.mu.Lock()
	p := s.p
	s.p = nil
	s.closed = true
	s.mu.Unlock()
	if p != nil {
		p.stop()
	}
}

// fits reports whether an interpreter whose limit of processor time is limit
// seconds, of which it used used, may serve an invocation whose allowance is
// allowance seconds: what it has left is at least the allowance, and at most
// keptCPUSlack more.
func fits(limit int, used float64, allowance int) bool {
	left := float64(limit) - used
	return left >= float64(allowance) && left <= float64(allowance)+keptCPUSlack.Seconds()
}

// fitForMore reports whether the interpreter p, which served a request that
// ended as ended says, may serve the next one: it is alive, it answered
// within the processor time the request was allowed, which is known, and with
// what the handler returned, or with a failure the function chose. After any
// other exception the handler let through, what its module keeps may be half
// changed, and the next invocation starts from a fresh import, as the first
// did.
func fitForMore(p *interp, ended *ending) bool {
	s := ended.session
	if ended.broken != nil || !s.answered() || !p.alive() || !s.cpu.known || s.cpu.spent > float64(p.run.allowance) {
		return false
	}
	if s.ending.Type == frameResult {
		return true
	}
	switch s.ending.Error.Kind {
	case failedFunction, failedAnswer:
		return true
	default:
		return false
	}
}

// keyOf is what an interpreter kept for request may serve: the version of the
// function, as the invoker keys the function's process (the tenant, the
// namespace, the function, the version and the digest of the bundle), and
// what the interpreter was started with besides: the secrets of the version,
// by their digest, its memory and the interpreter that runs it.
func keyOf(request domain.InvocationRequest, bundleBytes []byte, env map[string]string, memoryMB int, python3 string) string {
	h := sha256.New()
	field := func(s string) {
		writeLength(h, len(s))
		_, _ = h.Write([]byte(s))
	}
	field(request.Tenant)
	field(request.Namespace)
	field(request.Ref.Function)
	field(strconv.FormatInt(request.Ref.Version, 10))
	bundleSum := sha256.Sum256(bundleBytes)
	field(string(bundleSum[:]))
	writeLength(h, len(env))
	for _, name := range slices.Sorted(maps.Keys(env)) {
		field(name)
		field(env[name])
	}
	field(strconv.Itoa(memoryMB))
	field(python3)
	return hex.EncodeToString(h.Sum(nil))
}

// writeLength writes n to h, so that no two sequences of fields hash alike.
func writeLength(h hash.Hash, n int) {
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(n))) //nolint:gosec // G115: a length is never negative
}
