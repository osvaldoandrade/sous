package wasm

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// atomicManifest grants every op on keys.
func atomicManifest() domain.Manifest {
	m := defaultManifest()
	m.Capabilities.KV.Ops = []string{domain.KVOpGet, domain.KVOpSet, domain.KVOpDel, domain.KVOpIncr, domain.KVOpSetIf}
	return m
}

// incr is the arguments of cs_kv_incr(key, by, ttl, sum).
func (g *guest) incr(key string, by int64, sum int32) [][]byte {
	return append(g.text(key), wasmmod.I64Const(by), wasmmod.I32Const(0), at(sum))
}

// setIf is the arguments of cs_kv_set_if(key, value, cond, expected, ttl).
func (g *guest) setIf(key, value string, cond int32, expected string) [][]byte {
	args := append(g.text(key), g.text(value)...)
	args = append(args, wasmmod.I32Const(cond))
	args = append(args, g.text(expected)...)
	return append(args, wasmmod.I32Const(0))
}

// A module counts with cs_kv_incr: it adds a whole number, negative too, to
// the integer under a key, 0 when it has none, and gets the sum.
func TestAModuleCountsWithCsKVIncr(t *testing.T) {
	kv := rt.NewMemoryKV()
	g := newGuest()
	sums := []int32{g.buffer(8), g.buffer(8), g.buffer(8)}
	g.call("cs_kv_incr", g.incr("ctr:n", 5, sums[0])...)
	g.call("cs_kv_incr", g.incr("ctr:n", -2, sums[1])...)
	g.call("cs_kv_incr", g.incr("ctr:n", 0, sums[2])...)
	out, mem := g.run(t.Context(), t, guestRunner(kv, nil), atomicManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n, want := range []int64{5, 3, 3} {
		if got := mem.returned(n); got != int64(StatusOK) {
			t.Errorf("call %d returned %d", n, got)
		}
		if got := wasmmod.LE64(mem, sums[n]); got != want {
			t.Errorf("call %d: the sum is %d, want %d", n, got, want)
		}
	}
	if stored, _ := rt.ScopeKV(kv, "t_abc123").Get(t.Context(), "ctr:n"); stored != "3" {
		t.Errorf("the key holds %q", stored)
	}
}

// Of increments at once, each counts.
func TestIncrementsOfModulesAtOnceAllCount(t *testing.T) {
	kv := rt.NewMemoryKV()
	g := newGuest()
	g.call("cs_kv_incr", g.incr("ctr:n", 1, g.buffer(8))...)
	bundle := buildWasmBundle(t, g.build(), atomicManifest())
	r := guestRunner(kv, nil)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if out := r.Execute(t.Context(), bundle, invocation(5*time.Second)); out.Status != "success" {
				t.Errorf("status = %s, error = %+v", out.Status, out.Error)
			}
		})
	}
	wg.Wait()
	if stored, _ := rt.ScopeKV(kv, "t_abc123").Get(t.Context(), "ctr:n"); stored != "16" {
		t.Errorf("the key holds %q, want 16", stored)
	}
}

// A module writes on a condition with cs_kv_set_if: where the key has no
// value, or where it holds a value equal, as JSON, to the expected one. It
// gets StatusOK when it wrote and StatusNone when the condition did not
// hold.
func TestAModuleWritesOnAConditionWithCsKVSetIf(t *testing.T) {
	kv := rt.NewMemoryKV()
	g := newGuest()
	g.call("cs_kv_set_if", g.setIf("ctr:lock", "1", CondAbsent, "")...)
	g.call("cs_kv_set_if", g.setIf("ctr:lock", "1", CondAbsent, "")...)
	g.call("cs_kv_set_if", g.setIf("ctr:lock", "2", CondEquals, "1")...)
	g.call("cs_kv_set_if", g.setIf("ctr:lock", "3", CondEquals, "1")...)
	g.call("cs_kv_set", append(append(g.text("ctr:doc"), g.text(`{"a":1,"b":[1,2]}`)...), wasmmod.I32Const(0))...)
	g.call("cs_kv_set_if", g.setIf("ctr:doc", `"swapped"`, CondEquals, `{ "b": [1, 2], "a": 1.0 }`)...)
	// With CondAbsent, the expected value is not read.
	args := append(append(g.text("ctr:lock"), g.text("4")...), wasmmod.I32Const(CondAbsent), wasmmod.I32Const(65530), wasmmod.I32Const(100), wasmmod.I32Const(0))
	g.call("cs_kv_set_if", args...)
	out, mem := g.run(t.Context(), t, guestRunner(kv, nil), atomicManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n, want := range []int32{StatusOK, StatusNone, StatusOK, StatusNone, StatusOK, StatusOK, StatusNone} {
		if got := mem.returned(n); got != int64(want) {
			t.Errorf("call %d returned %d, want %d", n, got, want)
		}
	}
	tenant := rt.ScopeKV(kv, "t_abc123")
	if lock, _ := tenant.Get(t.Context(), "ctr:lock"); lock != "2" {
		t.Errorf("the lock holds %q", lock)
	}
	if doc, _ := tenant.Get(t.Context(), "ctr:doc"); doc != `"swapped"` {
		t.Errorf("the document holds %q", doc)
	}
}

// cs_kv_incr and cs_kv_set_if fail as kv.incr and kv.setIf do, with a status
// and the failure for cs_last_error.
func TestTheAtomicCallsOnKeysFailAsTheContractSays(t *testing.T) {
	notInteger := rt.NewMemoryKV()
	if err := rt.ScopeKV(notInteger, "t_abc123").Set(t.Context(), "ctr:n", `"x"`, 0); err != nil {
		t.Fatal(err)
	}
	onlyGet := defaultManifest()
	onlyGet.Capabilities.KV.Ops = []string{domain.KVOpGet}
	for _, tc := range []struct {
		name     string
		kv       rt.KVProvider
		manifest domain.Manifest
		call     func(g *guest)
		status   int32
		code     cserrors.Code
		message  string
	}{
		{"an increment the manifest does not grant", nil, onlyGet, func(g *guest) {
			g.call("cs_kv_incr", g.incr("ctr:n", 1, g.buffer(8))...)
		}, StatusErrCapDenied, cserrors.CSRuntimeCapDenied, ""},
		{"a value that is not an integer", notInteger, atomicManifest(), func(g *guest) {
			g.call("cs_kv_incr", g.incr("ctr:n", 1, g.buffer(8))...)
		}, StatusErrInvalidArg, cserrors.CSValidationFailed, domain.ErrKVNotInteger.Error()},
		{"an amount beyond a counter", nil, atomicManifest(), func(g *guest) {
			g.call("cs_kv_incr", g.incr("ctr:n", domain.MaxKVInteger+1, g.buffer(8))...)
		}, StatusErrInvalidArg, cserrors.CSValidationFailed, domain.ErrKVRange.Error()},
		{"a sum out of the memory", nil, atomicManifest(), func(g *guest) {
			g.call("cs_kv_incr", g.incr("ctr:n", 1, 65532)...)
		}, StatusErrInvalidArg, cserrors.CSValidationFailed, ""},
		{"a sum at 0", nil, atomicManifest(), func(g *guest) {
			g.call("cs_kv_incr", g.incr("ctr:n", 1, 0)...)
		}, StatusErrInvalidArg, cserrors.CSValidationFailed, ""},
		{"a conditional set the manifest does not grant", nil, onlyGet, func(g *guest) {
			g.call("cs_kv_set_if", g.setIf("ctr:lock", "1", CondAbsent, "")...)
		}, StatusErrCapDenied, cserrors.CSRuntimeCapDenied, ""},
		{"a condition that is neither", nil, atomicManifest(), func(g *guest) {
			g.call("cs_kv_set_if", g.setIf("ctr:lock", "1", 7, "")...)
		}, StatusErrInvalidArg, cserrors.CSValidationFailed, "condition"},
		{"an expected value out of the memory", nil, atomicManifest(), func(g *guest) {
			args := append(append(g.text("ctr:lock"), g.text("1")...), wasmmod.I32Const(CondEquals), wasmmod.I32Const(65530), wasmmod.I32Const(100), wasmmod.I32Const(0))
			g.call("cs_kv_set_if", args...)
		}, StatusErrInvalidArg, cserrors.CSValidationFailed, "expected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := tc.kv
			if kv == nil {
				kv = rt.NewMemoryKV()
			}
			g := newGuest()
			tc.call(g)
			last := g.buffer(8)
			g.call("cs_last_error", at(last))
			out, mem := g.run(t.Context(), t, guestRunner(kv, nil), tc.manifest)
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(tc.status) {
				t.Errorf("the call returned %d, want %d", got, tc.status)
			}
			if failure := mem.lastError(t, last); failure.Code != string(tc.code) || !strings.Contains(failure.Message, tc.message) {
				t.Errorf("cs_last_error answered %+v, want %s with %q", failure, tc.code, tc.message)
			}
		})
	}
}
