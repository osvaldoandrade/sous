package wasm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// lastError is what cs_last_error answers: the error model of the host
// contract.
type lastError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable *bool  `json:"retryable"`
}

func (m guestMemory) lastError(t *testing.T, addr int32) lastError {
	t.Helper()
	raw, empty := m.buf(t, addr)
	if empty {
		t.Fatal("cs_last_error answered nothing")
	}
	var last lastError
	if err := json.Unmarshal([]byte(raw), &last); err != nil {
		t.Fatalf("cs_last_error answered %q: %v", raw, err)
	}
	return last
}

// unavailableKV is a storage that cannot be reached.
type unavailableKV struct{ *rt.MemoryKV }

func (unavailableKV) Get(context.Context, string, string) (string, error) {
	return "", cserrors.New(cserrors.CSStorageUnavailable, "CefasDB is not ready")
}

// refusingCodeQ is a codeQ that does not take messages.
type refusingCodeQ struct{}

func (refusingCodeQ) Publish(context.Context, string, string, any) error {
	return errors.New("codeQ said no")
}

// A module reads a key with cs_kv_get2: StatusOK and the value, or
// StatusNone and an empty buffer for a key that has none.
func TestCsKVGet2AnswersTheValueOrNone(t *testing.T) {
	kv := rt.NewMemoryKV()
	if err := rt.ScopeKV(kv, "t_abc123").Set(t.Context(), "ctr:a", `{"n":1}`, 0); err != nil {
		t.Fatal(err)
	}
	g := newGuest()
	found, missing := g.buffer(8), g.buffer(8)
	g.call("cs_kv_get2", append(g.text("ctr:a"), at(found))...)
	g.call("cs_kv_get2", append(g.text("ctr:none"), at(missing))...)
	out, mem := g.run(t.Context(), t, guestRunner(kv, nil), defaultManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	if got := mem.returned(0); got != int64(StatusOK) {
		t.Errorf("a key with a value: status %d", got)
	}
	if value, _ := mem.buf(t, found); value != `{"n":1}` {
		t.Errorf("a key with a value: %q", value)
	}
	if got := mem.returned(1); got != int64(StatusNone) {
		t.Errorf("a key without a value: status %d, want %d", got, StatusNone)
	}
	if _, empty := mem.buf(t, missing); !empty {
		t.Errorf("a key without a value: the buffer is not {0, 0}")
	}
}

// A module fetches with cs_http_fetch2: the status 0 and the response as
// JSON.
func TestCsHTTPFetch2AnswersTheResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("hello"))
	}))
	defer srv.Close()
	g := newGuest()
	res := g.buffer(8)
	g.call("cs_http_fetch2", append(g.text(`{"url":"`+srv.URL+`/probe"}`), at(res))...)
	r := guestRunner(nil, nil).applyOptions(disablePrivateIPCheck(), withHTTPClient(srv.Client()))
	out, mem := g.run(t.Context(), t, r, defaultManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	if got := mem.returned(0); got != int64(StatusOK) {
		t.Fatalf("status %d", got)
	}
	raw, _ := mem.buf(t, res)
	var fetched rt.FetchResponse
	if err := json.Unmarshal([]byte(raw), &fetched); err != nil {
		t.Fatalf("%q: %v", raw, err)
	}
	if body, _ := base64.StdEncoding.DecodeString(fetched.Body); fetched.Status != http.StatusOK || string(body) != "hello" {
		t.Errorf("got %+v", fetched)
	}
}

// Every host call that fails returns a status that says what kind of
// failure it is, and cs_last_error answers the failure as the contract's
// error model: its code, what happened and whether calling again may
// succeed. Failures of the storage behind cs_kv_get2 do not end the
// invocation.
func TestAFailedHostCallSaysWhyThroughCsLastError(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kv        rt.KVProvider
		codeq     rt.CodeQProvider
		call      func(g *guest)
		status    int32
		code      cserrors.Code
		retryable bool
		message   string
	}{
		{name: "a key the manifest does not grant", call: func(g *guest) {
			g.call("cs_kv_get2", append(g.text("other:a"), at(g.buffer(8)))...)
		}, status: StatusErrCapDenied, code: cserrors.CSRuntimeCapDenied},
		{name: "a storage that cannot be read", kv: failingKV{rt.NewMemoryKV()}, call: func(g *guest) {
			g.call("cs_kv_get2", append(g.text("ctr:a"), at(g.buffer(8)))...)
		}, status: StatusErrHostFailure, code: cserrors.CSStorageReadFailed, retryable: true, message: "storage down"},
		{name: "a storage that cannot be reached", kv: unavailableKV{rt.NewMemoryKV()}, call: func(g *guest) {
			g.call("cs_kv_get2", append(g.text("ctr:a"), at(g.buffer(8)))...)
		}, status: StatusErrHostFailure, code: cserrors.CSStorageUnavailable, retryable: true, message: "CefasDB is not ready"},
		{name: "a key out of the memory", call: func(g *guest) {
			g.call("cs_kv_get2", wasmmod.I32Const(65000), wasmmod.I32Const(1000), at(g.buffer(8)))
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed},
		{name: "a null buffer", call: func(g *guest) {
			g.call("cs_kv_get2", append(g.text("ctr:a"), at(0))...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed},
		{name: "a buffer out of the memory", call: func(g *guest) {
			g.call("cs_kv_get2", append(g.text("ctr:a"), at(65532))...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed},
		{name: "a request that is not JSON", call: func(g *guest) {
			g.call("cs_http_fetch2", append(g.text("{"), at(g.buffer(8)))...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed},
		{name: "a host the manifest does not allow", call: func(g *guest) {
			g.call("cs_http_fetch2", append(g.text(`{"url":"http://blocked.example/"}`), at(g.buffer(8)))...)
		}, status: StatusErrCapDenied, code: cserrors.CSRuntimeCapDenied},
		{name: "a set the manifest does not grant", call: func(g *guest) {
			g.call("cs_kv_set", append(append(g.text("other:a"), g.text("1")...), wasmmod.I32Const(0))...)
		}, status: StatusErrCapDenied, code: cserrors.CSRuntimeCapDenied},
		{name: "a topic of the platform", call: func(g *guest) {
			g.call("cs_codeq_publish", append(g.text("cs.jobs"), g.text("{}")...)...)
		}, status: StatusErrCapDenied, code: cserrors.CSRuntimeCapDenied},
		{name: "codeQ refusing the message", codeq: refusingCodeQ{}, call: func(g *guest) {
			g.call("cs_codeq_publish", append(g.text("jobs.a"), g.text("{}")...)...)
		}, status: StatusErrHostFailure, code: cserrors.CSCodeQPublishFailed, retryable: true, message: "codeQ said no"},
		{name: "a read refused through cs_kv_get", call: func(g *guest) {
			g.call("cs_kv_get", g.text("other:a")...)
		}, status: StatusOK, code: cserrors.CSRuntimeCapDenied},
		{name: "a line out of the memory", call: func(g *guest) {
			g.call("cs_log_write", wasmmod.I32Const(0), wasmmod.I32Const(65530), wasmmod.I32Const(100))
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed},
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
			out, mem := g.run(t.Context(), t, guestRunner(kv, tc.codeq), defaultManifest())
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(tc.status) {
				t.Errorf("the call returned %d, want %d", got, tc.status)
			}
			if got := mem.returned(1); got != int64(StatusOK) {
				t.Fatalf("cs_last_error returned %d", got)
			}
			failure := mem.lastError(t, last)
			if failure.Code != string(tc.code) || failure.Retryable == nil || *failure.Retryable != tc.retryable || !strings.Contains(failure.Message, tc.message) {
				t.Errorf("cs_last_error answered %+v (retryable %v), want %s, retryable %t, a message with %q", failure, deref(failure.Retryable), tc.code, tc.retryable, tc.message)
			}
		})
	}
}

func deref(b *bool) any {
	if b == nil {
		return nil
	}
	return *b
}

// Before any call failed, cs_last_error answers StatusNone and an empty
// buffer. A call that succeeds leaves the last failure as it was, as errno
// does.
func TestCsLastErrorKeepsTheLastFailure(t *testing.T) {
	g := newGuest()
	before, after := g.buffer(8), g.buffer(8)
	g.call("cs_last_error", at(before))
	g.call("cs_kv_set", append(append(g.text("other:a"), g.text("1")...), wasmmod.I32Const(0))...)
	g.call("cs_kv_set", append(append(g.text("ctr:a"), g.text("1")...), wasmmod.I32Const(0))...)
	g.call("cs_last_error", at(after))
	out, mem := g.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	if got := mem.returned(0); got != int64(StatusNone) {
		t.Errorf("before any failure: status %d, want %d", got, StatusNone)
	}
	if _, empty := mem.buf(t, before); !empty {
		t.Error("before any failure: the buffer is not {0, 0}")
	}
	if mem.returned(1) != int64(StatusErrCapDenied) || mem.returned(2) != int64(StatusOK) || mem.returned(3) != int64(StatusOK) {
		t.Fatalf("the calls returned %d, %d, %d", mem.returned(1), mem.returned(2), mem.returned(3))
	}
	if failure := mem.lastError(t, after); failure.Code != string(cserrors.CSRuntimeCapDenied) {
		t.Errorf("after a failure and a success: %+v", failure)
	}
}

// A call that fails leaves its buffer {0, 0}, whatever it held.
func TestAFailedCallLeavesItsBufferEmpty(t *testing.T) {
	g := newGuest()
	res := g.buffer(8)
	g.call("cs_kv_get2", append(g.text("other:a"), at(res))...)
	out, mem := g.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	if _, empty := mem.buf(t, res); mem.returned(0) != int64(StatusErrCapDenied) || !empty {
		t.Fatalf("status %d, buffer %x", mem.returned(0), []byte(mem[res:res+8]))
	}
}

// A result the allocator of the module has no room for fails the call with
// -1, and the module goes on; an allocator that traps ends the invocation,
// as any trap of the module does.
func TestAResultTheModuleHasNoRoomFor(t *testing.T) {
	kv := rt.NewMemoryKV()
	if err := rt.ScopeKV(kv, "t_abc123").Set(t.Context(), "ctr:big", `"`+strings.Repeat("x", 3000)+`"`, 0); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		alloc []byte
	}{
		{"an allocator that answers 0", append(wasmmod.Above(2000, append(wasmmod.I32Const(0), wasmmod.Return...)...), wasmmod.BumpAlloc()...)},
		{"an allocator that answers room beyond the memory", append(wasmmod.Above(2000, append(wasmmod.I32Const(65000), wasmmod.Return...)...), wasmmod.BumpAlloc()...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGuest()
			g.mod.Alloc = tc.alloc
			res, last := g.buffer(8), g.buffer(8)
			g.call("cs_kv_get2", append(g.text("ctr:big"), at(res))...)
			g.call("cs_last_error", at(last))
			out, mem := g.run(t.Context(), t, guestRunner(kv, nil), defaultManifest())
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(StatusErrInvalidArg) {
				t.Errorf("status %d, want %d", got, StatusErrInvalidArg)
			}
			if failure := mem.lastError(t, last); failure.Code != string(cserrors.CSValidationFailed) || !strings.Contains(failure.Message, "cs_alloc") {
				t.Errorf("cs_last_error answered %+v", failure)
			}
		})
	}
	t.Run("an allocator that traps", func(t *testing.T) {
		g := newGuest()
		g.mod.Alloc = append(wasmmod.Above(2000, wasmmod.Trap...), wasmmod.BumpAlloc()...)
		g.call("cs_kv_get2", append(g.text("ctr:big"), at(g.buffer(8)))...)
		out, _ := g.run(t.Context(), t, guestRunner(kv, nil), defaultManifest())
		if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, "unreachable") {
			t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
		}
	})
}

// The modules of today keep their ABI: cs_kv_get and cs_http_fetch answer 0
// when there is nothing, when the call is refused and when a request fails,
// and cs_kv_get ends the invocation when the storage fails.
func TestTheImportsOfTodayKeepTheirABI(t *testing.T) {
	g := newGuest()
	g.call("cs_kv_get", g.text("ctr:none")...)
	g.call("cs_kv_get", g.text("other:a")...)
	g.call("cs_http_fetch", g.text(`{"url":"http://blocked.example/"}`)...)
	g.call("cs_http_fetch", g.text("{")...)
	out, mem := g.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n := range 4 {
		if got := mem.returned(n); got != 0 {
			t.Errorf("call %d returned %d, want 0", n, got)
		}
	}
	failing := newGuest()
	failing.call("cs_kv_get", failing.text("ctr:a")...)
	out, _ = failing.run(t.Context(), t, guestRunner(failingKV{rt.NewMemoryKV()}, nil), defaultManifest())
	if out.Status != "error" || !strings.Contains(out.Error.Message, "storage down") {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
}
