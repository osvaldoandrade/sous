package wasm

import (
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// A module fails on purpose with cs_fail: the invocation fails as an
// Exception that carries the code the module chose, what it says and its
// word on retrying, as runtime.FunctionError makes it in every runtime.
// cs_fail does not return: what the module does after it never happens.
func TestAModuleFailsWithACodeItChose(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name      string
		failure   string
		message   string
		code      string
		retryable *bool
	}{
		{"a failure not worth repeating", `{"code":"CARD_DECLINED","message":"the card was declined","retryable":false}`, "the card was declined", "CARD_DECLINED", &no},
		{"a failure worth repeating", `{"code":"payment.busy","message":"try later","retryable":true}`, "try later", "payment.busy", &yes},
		{"a failure that says nothing of repeating", `{"code":"E-42","message":"no"}`, "no", "E-42", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := rt.NewMemoryKV()
			g := newGuest()
			g.call("cs_fail", g.text(tc.failure)...)
			g.call("cs_kv_set", append(append(g.text("ctr:after"), g.text("1")...), wasmmod.I32Const(0))...)
			out, _ := g.run(t.Context(), t, guestRunner(kv, nil), defaultManifest())
			want := domain.InvocationError{Type: rt.ErrorTypeException, Message: tc.message, Code: tc.code, Retryable: tc.retryable}
			if out.Status != "error" || out.Error == nil || !sameInvocationError(*out.Error, want) || out.ResolvedCode != cserrors.CSRuntimeException {
				t.Fatalf("status = %s, code = %s, error = %+v; want %+v", out.Status, out.ResolvedCode, out.Error, want)
			}
			if after, _ := rt.ScopeKV(kv, "t_abc123").Get(t.Context(), "ctr:after"); after != "" {
				t.Error("the module went on after cs_fail")
			}
		})
	}
}

func sameInvocationError(a, b domain.InvocationError) bool {
	sameRetry := (a.Retryable == nil) == (b.Retryable == nil) && (a.Retryable == nil || *a.Retryable == *b.Retryable)
	return a.Type == b.Type && a.Message == b.Message && a.Code == b.Code && sameRetry
}

// A failure cs_fail cannot take still ends the invocation, with a
// validation failure that says why and no code of the module's.
func TestAFailureCsFailCannotTakeEndsTheInvocation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    func(g *guest) [][]byte
		message string
	}{
		{"a code of the platform", func(g *guest) [][]byte {
			return g.text(`{"code":"CS_RUNTIME_TIMEOUT","message":"not mine to say"}`)
		}, "invalid error code"},
		{"no code", func(g *guest) [][]byte { return g.text(`{"message":"m"}`) }, "invalid error code"},
		{"a failure that is not JSON", func(g *guest) [][]byte { return g.text("CARD_DECLINED") }, "cs_fail"},
		{"a failure out of the memory", func(*guest) [][]byte {
			return [][]byte{wasmmod.I32Const(65530), wasmmod.I32Const(100)}
		}, "out of the memory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGuest()
			g.call("cs_fail", tc.args(g)...)
			out, _ := g.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
			if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeException || out.Error.Code != "" || out.Error.Retryable != nil ||
				!strings.Contains(out.Error.Message, string(cserrors.CSValidationFailed)) || !strings.Contains(out.Error.Message, tc.message) {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if strings.Contains(out.Error.Message, "wasm stack trace") {
				t.Errorf("the message carries the stack of the engine: %q", out.Error.Message)
			}
		})
	}
}

// What a module says when it fails is its message as it is, with the
// secrets of the version taken out, as every failure is.
func TestTheMessageOfAFailureHasNoSecrets(t *testing.T) {
	ctx := rt.WithEnv(t.Context(), map[string]string{"TOKEN": "s3cr3t-value"})
	g := newGuest()
	g.call("cs_fail", g.text(`{"code":"AUTH","message":"token s3cr3t-value was refused"}`)...)
	out, _ := g.run(ctx, t, guestRunner(nil, nil), defaultManifest())
	if out.Error == nil || out.Error.Message != "token [redacted] was refused" || out.Error.Code != "AUTH" {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
}

// A module that was refused memory and then fails on purpose fails with
// what it chose, not with the memory limit.
func TestAFailureChosenAfterARefusalOfMemoryIsTheModules(t *testing.T) {
	g := newGuest()
	g.mod.Handle = wasmmod.GrowUntilRefused()
	g.call("cs_fail", g.text(`{"code":"NO_ROOM","message":"the batch is too large"}`)...)
	out, _ := g.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
	if out.Error == nil || out.Error.Type != rt.ErrorTypeException || out.Error.Code != "NO_ROOM" {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
}

// A module that fails on purpose in its cs_alloc, while the host hands it a
// result, fails with what it chose, through the imports of either ABI.
func TestAFailureChosenInCsAllocIsTheModules(t *testing.T) {
	kv := rt.NewMemoryKV()
	if err := rt.ScopeKV(kv, "t_abc123").Set(t.Context(), "ctr:big", `"`+strings.Repeat("x", 3000)+`"`, 0); err != nil {
		t.Fatal(err)
	}
	for _, get := range []string{"cs_kv_get2", "cs_kv_get"} {
		t.Run(get, func(t *testing.T) {
			g := newGuest()
			failure := g.text(`{"code":"OUT_OF_ROOM","message":"no room for the value"}`)
			fail := slices.Concat(failure[0], failure[1], wasmmod.Call(g.imported("cs_fail")))
			g.mod.Alloc = append(wasmmod.Above(2000, fail...), wasmmod.BumpAlloc()...)
			args := g.text("ctr:big")
			if get == "cs_kv_get2" {
				args = append(args, at(g.buffer(8)))
			}
			g.call(get, args...)
			out, _ := g.run(t.Context(), t, guestRunner(kv, nil), defaultManifest())
			if out.Error == nil || out.Error.Code != "OUT_OF_ROOM" || out.Error.Message != "no room for the value" {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
		})
	}
}
