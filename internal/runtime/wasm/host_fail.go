package wasm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// guestFailure is how a module ended its invocation on purpose: what cs_fail
// made of the failure the module chose. The host function panics with it,
// which wazero returns as the error of the module's call, whatever wraps it
// on the way out, and classify reports what it holds.
type guestFailure struct{ err error }

func (f *guestFailure) Error() string { return f.err.Error() }

func (f *guestFailure) Unwrap() error { return f.err }

// fail implements cs_fail(ptr, len): the module fails with the failure it
// chose, {code, message, retryable} as JSON (runtime.FunctionError), and
// cs_fail never returns. The invocation fails as an Exception that carries
// the code and the word on retrying. A failure cs_fail cannot take, such as
// a code of the platform or bytes that are not JSON, ends the invocation
// all the same, with a validation failure that says why.
func (b *hostBridge) fail(_ context.Context, mod api.Module, stack []uint64) {
	raw, err := readArg(mod.Memory(), "the failure of cs_fail", api.DecodeU32(stack[0]), api.DecodeU32(stack[1]))
	if err != nil {
		panic(&guestFailure{err: err})
	}
	panic(&guestFailure{err: decodeFailure(raw)})
}

// decodeFailure is the failure a module chose, from its JSON: a
// *runtime.FunctionError, or a validation failure when it is not one.
func decodeFailure(raw []byte) error {
	var chosen rt.FunctionError
	if err := json.Unmarshal(raw, &chosen); err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "cs_fail takes the failure as JSON {code, message, retryable}", err)
	}
	return rt.NewFunctionError(chosen.Code, chosen.Message, chosen.Retryable)
}

// errNoFailure is what cs_fail_last fails with before any host call failed.
var errNoFailure = cserrors.New(cserrors.CSValidationFailed, "cs_fail_last: no host call failed in this invocation")

// failLast implements cs_fail_last(): the module fails with the last failure
// of a host call in this invocation, the one cs_last_error answers, as a
// cs-js function fails that lets the error of that call through: the type
// and the code the error resolves to (runtime.Classify), its text as the
// message, and, for a function cs_invoke called that failed on purpose,
// that function's code and word on retrying. The cancellation a heartbeat
// reported ends the invocation as canceled. cs_fail_last never returns;
// before any call failed it ends the invocation with a validation failure.
func (b *hostBridge) failLast(_ context.Context, _ api.Module, _ []uint64) {
	b.mu.RLock()
	err := b.lastErr
	b.mu.RUnlock()
	if err == nil {
		err = errNoFailure
	}
	panic(&guestFailure{err: withItsCode(err)})
}

// withItsCode is err, the last failure of a host call, as cs_fail_last fails
// the invocation with it: "CODE: what happened". A failure with a code of
// the platform says so itself. One the host detected where it happened
// (runtime.Error), which is the cancellation a heartbeat reports, names no
// code in its text, and gets the code it carries in front, as the CsError of
// cs-js has it.
func withItsCode(err error) error {
	var coded *cserrors.CSError
	var detected *rt.Error
	if errors.As(err, &coded) || !errors.As(err, &detected) {
		return err
	}
	return fmt.Errorf("%s: %w", detected.Code, err)
}

// endIfFailed lets a failure the module chose while the host called it, in
// cs_alloc, end the invocation as cs_fail does anywhere else.
func endIfFailed(err error) {
	var chosen *guestFailure
	if errors.As(err, &chosen) {
		panic(chosen)
	}
}
