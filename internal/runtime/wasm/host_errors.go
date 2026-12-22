package wasm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// lastFailure is the failure of a host call as cs_last_error hands it to
// the module, in the error model of the host contract (spec/cs.host.v1.json,
// errors.hostCalls): the code of the platform, what happened, and whether
// making the call again may succeed.
type lastFailure struct {
	Code      cserrors.Code `json:"code"`
	Message   string        `json:"message"`
	Retryable bool          `json:"retryable"`
	// FunctionError is the failure a function chose, with its code and its
	// word on retrying, when the call failed with one: a function that
	// cs_invoke called and that failed on purpose. It has the shape cs_fail
	// takes, so that a module may fail the same way.
	FunctionError *rt.FunctionError `json:"functionError,omitempty"`
}

// failureOf is err, what a host call failed with, in the error model of the
// contract. A failure that carries no code of the platform, such as one of
// a service that answered a plain error, takes fallback, the code of the
// failure of that call. A failure that carries the failure a function
// chose keeps it, and takes its word on retrying when it said one.
func failureOf(err error, fallback cserrors.Code) lastFailure {
	f := lastFailure{Code: fallback, Message: err.Error()}
	var coded *cserrors.CSError
	if errors.As(err, &coded) {
		f.Code, f.Message = coded.Code, coded.Message
		if coded.Cause != nil {
			f.Message += ": " + coded.Cause.Error()
		}
	}
	f.Retryable = retryable(f.Code)
	var chosen *rt.FunctionError
	if errors.As(err, &chosen) {
		f.FunctionError = &rt.FunctionError{Code: chosen.Code, Message: chosen.Message, Retryable: chosen.Retryable}
		if chosen.Retryable != nil {
			f.Retryable = *chosen.Retryable
		}
	}
	return f
}

// retryable says whether a host call that failed with code may succeed when
// it is made again, as errors.hostCalls of the contract says of each code.
// A code it does not list is not retryable.
func retryable(code cserrors.Code) bool {
	switch code {
	case cserrors.CSStorageReadFailed, cserrors.CSStorageWriteFailed, cserrors.CSStorageUnavailable, cserrors.CSStorageCASFailed,
		cserrors.CSCodeQPublishFailed, cserrors.CSCodeQUnavailable, cserrors.CSHTTPFetchFailed, cserrors.CSCadenceHBFailed,
		cserrors.CSRuntimeTimeout, cserrors.CSConcurrencyLimit, cserrors.CSTenantInflightLim, cserrors.CSInvokerUnavailable, cserrors.CSSecretUnavailable:
		return true
	default:
		return false
	}
}

// statusOfCode is the status of a host call that failed with code: a
// refusal of the manifest or of the egress policy, an argument the host
// could not take, or a failure of the platform behind the call.
func statusOfCode(code cserrors.Code) int32 {
	switch code {
	case cserrors.CSRuntimeCapDenied, cserrors.CSEgressDenied:
		return StatusErrCapDenied
	case cserrors.CSValidationFailed:
		return StatusErrInvalidArg
	default:
		return StatusErrHostFailure
	}
}

// failed keeps err, what a host call failed with, as the last failure of the
// invocation, which cs_last_error answers, and returns the status the call
// answers. fallback is the code of a failure that has none (failureOf).
func (b *hostBridge) failed(err error, fallback cserrors.Code) int32 {
	f := failureOf(err, fallback)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.last = &f
	return statusOfCode(f.Code)
}

// lastFailure returns the last failure of a host call in the invocation, or
// nil when none failed.
func (b *hostBridge) lastFailure() *lastFailure {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.last
}

// invalid is the failure of a call whose argument the host cannot take.
func invalid(format string, args ...any) error {
	return cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf(format, args...))
}

// readArg reads the bytes of what, an argument of a call, from the memory of
// the module.
func readArg(mem api.Memory, what string, ptr, length uint32) ([]byte, error) {
	raw, err := ReadMemory(mem, ptr, length)
	if err != nil {
		return nil, invalid("%s is out of the memory of the module (ptr %d, len %d)", what, ptr, length)
	}
	return raw, nil
}

// bufSize is the size of what a call writes its result to: the descriptor
// of the bytes it answers (cs_buf), two little-endian u32, their address
// and their length; or an i64, the sum of cs_kv_incr.
const bufSize = 8

// openResult checks that out is where the module may take a result of
// bufSize bytes, and empties it: a call that does not succeed leaves it so.
// A call checks it before it does anything, so that it never acts and then
// fails to answer.
func openResult(mem api.Memory, out uint32) error {
	if out == 0 {
		return invalid("the address of the result is 0")
	}
	if mem == nil || !mem.WriteUint64Le(out, 0) {
		return invalid("the result is out of the memory of the module (ptr %d, len %d)", out, bufSize)
	}
	return nil
}

// give hands data, the result of a call, to the module: it asks the
// module's cs_alloc for room, copies data there and writes where and how
// long it is at out, which openResult checked. No bytes take no room, and
// leave out {0, 0}. The bytes are the module's, to free with its own
// allocator.
//
// A trap of cs_alloc ends the invocation, as any trap of the module does; an
// allocator that answers no room fails the call.
func (b *hostBridge) give(ctx context.Context, mem api.Memory, out uint32, data []byte) error {
	size := len(data)
	if size == 0 {
		return nil
	}
	if size > math.MaxUint32 {
		return invalid("a result of %d bytes is more than the module can address", size)
	}
	length := uint32(size)
	alloc := b.alloc()
	if alloc == nil {
		return invalid("the module does not export cs_alloc")
	}
	res, err := alloc.Call(ctx, api.EncodeU32(length))
	if err != nil {
		panic(err) // wazero returns it as the error of the module's call
	}
	if len(res) == 0 || api.DecodeU32(res[0]) == 0 {
		return invalid("cs_alloc answered no room for the %d bytes of the result", length)
	}
	ptr := api.DecodeU32(res[0])
	if !mem.Write(ptr, data) {
		return invalid("cs_alloc answered room out of the memory of the module (ptr %d, len %d)", ptr, length)
	}
	mem.WriteUint32Le(out, ptr)
	mem.WriteUint32Le(out+4, length)
	return nil
}

// lastError implements cs_last_error(out) -> status: the last failure of a
// host call in this invocation, as JSON {code, message, retryable}, or
// StatusNone when no call failed yet. A call that succeeds leaves it, as
// errno does, and cs_last_error does not change it, even when it fails.
func (b *hostBridge) lastError(ctx context.Context, mod api.Module, stack []uint64) {
	out := api.DecodeU32(stack[0])
	mem := mod.Memory()
	if openResult(mem, out) != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	last := b.lastFailure()
	if last == nil {
		stack[0] = status(StatusNone)
		return
	}
	raw, err := json.Marshal(last)
	if err == nil {
		err = b.give(b.withCallContext(ctx), mem, out, raw)
	}
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	stack[0] = status(StatusOK)
}
