package runtime

import (
	"errors"
	"strings"

	"github.com/dop251/goja"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The symbols under which a cs-js runtime keeps what CsError needs out of
// the way of the function: on the global object, the prototype of CsError,
// which the host calls give the errors they throw; on each CsError, the Go
// error it fails the function with. A function may find a symbol with
// Object.getOwnPropertySymbols, but cannot replace what it keys, which is
// neither writable nor configurable. A symbol holds no state.
var (
	csErrorPrototypeKey = goja.NewSymbol("cs.CsError.prototype")
	csErrorCauseKey     = goja.NewSymbol("cs.CsError.cause")
)

// errorCause holds the Go error of a CsError. It has no exported field, so a
// function that reaches it sees nothing of the error and can change nothing.
type errorCause struct{ err error }

// bindErrors installs CsError, the class a function fails with a code of
// its own with, as a global and as cs.CsError:
//
//	throw new CsError("ORDER_MISSING", "no such order", { retryable: false })
//
// A CsError is an Error whose name is CsError, with the own fields code and
// retryable, which cannot be changed once it is made; it fails the
// invocation with the FunctionError it carries. The host calls of the
// runtime throw CsErrors too, with the code of the platform (see throw).
func bindErrors(rt *goja.Runtime, csObj *goja.Object) error {
	errorCtor, ok := rt.Get("Error").(*goja.Object)
	if !ok {
		return errors.New("the runtime has no Error")
	}
	var proto *goja.Object
	ctor, ok := rt.ToValue(func(call goja.ConstructorCall) *goja.Object {
		return newCsError(rt, errorCtor, proto, call)
	}).(*goja.Object)
	if !ok {
		return errors.New("CsError is not an object")
	}
	proto, ok = ctor.Get("prototype").(*goja.Object)
	if !ok {
		return errors.New("CsError has no prototype")
	}
	steps := []func() error{
		func() error { return proto.SetPrototype(errorCtor.Get("prototype").ToObject(rt)) },
		func() error {
			return proto.DefineDataProperty("name", rt.ToValue("CsError"), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE)
		},
		func() error { return ctor.SetPrototype(errorCtor) },
		func() error {
			return ctor.DefineDataProperty("name", rt.ToValue("CsError"), goja.FLAG_FALSE, goja.FLAG_TRUE, goja.FLAG_FALSE)
		},
		func() error {
			return ctor.DefineDataProperty("prototype", proto, goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_FALSE)
		},
		func() error {
			return rt.GlobalObject().DefineDataProperty("CsError", ctor, goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE)
		},
		func() error {
			return rt.GlobalObject().DefineDataPropertySymbol(csErrorPrototypeKey, proto, goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_FALSE)
		},
		func() error { return csObj.Set("CsError", ctor) },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

// newCsError makes the CsError of new CsError(code, message, options), or
// of a subclass of it. A code a function may not choose, or a word on
// retrying that is not a boolean, throws CS_VALIDATION_FAILED instead.
func newCsError(rt *goja.Runtime, errorCtor, proto *goja.Object, call goja.ConstructorCall) *goja.Object {
	code, isString := call.Argument(0).Export().(string)
	if !isString {
		throw(rt, cserrors.New(cserrors.CSValidationFailed, "the code of a CsError is a string"))
	}
	retryable, err := retryableOption(call.Argument(2))
	if err != nil {
		throw(rt, err)
	}
	var chosen *FunctionError
	if err := NewFunctionError(code, "", retryable); !errors.As(err, &chosen) {
		throw(rt, err)
	}
	// The Error constructor reads the message and the cause, and gives the
	// error the stack of where it was made.
	obj, err := rt.New(errorCtor, call.Argument(1), call.Argument(2))
	if err != nil {
		panic(err)
	}
	chosen.Message = obj.Get("message").String()
	// Called with new, This has the prototype of the class new named, which
	// may be a subclass; called without, it has none to give.
	if call.NewTarget != nil && call.This != nil && call.This.Prototype() != nil {
		proto = call.This.Prototype()
	}
	if err := obj.SetPrototype(proto); err != nil {
		panic(err)
	}
	setCsErrorFields(rt, obj, code, retryable, chosen)
	return obj
}

// retryableOption is the retryable of the options of a CsError: nil when it
// says nothing, and a failure when it says something that is not a boolean.
func retryableOption(arg goja.Value) (*bool, error) {
	options, ok := arg.(*goja.Object)
	if !ok {
		return nil, nil
	}
	value := options.Get("retryable")
	if !present(value) {
		return nil, nil
	}
	retryable, isBool := value.Export().(bool)
	if !isBool {
		return nil, cserrors.New(cserrors.CSValidationFailed, "the retryable of a CsError is true or false")
	}
	return &retryable, nil
}

// setCsErrorFields gives obj the code and the word on retrying of a CsError,
// which a function can read and not change, and the Go error it fails the
// invocation with.
func setCsErrorFields(rt *goja.Runtime, obj *goja.Object, code string, retryable *bool, cause error) {
	steps := []func() error{
		func() error {
			return obj.DefineDataProperty("code", rt.ToValue(code), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_TRUE)
		},
		func() error {
			if retryable == nil {
				return nil
			}
			return obj.DefineDataProperty("retryable", rt.ToValue(*retryable), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_TRUE)
		},
		func() error {
			return obj.DefineDataPropertySymbol(csErrorCauseKey, rt.ToValue(&errorCause{err: cause}), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_FALSE)
		},
	}
	for _, step := range steps {
		if err := step(); err != nil {
			panic(err)
		}
	}
}

// throw fails the host call of a cs-js function with err, as a CsError the
// function may catch: its code is the platform's (HostErrorCode), retryable
// what the contract says of the code, and its message "CODE: what
// happened". The Go error stays on the CsError, so that one the function
// lets through, or throws again, is classified as err is (Classify). In a
// runtime without CsError the error is goja's GoError, which holds err too.
func throw(rt *goja.Runtime, err error) {
	panic(hostCsError(rt, err))
}

// hostCsError is the CsError of err, the failure of a host call.
func hostCsError(rt *goja.Runtime, err error) *goja.Object {
	obj := rt.NewGoError(err)
	proto, ok := rt.GlobalObject().GetSymbol(csErrorPrototypeKey).(*goja.Object)
	if !ok {
		return obj
	}
	code := HostErrorCode(err)
	text := err.Error()
	if prefix := string(code) + ": "; !strings.HasPrefix(text, prefix) {
		text = prefix + text
	}
	steps := []func() error{
		func() error { return obj.Delete("value") },
		func() error { return obj.SetPrototype(proto) },
		func() error {
			return obj.DefineDataProperty("message", rt.ToValue(text), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE)
		},
	}
	for _, step := range steps {
		if err := step(); err != nil {
			panic(err)
		}
	}
	var retryable *bool
	if word, listed := HostCallErrorCodes()[code]; listed {
		retryable = &word
	}
	setCsErrorFields(rt, obj, string(code), retryable, err)
	return obj
}

// causeOf is the Go error a CsError fails the function with, when v is one,
// or nil. Reading it may run code of the function, as a getter of an object
// that only looks like one; the caller holds the interrupt of the runtime.
func causeOf(v goja.Value) error {
	obj, ok := v.(*goja.Object)
	if !ok {
		return nil
	}
	held := obj.GetSymbol(csErrorCauseKey)
	if held == nil {
		return nil
	}
	if cause, ok := held.Export().(*errorCause); ok {
		return cause.err
	}
	return nil
}
