package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// toResponse is the response a handler answered with: an object is read as
// a response, undefined and null as an empty 200, and anything else becomes
// the JSON body of a 200.
func toResponse(rt *goja.Runtime, resolved goja.Value) (*domain.FunctionResponse, error) {
	if goja.IsUndefined(resolved) || goja.IsNull(resolved) {
		return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: ""}, nil
	}

	if obj := resolved.ToObject(rt); obj != nil && obj.ClassName() == "Object" {
		exported := resolved.Export()
		raw, err := json.Marshal(exported)
		if err != nil {
			return nil, err
		}
		var res domain.FunctionResponse
		if err := json.Unmarshal(raw, &res); err != nil {
			return nil, err
		}
		if res.StatusCode == 0 {
			res.StatusCode = 200
		}
		if res.Headers == nil {
			res.Headers = map[string]string{}
		}
		return &res, nil
	}

	body := JSONString(resolved.Export())
	return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: body}, nil
}

// awaitValue is what val settles to: val itself, or the outcome of the
// promise it is. A promise still pending once the handler returned cannot
// settle any more, since nothing runs the event loop after it.
func (r *Runner) awaitValue(ctx context.Context, rt *goja.Runtime, val goja.Value) (goja.Value, error) {
	prom, ok := val.Export().(*goja.Promise)
	if !ok {
		return val, nil
	}
	if prom.State() == goja.PromiseStatePending {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			return nil, fmt.Errorf("pending promise is not supported")
		}
	}
	if prom.State() == goja.PromiseStateRejected {
		// Export() for JS Error objects tends to lose the meaningful message (often ends up as an empty map),
		// so prefer extracting stack/message/name or falling back to JS stringification.
		reason := prom.Result()
		return nil, &jsError{message: formatPromiseRejection(rt, reason), cause: hostError(reason)}
	}
	return prom.Result(), nil
}

// jsError is what the function threw, or rejected with, read into Go: its
// text, and the error of a host function it let through, so that it is
// classified as it would be had the function not caught it, or not been
// async. Reading it calls nothing in the runtime.
type jsError struct {
	message string
	cause   error
}

func (e *jsError) Error() string { return e.message }

func (e *jsError) Unwrap() error { return e.cause }

// unreadableThrow is the text of a thrown value whose own code throws when
// it is read.
const unreadableThrow = "the function threw a value that cannot be read"

// settle reads an error goja returned while the function's interrupt still
// holds. The text of a thrown value comes from the value itself, by its
// toString or a getter, which may throw, or run until the deadline; read
// later, outside the runtime, it could end the process or never return.
// What settle returns calls nothing in the runtime.
func settle(rt *goja.Runtime, err error) error {
	var thrown *goja.Exception
	if !errors.As(err, &thrown) {
		return err
	}
	read := &jsError{message: unreadableThrow}
	// A value whose reading throws keeps what was read before.
	_ = rt.Try(func() { read.message = err.Error() })
	_ = rt.Try(func() { read.cause = errors.Unwrap(thrown) })
	return read
}

// hostError is the Go error a host function threw, when reason is the error
// object goja made of it (a GoError), or nil. Only a host function can put a
// Go error in a JS value.
func hostError(reason goja.Value) error {
	obj, ok := reason.(*goja.Object)
	if !ok {
		return nil
	}
	value := obj.Get("value")
	if value == nil {
		return nil
	}
	err, _ := value.Export().(error)
	return err
}

// formatPromiseRejection is the text of what a promise was rejected with.
func formatPromiseRejection(rt *goja.Runtime, reason goja.Value) string {
	isNilish := func(v goja.Value) bool {
		return v == nil || goja.IsUndefined(v) || goja.IsNull(v)
	}

	if isNilish(reason) {
		return "promise rejected"
	}

	// Error-like objects: prefer stack, then name/message.
	if obj := reason.ToObject(rt); obj != nil {
		stack := obj.Get("stack")
		if !isNilish(stack) {
			if s := strings.TrimSpace(stack.String()); s != "" && s != "[object Object]" && s != "undefined" {
				return s
			}
		}

		msg := obj.Get("message")
		if !isNilish(msg) {
			m := strings.TrimSpace(msg.String())
			if m != "" && m != "[object Object]" && m != "undefined" {
				name := obj.Get("name")
				if !isNilish(name) {
					n := strings.TrimSpace(name.String())
					if n != "" && n != "[object Object]" && n != "undefined" {
						return fmt.Sprintf("%s: %s", n, m)
					}
				}
				return m
			}
		}
	}

	// JS stringification is usually meaningful for errors ("Error: boom").
	if s := strings.TrimSpace(reason.String()); s != "" && s != "[object Object]" && s != "undefined" {
		return s
	}

	// Last resort: JSON encoding of the exported value.
	exported := reason.Export()
	if exported == nil {
		return "promise rejected"
	}
	if raw, err := json.Marshal(exported); err == nil && len(raw) > 0 {
		return string(raw)
	}
	return fmt.Sprintf("%v", exported)
}
