package runtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// FunctionInvoker runs a function that another function calls with cs.invoke,
// and waits for its outcome. The runtime package declares it; the invoker
// implements it over the executor that runs every other invocation, and a
// process that runs a function reaches the invoker's through the worker.
type FunctionInvoker interface {
	// InvokeFunction runs call for caller, the invocation of the function
	// that makes it, in the tenant of caller, and returns the outcome of the
	// called function, which may have failed. An error means the function
	// did not run: it was not found, the chain of calls is too deep, or the
	// invoker had no room for it.
	InvokeFunction(ctx context.Context, caller domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error)
}

// MaxInvokeEventBytes bounds the event of a call of cs.invoke, encoded as
// JSON: the largest body the HTTP gateway takes by default.
const MaxInvokeEventBytes = 6 << 20

// InvokeRequest is a call of cs.invoke as a runtime hands it to the host:
// the ref of the function, the event, and a timeout shorter than the called
// function's own. cs-wasm modules pass it as JSON.
type InvokeRequest struct {
	// Ref is [namespace/]function[@alias|@version] (domain.ParseCallRef).
	Ref   string `json:"ref"`
	Event any    `json:"event,omitempty"`
	// TimeoutMS, when positive, shortens the timeout of the called function.
	TimeoutMS int `json:"timeoutMs,omitempty"`
}

// InvokeResponse is what cs.invoke answers: what the called function
// answered, under the response rule, and the activation that ran it.
type InvokeResponse struct {
	ActivationID    string            `json:"activationId"`
	StatusCode      int               `json:"statusCode"`
	Headers         map[string]string `json:"headers"`
	Body            string            `json:"body"`
	IsBase64Encoded bool              `json:"isBase64Encoded"`
}

// Text returns the body as text, decoded from base64 when it is base64.
func (r InvokeResponse) Text() (string, error) {
	if !r.IsBase64Encoded {
		return r.Body, nil
	}
	decoded, err := base64.StdEncoding.DecodeString(r.Body)
	if err != nil {
		return "", cserrors.Wrap(cserrors.CSValidationFailed, "the body of the answer is not base64", err)
	}
	return string(decoded), nil
}

// JSON returns the body decoded from JSON, and nil for an empty body: a
// function that answered nothing.
func (r InvokeResponse) JSON() (any, error) {
	text, err := r.Text()
	if err != nil || text == "" {
		return nil, err
	}
	var value any
	if err := json.Unmarshal([]byte(text), &value); err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "the body of the answer is not JSON", err)
	}
	return value, nil
}

// Invoke calls the function req names, a function of the tenant of the
// invocation that the manifest lists under capabilities.invoke, and returns
// what it answered.
//
// The ref and the timeout are read, the call is checked against the
// manifest and the event is encoded as JSON before the invoker is asked, so
// that a call that cannot be made never reaches it. A called function that
// failed fails the call with CS_INVOKE_FAILED, carrying the code and the word
// on retrying of a failure it chose (FunctionError); one that ran out of
// time fails it with CS_RUNTIME_TIMEOUT. A call the invoker refused fails
// with the invoker's error.
func (h *Host) Invoke(ctx context.Context, req InvokeRequest) (InvokeResponse, error) {
	namespace, ref, err := domain.ParseCallRef(req.Ref, h.request.Namespace)
	if err != nil {
		return InvokeResponse{}, err
	}
	if !h.caps.Invoke.Allows(h.request.Namespace, namespace, ref.Function) {
		return InvokeResponse{}, cserrors.New(cserrors.CSRuntimeCapDenied,
			fmt.Sprintf("cs.invoke: %s/%s is not one of the functions of capabilities.invoke", namespace, ref.Function))
	}
	if req.TimeoutMS < 0 {
		return InvokeResponse{}, cserrors.New(cserrors.CSValidationFailed, "cs.invoke: timeoutMs must not be negative")
	}
	event, err := invokeEvent(req.Event)
	if err != nil {
		return InvokeResponse{}, err
	}
	if h.services.Invoker == nil {
		return InvokeResponse{}, cserrors.New(cserrors.CSInvokerUnavailable, "cs.invoke: this runtime does not reach an invoker")
	}
	call := domain.FunctionCall{Namespace: namespace, Ref: ref, Event: event, TimeoutMS: req.TimeoutMS}
	result, err := h.services.Invoker.InvokeFunction(ctx, h.request, call)
	if err != nil {
		// The function did not run: an error without a code is the
		// invoker's, which could not be reached or given the function.
		return InvokeResponse{}, callFailure(err, cserrors.CSInvokerUnavailable, "cs.invoke")
	}
	return invokeOutcome(calledName(namespace, ref), result)
}

// invokeEvent is event as the called function gets it: encoded as JSON and
// decoded again, as an event a caller of the API sends. An event that has no
// JSON form, or whose JSON is larger than MaxInvokeEventBytes, is refused.
func invokeEvent(event any) (any, error) {
	if event == nil {
		return nil, nil
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "cs.invoke: the event is not JSON", err)
	}
	if len(raw) > MaxInvokeEventBytes {
		return nil, cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("cs.invoke: the event is %d bytes of JSON, more than %d", len(raw), MaxInvokeEventBytes))
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "cs.invoke: the event is not JSON", err)
	}
	return decoded, nil
}

// calledName names the function a call named, as its errors do.
func calledName(namespace string, ref domain.Ref) string {
	name := namespace + "/" + ref.Function
	switch {
	case ref.Alias != "":
		return name + "@" + ref.Alias
	case ref.Version > 0:
		return fmt.Sprintf("%s@%d", name, ref.Version)
	}
	return name
}

// invokeOutcome is what a call of the function named name answers, given the
// outcome of that function.
func invokeOutcome(name string, result domain.InvocationResult) (InvokeResponse, error) {
	switch result.Status {
	case "success":
		resp := InvokeResponse{ActivationID: result.ActivationID, StatusCode: 200, Headers: map[string]string{}}
		if res := result.Result; res != nil {
			resp.StatusCode, resp.Body, resp.IsBase64Encoded = res.StatusCode, res.Body, res.IsBase64Encoded
			for k, v := range res.Headers {
				resp.Headers[k] = v
			}
		}
		return resp, nil
	case "timeout":
		return InvokeResponse{}, cserrors.Wrap(cserrors.CSRuntimeTimeout,
			fmt.Sprintf("cs.invoke: %s did not finish by its deadline (activation %s)", name, result.ActivationID), failureOf(result))
	default:
		return InvokeResponse{}, cserrors.Wrap(cserrors.CSInvokeFailed,
			fmt.Sprintf("cs.invoke: %s failed (activation %s)", name, result.ActivationID), failureOf(result))
	}
}

// failureOf is how the called function failed: the failure it chose, with its
// code and its word on retrying, or the type and the message of the failure
// the platform detected.
func failureOf(result domain.InvocationResult) error {
	failure := result.Error
	if failure == nil {
		return errors.New("the function failed and said nothing")
	}
	if failure.Code != "" {
		return fmt.Errorf("%s: %w", failure.Code, &FunctionError{Code: failure.Code, Message: failure.Message, Retryable: failure.Retryable})
	}
	return fmt.Errorf("%s: %s", failure.Type, failure.Message)
}
