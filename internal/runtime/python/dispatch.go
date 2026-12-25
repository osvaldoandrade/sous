package python

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// host is what the bridge serves a function from: the host of its
// invocation (runtime.Host), which checks each call against the manifest,
// confines it to the tenant and fails it with a typed error.
type host interface {
	Log(level string, value any)
	KVGet(ctx context.Context, key string) (string, bool, error)
	KVSet(ctx context.Context, key, value string, ttlSeconds int) error
	KVDel(ctx context.Context, key string) error
	KVIncr(ctx context.Context, key string, delta int64, ttlSeconds int) (int64, error)
	KVSetIf(ctx context.Context, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error)
	Publish(ctx context.Context, topic string, payload any) error
	Fetch(ctx context.Context, req rt.FetchRequest) (rt.FetchResponse, error)
	EnvGet(name string) (string, bool)
	EnvList() []string
	Heartbeat(ctx context.Context, details any) error
	Invoke(ctx context.Context, req rt.InvokeRequest) (rt.InvokeResponse, error)
	StartWorkflow(ctx context.Context, start domain.WorkflowStart) (domain.WorkflowRun, error)
	SignalWorkflow(ctx context.Context, signal domain.WorkflowSignal) error
	SignalWithStartWorkflow(ctx context.Context, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error)
	QueryWorkflow(ctx context.Context, query domain.WorkflowQuery) ([]byte, error)
	CancelWorkflow(ctx context.Context, cancel domain.WorkflowCancel) error
	TerminateWorkflow(ctx context.Context, terminate domain.WorkflowTerminate) error
	DescribeWorkflow(ctx context.Context, run domain.WorkflowRef) (domain.WorkflowDescription, error)
	WorkflowResult(ctx context.Context, req rt.WorkflowResultRequest) ([]byte, error)
}

// The arguments of the host calls, as the cs module of the interpreter sends
// them. A value is any JSON. The calls of the workflow API of Cadence take
// the types of the domain, whose members are those of the host contract.
type (
	keyArgs struct {
		Key string `json:"key"`
	}
	setArgs struct {
		Key        string          `json:"key"`
		Value      json.RawMessage `json:"value"`
		TTLSeconds int             `json:"ttlSeconds"`
	}
	incrArgs struct {
		Key string `json:"key"`
		// By is 1 when the call leaves it out.
		By         *int64 `json:"by"`
		TTLSeconds int    `json:"ttlSeconds"`
	}
	setIfArgs struct {
		Key      string          `json:"key"`
		Value    json.RawMessage `json:"value"`
		IfAbsent bool            `json:"ifAbsent"`
		// Equals is nil when the call leaves it out, and the JSON null
		// when the value expected is null.
		Equals     json.RawMessage `json:"equals"`
		TTLSeconds int             `json:"ttlSeconds"`
	}
	publishArgs struct {
		Topic   string          `json:"topic"`
		Payload json.RawMessage `json:"payload"`
	}
	envArgs struct {
		Name string `json:"name"`
	}
	heartbeatArgs struct {
		Details json.RawMessage `json:"details"`
	}
	invokeArgs struct {
		Ref       string          `json:"ref"`
		Event     json.RawMessage `json:"event"`
		TimeoutMS int             `json:"timeoutMs"`
	}
)

// dispatch makes the host call op of a function with args, the arguments it
// sent, under ctx, and returns what the call answers, to be sent as JSON.
// Arguments the call cannot take, and an op that is not a host call, fail
// with CS_VALIDATION_FAILED, as an argument the host refuses does.
func dispatch(ctx context.Context, h host, op string, args json.RawMessage) (any, error) {
	switch op {
	case "kv.get":
		return withArgs(op, args, func(a keyArgs) (any, error) { return kvGet(ctx, h, a.Key) })
	case "kv.set":
		return withArgs(op, args, func(a setArgs) (any, error) {
			return nil, h.KVSet(ctx, a.Key, stored(a.Value), a.TTLSeconds)
		})
	case "kv.del":
		return withArgs(op, args, func(a keyArgs) (any, error) { return nil, h.KVDel(ctx, a.Key) })
	case "kv.incr":
		return withArgs(op, args, func(a incrArgs) (any, error) {
			by := int64(1)
			if a.By != nil {
				by = *a.By
			}
			return h.KVIncr(ctx, a.Key, by, a.TTLSeconds)
		})
	case "kv.setIf":
		return withArgs(op, args, func(a setIfArgs) (any, error) {
			cond := domain.KVCondition{Absent: a.IfAbsent}
			if a.Equals != nil {
				expected := stored(a.Equals)
				cond.Equals = &expected
			}
			return h.KVSetIf(ctx, a.Key, stored(a.Value), cond, a.TTLSeconds)
		})
	case "codeq.publish":
		return withArgs(op, args, func(a publishArgs) (any, error) {
			return nil, h.Publish(ctx, a.Topic, decoded(a.Payload))
		})
	case "http.fetch":
		return withArgs(op, args, func(req rt.FetchRequest) (any, error) { return h.Fetch(ctx, req) })
	case "env.get":
		return withArgs(op, args, func(a envArgs) (any, error) {
			if value, ok := h.EnvGet(a.Name); ok {
				return value, nil
			}
			return nil, nil
		})
	case "env.list":
		return h.EnvList(), nil
	case "cadence.heartbeat":
		return withArgs(op, args, func(a heartbeatArgs) (any, error) {
			return nil, h.Heartbeat(ctx, decoded(a.Details))
		})
	case "invoke":
		return withArgs(op, args, func(a invokeArgs) (any, error) {
			return h.Invoke(ctx, rt.InvokeRequest{Ref: a.Ref, Event: decoded(a.Event), TimeoutMS: a.TimeoutMS})
		})
	}
	if call, ok := workflowCalls(ctx, h)[op]; ok {
		return call(op, args)
	}
	return nil, cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("%q is not a host call", op))
}

// workflowCalls are the calls of the workflow API of Cadence, by op, each
// made with the arguments the function sent.
func workflowCalls(ctx context.Context, h host) map[string]func(op string, args json.RawMessage) (any, error) {
	return map[string]func(string, json.RawMessage) (any, error){
		"cadence.startWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowStart) (any, error) { return h.StartWorkflow(ctx, a) })
		},
		"cadence.signalWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowSignal) (any, error) { return nil, h.SignalWorkflow(ctx, a) })
		},
		"cadence.signalWithStartWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowSignalWithStart) (any, error) { return h.SignalWithStartWorkflow(ctx, a) })
		},
		"cadence.queryWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowQuery) (any, error) { return payloadOf(h.QueryWorkflow(ctx, a)) })
		},
		"cadence.cancelWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowCancel) (any, error) { return nil, h.CancelWorkflow(ctx, a) })
		},
		"cadence.terminateWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowTerminate) (any, error) { return nil, h.TerminateWorkflow(ctx, a) })
		},
		"cadence.describeWorkflow": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a domain.WorkflowRef) (any, error) { return h.DescribeWorkflow(ctx, a) })
		},
		"cadence.workflowResult": func(op string, args json.RawMessage) (any, error) {
			return withArgs(op, args, func(a rt.WorkflowResultRequest) (any, error) { return payloadOf(h.WorkflowResult(ctx, a)) })
		},
	}
}

// payloadOf is raw, what a workflow answered, as the function gets it: the
// JSON it is, or a string when it is not JSON, as a client that does not
// write JSON may have answered, as kv.get reads a stored value; nil, None in
// the function, when it answered nothing.
func payloadOf(raw []byte, err error) (any, error) {
	if err != nil || len(raw) == 0 {
		return nil, err
	}
	if json.Valid(raw) {
		return json.RawMessage(raw), nil
	}
	return string(raw), nil
}

// withArgs decodes args into the arguments of op and makes the call with
// them. An argument of another type than the call takes fails the call.
func withArgs[A any](op string, args json.RawMessage, call func(A) (any, error)) (any, error) {
	var a A
	if len(bytes.TrimSpace(args)) > 0 {
		if err := json.Unmarshal(args, &a); err != nil {
			return nil, cserrors.Wrap(cserrors.CSValidationFailed, "the arguments of "+op+" cannot be read", err)
		}
	}
	return call(a)
}

// kvGet is the value of key: the JSON it is stored as, or a string when what
// is stored is not JSON, as a cs-wasm module may store; nil when the key has
// none.
func kvGet(ctx context.Context, h host, key string) (any, error) {
	value, found, err := h.KVGet(ctx, key)
	if err != nil || !found {
		return nil, err
	}
	if json.Valid([]byte(value)) {
		return json.RawMessage(value), nil
	}
	return value, nil
}

// decoded is raw, a JSON value of the function, decoded with its numbers as
// they were written; nil when the function sent none.
func decoded(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if dec.Decode(&value) != nil {
		return nil
	}
	return value
}

// stored is raw, a JSON value of the function, as every runtime stores a
// value and compares one: compact, with the keys of objects in order and
// numbers as they were written (runtime.JSONString).
func stored(raw json.RawMessage) string {
	return rt.JSONString(decoded(raw))
}

// logValue is what a line of the log holds: the value the function logged,
// or the values it logged joined by spaces, each a string as it is and
// anything else as JSON, as the host writes one value (runtime.LogLine).
func logValue(values []json.RawMessage) any {
	if len(values) == 1 {
		return decoded(values[0])
	}
	parts := make([]string, len(values))
	for i, raw := range values {
		value := decoded(raw)
		if text, ok := value.(string); ok {
			parts[i] = text
		} else {
			parts[i] = rt.JSONString(value)
		}
	}
	return strings.Join(parts, " ")
}

// callErrorOf is the typed error of a host call that failed with err, as
// every runtime gives it: the code of the platform (runtime.HostErrorCode),
// what happened without the code, and whether making the call again may
// succeed (runtime.HostCallRetryable); and, for a call of cs.invoke whose
// function failed on purpose, the failure that function chose.
func callErrorOf(err error) *callError {
	code := rt.HostErrorCode(err)
	failed := &callError{
		Code:      string(code),
		Message:   strings.TrimPrefix(err.Error(), string(code)+": "),
		Retryable: rt.HostCallRetryable(code),
	}
	var chosen *rt.FunctionError
	if errors.As(err, &chosen) {
		failed.FunctionError = &rt.FunctionError{Code: chosen.Code, Message: chosen.Message, Retryable: chosen.Retryable}
	}
	return failed
}

// callError is the typed error of a host call as the function gets it, the
// cs.HostError it raises: the code of the platform, what happened and
// whether making the call again may succeed.
type callError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	// FunctionError is the failure a function that cs.invoke called chose,
	// when it chose one.
	FunctionError *rt.FunctionError `json:"functionError,omitempty"`
}
