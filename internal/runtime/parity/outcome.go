package parity

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"

	"github.com/osvaldoandrade/sous/internal/runtime"
)

// Outcome is what an invocation came to, in the terms every runtime must
// agree on for the same fixture: its status and the code it resolved to;
// the type of its error, the code the function chose and its word on
// retrying; the status, headers and body of its response, the body decoded
// when it is JSON; and the lines of its log. The message of an error is
// left out: each runtime words its own failures.
type Outcome struct {
	Status       string            `json:"status"`
	ResolvedCode string            `json:"resolvedCode,omitempty"`
	ErrorType    string            `json:"errorType,omitempty"`
	ErrorCode    string            `json:"errorCode,omitempty"`
	Retryable    *bool             `json:"retryable,omitempty"`
	StatusCode   int               `json:"statusCode,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	Body         any               `json:"body,omitempty"`
	Logs         []string          `json:"logs"`
}

// OutcomeOf is the outcome of out.
func OutcomeOf(out runtime.ExecutionOutput) Outcome {
	o := Outcome{Status: out.Status, ResolvedCode: string(out.ResolvedCode), Logs: logsOf(out)}
	if out.Error != nil {
		o.ErrorType, o.ErrorCode, o.Retryable = out.Error.Type, out.Error.Code, out.Error.Retryable
	}
	if out.Result != nil {
		o.StatusCode, o.Headers = out.Result.StatusCode, out.Result.Headers
		var decoded any
		if out.Result.IsBase64Encoded || json.Unmarshal([]byte(out.Result.Body), &decoded) != nil {
			o.Body = out.Result.Body
		} else {
			o.Body = decoded
		}
	}
	return o
}

// Differences names the fields in which o and other differ, with both
// values, in order.
func (o Outcome) Differences(other Outcome) []string {
	var out []string
	mine, theirs := fields(o), fields(other)
	for _, name := range sortedNames(mine) {
		if !reflect.DeepEqual(mine[name], theirs[name]) {
			out = append(out, fmt.Sprintf("%s: %v != %v", name, mine[name], theirs[name]))
		}
	}
	return out
}

// fields is o as JSON values by field, so that a number of Go and the same
// number decoded from JSON compare equal.
func fields(o Outcome) map[string]any {
	raw, err := json.Marshal(o)
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{"error": err.Error()}
	}
	for _, name := range []string{"status", "resolvedCode", "errorType", "errorCode", "retryable", "statusCode", "headers", "body", "logs"} {
		if _, ok := out[name]; !ok {
			out[name] = nil
		}
	}
	return out
}

func sortedNames(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
