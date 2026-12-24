package python

import (
	"encoding/json"
	"errors"
	"fmt"
)

// The types of the messages of the bridge. The interpreter loads function.py
// and says it is ready; the runner sends it a request; the interpreter calls
// the handler, makes the host calls of the function and logs its lines while
// it runs, and answers the request with the handler's value or its failure.
// The runner then closes its side, which ends the interpreter, or, when it
// keeps the interpreter, sends it the next request: the requests of one
// interpreter are numbered from 1.
const (
	// frameReady: the interpreter loaded function.py and found its handler.
	frameReady = "ready"
	// frameCall: a host call, numbered by the interpreter; the runner
	// answers it with frameAnswer and the same number.
	frameCall = "call"
	// frameLog: a line of the function's log.
	frameLog = "log"
	// frameResult: what the handler returned for a request.
	frameResult = "result"
	// frameError: how a request failed, or, numbered 0, why function.py
	// could not be loaded.
	frameError = "error"
)

// The kinds of failure of a request.
const (
	// failedFunction: the function raised cs.CsError, a failure it chose.
	failedFunction = "function"
	// failedHost: the function let through the cs.HostError of a host
	// call, which names the call.
	failedHost = "host"
	// failedException: the function raised anything else, or function.py
	// could not be loaded or has no handler.
	failedException = "exception"
	// failedAnswer: what the handler returned cannot be sent as JSON.
	failedAnswer = "answer"
)

// errMalformed is a frame that is not a message of the bridge.
var errMalformed = errors.New("the frame is not a message of the bridge")

// message is a frame of the interpreter, decoded. Which fields it has depends
// on its type.
type message struct {
	Type string `json:"type"`
	// ID numbers a call, or the request a result or an error answers.
	ID uint64 `json:"id"`
	// Op and Args are the host call and its arguments.
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args"`
	// Level and Values are a line of the log.
	Level  string            `json:"level"`
	Values []json.RawMessage `json:"values"`
	// Value is what the handler returned: nil when the frame has none.
	Value json.RawMessage `json:"value"`
	// Error is how the request failed.
	Error *requestFailure `json:"error"`
	// Used is the processor time the interpreter had used when it answered,
	// in seconds, and Spent what of it went to the request, as the
	// interpreter measured them. They count only where the runner has no
	// clock of its own (session.use): the function can change them.
	Used  float64 `json:"used"`
	Spent float64 `json:"spent"`
}

// requestFailure is how a request failed, as the interpreter reports it.
type requestFailure struct {
	Kind string `json:"kind"`
	// Call is the host call whose error the function let through.
	Call uint64 `json:"call"`
	// Code and Retryable are those of a cs.CsError.
	Code      string `json:"code"`
	Retryable *bool  `json:"retryable"`
	// Message is what the function said, or the traceback of what it
	// raised.
	Message string `json:"message"`
}

// decodeMessage decodes raw, a frame of the interpreter. Bytes that are not
// one message of a type the interpreter sends fail with errMalformed.
func decodeMessage(raw []byte) (message, error) {
	var m message
	if err := json.Unmarshal(raw, &m); err != nil {
		return message{}, fmt.Errorf("%w: %w", errMalformed, err)
	}
	switch m.Type {
	case frameReady, frameCall, frameLog, frameResult:
		return m, nil
	case frameError:
		if m.Error == nil {
			return message{}, fmt.Errorf("%w: an error without its failure", errMalformed)
		}
		switch m.Error.Kind {
		case failedFunction, failedHost, failedException, failedAnswer:
			return m, nil
		}
		return message{}, fmt.Errorf("%w: a failure of kind %q", errMalformed, m.Error.Kind)
	}
	return message{}, fmt.Errorf("%w: a message of type %q", errMalformed, m.Type)
}
