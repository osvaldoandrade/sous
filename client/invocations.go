package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// The modes of an invocation through the control plane.
const (
	modeSync  = "sync"
	modeAsync = "async"
)

const (
	// maxHold is the longest a GET of an activation with ?wait= is held: the
	// server cuts a longer wait to it.
	maxHold = 60 * time.Second
	// minHold is the shortest wait asked for.
	minHold = time.Second
	// holdMargin is left between the hold of a request and the deadline of
	// its context or the timeout of the HTTP client, for the answer to come
	// back.
	holdMargin = 2 * time.Second
	// The pauses between two reads of an activation that the server answered
	// at once, without holding them.
	minPollPause = 100 * time.Millisecond
	maxPollPause = 2 * time.Second
)

// InvocationsService runs the functions of the client's namespace.
type InvocationsService struct{ c *Client }

// Sync runs a function now and returns its outcome: POST
// .../functions/{name}:invoke in mode sync. A function that ran and failed is
// no error: the result has its Status, error or timeout, and its Error. A
// function that does not end by its deadline is an *APIError
// CS_RUNTIME_TIMEOUT with status 504. A nil event is sent as {}.
func (s *InvocationsService) Sync(ctx context.Context, function string, ref api.InvokeRef, event any, opts ...CallOption) (api.InvokeResult, error) {
	var out api.InvokeResult
	err := s.invoke(ctx, function, ref, modeSync, event, &out, opts)
	return out, err
}

// Async queues a run of a function and returns at once with the ID of its
// activation: POST .../functions/{name}:invoke in mode async, answered 202.
// Wait waits for the activation to end. A nil event is sent as {}.
func (s *InvocationsService) Async(ctx context.Context, function string, ref api.InvokeRef, event any, opts ...CallOption) (api.InvokeQueued, error) {
	var out api.InvokeQueued
	err := s.invoke(ctx, function, ref, modeAsync, event, &out, opts)
	return out, err
}

func (s *InvocationsService) invoke(ctx context.Context, function string, ref api.InvokeRef, mode string, event, out any, opts []CallOption) error {
	path, err := s.c.namespacePath("/functions/%s:invoke", function)
	if err != nil {
		return err
	}
	if event == nil {
		event = json.RawMessage("{}")
	}
	req := api.InvokeAPIRequest{Ref: ref, Mode: mode, Event: event}
	return s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, req, out, opts)
}

// Wait reads the activation until it is final, success, error or timeout, or
// until ctx ends: GET .../activations/{activation_id} with ?wait=, repeated.
// Each request is held up to 60 seconds, less when ctx or the timeout of the
// HTTP client ends sooner. When ctx ends first, Wait returns the activation
// as it last read it, with the error of ctx.
func (s *InvocationsService) Wait(ctx context.Context, activationID string, opts ...CallOption) (api.Activation, error) {
	pause := minPollPause
	var activation api.Activation
	for {
		started := s.c.t.now()
		read, err := s.c.Activations.wait(ctx, activationID, s.c.hold(ctx, maxHold), opts)
		if err != nil {
			return activation, err
		}
		activation = read
		if final(activation.Status) {
			return activation, nil
		}
		// A server that answers at once, without holding the request, is not
		// asked again at once.
		if s.c.t.now().Sub(started) < minHold {
			if err := s.c.t.sleep(ctx, pause); err != nil {
				return activation, fmt.Errorf("sous: wait for activation %s: %w", activationID, err)
			}
			pause = min(2*pause, maxPollPause)
		} else {
			pause = minPollPause
		}
	}
}

// final reports whether the status of an activation does not change any more.
func final(status string) bool {
	return status != api.ActivationQueued && status != api.ActivationRunning
}

// hold is how long a request for an activation is held when want is asked
// for: maxHold at most. A wait that the deadline of ctx or the timeout of the
// HTTP client cuts is fitted within it, in whole seconds and minHold at
// least; one that neither cuts is asked as it is.
func (c *Client) hold(ctx context.Context, want time.Duration) time.Duration {
	hold := min(want, maxHold)
	fitted := hold
	if deadline, ok := ctx.Deadline(); ok {
		fitted = min(fitted, time.Until(deadline)-holdMargin)
	}
	if timeout := c.t.http.Timeout; timeout > 0 {
		fitted = min(fitted, timeout-holdMargin)
	}
	if fitted == hold {
		return hold
	}
	return max(fitted, minHold).Truncate(time.Second)
}

// WebRequest is a request to a function through the HTTP gateway.
type WebRequest struct {
	// Function is the name of the function, in the client's namespace.
	Function string
	// Ref is the version to run, as a number, or the alias that points to it.
	Ref string
	// Method is the HTTP method; GET when empty.
	Method string
	// Path is the rest of the path, below the function, which it receives in
	// rawPath. Its segments are escaped one by one, so its slashes stay. A
	// segment "." or ".." is refused: it would leave the function.
	Path string
	// Query is the query string the function receives.
	Query url.Values
	// Header are the headers of the request. The client sets Authorization
	// itself.
	Header http.Header
	// Body is the body of the request.
	Body []byte
}

// WebResponse is the answer of a function through the HTTP gateway: its
// status, its headers and its body, whatever the status.
type WebResponse struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	// Replayed says that the answer is the one stored for an earlier request
	// with the same Idempotency-Key: the function did not run again.
	Replayed bool
}

// HTTP sends a request to a function through the HTTP gateway, at
// /v1/web/{tenant}/{namespace}/{function}/{ref}/{path}, and returns the
// function's answer, whatever its status. An error of the gateway itself is an
// *APIError: the function could not run, or failed without an answer
// (CS_RUNTIME_EXCEPTION, CS_RUNTIME_MEMORY_LIMIT), or ran out of time
// (CS_RUNTIME_TIMEOUT).
//
// The gateway marks the answers of functions (api.HeaderAnswerFrom), so a
// function may answer in the error envelope of Sous. Without the mark, as from
// a gateway older than it, an answer is the gateway's only with a status of
// 400 or more, a JSON content type and an error envelope whose code starts
// with CS_. An answer of the function never renews a token.
//
// A request with an Idempotency-Key runs the function once, so the client
// may repeat it, whatever its method. Without a key only a GET or a HEAD is
// repeated: the function behind the other methods may not be idempotent. A
// request is repeated after a network failure that left it without a complete
// answer, and after the gateway's own 429 or 503; a
// status of the function is its answer, and never repeated. The answer to a
// HEAD has no body to tell the two apart, so a HEAD is repeated after a
// network failure alone.
func (s *InvocationsService) HTTP(ctx context.Context, req WebRequest, opts ...CallOption) (*WebResponse, error) {
	if s.c.tenant == "" {
		return nil, ErrNoTenant
	}
	path, err := pathf("/v1/web/%s/%s/%s/%s", s.c.tenant, s.c.namespace, req.Function, req.Ref)
	if err != nil {
		return nil, err
	}
	if req.Path != "" {
		below, err := subpath(req.Path)
		if err != nil {
			return nil, err
		}
		path += "/" + below
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	c := &call{method: method, gateway: true, web: true, path: path, query: req.Query, header: req.Header, body: req.Body}
	a, err := s.c.t.do(ctx, c, opts)
	if err != nil {
		return nil, err
	}
	return &WebResponse{
		StatusCode: a.status,
		Header:     a.header,
		Body:       a.body,
		Replayed:   a.header.Get("X-CS-Idempotency-Replay") == "1",
	}, nil
}

// waitQuery is the query of a read of an activation held up to hold.
func waitQuery(hold time.Duration) url.Values {
	if hold%time.Second != 0 {
		// A wait that is not whole seconds is asked in milliseconds, one at
		// least, as the TypeScript and Rust SDKs ask it.
		return url.Values{"wait": {strconv.FormatInt(max(hold.Milliseconds(), 1), 10) + "ms"}}
	}
	return url.Values{"wait": {strconv.Itoa(int(hold/time.Second)) + "s"}}
}
