package client

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// A CallOption changes one call: the headers it sends, or a parameter that
// some calls take.
type CallOption func(*callOptions)

type callOptions struct {
	idempotencyKey string
	header         http.Header
	query          url.Values
	// wait is how long Activations.Get asks the server to hold its answer.
	wait time.Duration
	// err is an option that cannot be sent, such as a request id that no
	// header holds: the call fails with it before anything is sent.
	err error
}

func applyOptions(opts []CallOption) callOptions {
	var o callOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// IdempotencyKey makes the call take effect once: the same call repeated with
// the key gets the answer of the first instead of running again, and the
// client may repeat it after a failure (see RetryPolicy). The key matches
// ^[A-Za-z0-9_-]{8,128}$; NewIdempotencyKey makes one. Every POST and PUT of
// the control plane, and every request to the gateway, take one, but
// SigningKeys.Rotate. A key that is empty or only spaces counts as none, as it
// does for the server.
//
// Make the key once for each operation, before its first attempt: a new key
// on each attempt runs the operation again.
func IdempotencyKey(key string) CallOption {
	if strings.TrimSpace(key) == "" {
		key = ""
	}
	return func(o *callOptions) { o.idempotencyKey = key }
}

// RequestID sends the X-Request-Id of the call, which the server writes in
// its log and in the request_id of an error. Without it, or with an id that is
// empty or blank, the server makes one. An id with another character than
// visible ASCII, a space or a tab is one that a header cannot hold: the call
// fails with ErrInvalidArgument before anything is sent.
func RequestID(id string) CallOption {
	if strings.TrimSpace(id) == "" {
		return func(*callOptions) {}
	}
	if strings.ContainsFunc(id, func(r rune) bool { return r != '\t' && (r < ' ' || r > '~') }) {
		err := fmt.Errorf("%w: the request id %q holds a character that a header cannot", ErrInvalidArgument, id)
		return func(o *callOptions) { o.err = err }
	}
	return Header("X-Request-Id", id)
}

// Signature sends the X-CS-Signature of a publish, <kid>:<signature>, for
// Versions.Publish. See wiki/Managing-Functions-Signing-and-SBOM.md for what
// it signs.
func Signature(header string) CallOption { return Header("X-CS-Signature", header) }

// Header sends a header with the call. The client sets Authorization, from
// its TokenSource, and Idempotency-Key, from IdempotencyKey, itself.
func Header(key, value string) CallOption {
	return func(o *callOptions) {
		if o.header == nil {
			o.header = http.Header{}
		}
		o.header.Add(key, value)
	}
}

// IncludeDeleted makes Functions.Get return a function whose delete has not
// finished, too.
func IncludeDeleted() CallOption {
	return func(o *callOptions) {
		if o.query == nil {
			o.query = url.Values{}
		}
		o.query.Set("include_deleted", "true")
	}
}

// Wait makes Activations.Get wait for the activation to end, d at most: the
// server holds its answer while the activation is queued or running, and
// answers when it ended or when the wait is over, with the activation either
// way, whose status says which (GET .../activations/{activation_id}?wait=).
// The server holds it 60 seconds at most; a d that is not whole seconds is
// asked in milliseconds. When the context of the call or the timeout of the
// HTTP client ends sooner, the hold is fitted within it, in whole seconds and
// one at least, as Invocations.Wait holds its reads. A d of 0 or less waits
// for nothing. Other calls ignore it.
func Wait(d time.Duration) CallOption {
	return func(o *callOptions) { o.wait = d }
}

// NewIdempotencyKey returns a new random key for IdempotencyKey: 32
// hexadecimal characters.
func NewIdempotencyKey() string {
	var b [16]byte
	// crypto/rand.Read never fails; it crashes the program instead.
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
