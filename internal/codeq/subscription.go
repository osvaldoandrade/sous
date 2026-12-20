// Package codeq runs the subscriptions of functions to codeQ topics: it
// parses their filters and drives a consumer per subscription.
package codeq

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// Envelope is the message a subscription receives.
type Envelope = messaging.Envelope

// SubscriptionConsumer is the part of messaging.Provider that drives a
// subscription. It reads only the tenant's own queues. A handler that returns
// nil completes the message; an error returns it to the queue.
type SubscriptionConsumer interface {
	ConsumeTopic(ctx context.Context, tenant, topic string, handler messaging.Handler) error
}

// Filter parses the minimal subscription expression grammar:
//
//	<path> == "<value>"
//	<path> != "<value>"
//
// where <path> is a dot-separated lookup into either the envelope (top-level
// keys "tenant" and "type") or the JSON body (any nested path).
//
// Empty filter matches everything. Returning a parse error surfaces an
// invalid expression at binding creation time, which is what the issue's
// "syntax errors rejected at create time" acceptance criteria requires.
//
// A richer expression language (AND/OR, comparison, JSONPath) is explicitly
// deferred per wiki/Event-Sources-codeQ-Topics.md ("Subscription triggers — filter
// grammar").
type Filter struct {
	raw      string
	path     []string
	op       string
	value    string
	matchAll bool
}

var filterRE = regexp.MustCompile(`^\s*([A-Za-z_][A-Za-z0-9_.]*)\s*(==|!=)\s*"((?:[^"\\]|\\.)*)"\s*$`)

// ParseFilter compiles raw into a Filter. An empty raw means "match all".
func ParseFilter(raw string) (*Filter, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return &Filter{raw: "", matchAll: true}, nil
	}
	m := filterRE.FindStringSubmatch(trimmed)
	if m == nil {
		return nil, fmt.Errorf("invalid filter expression: %q (expected `field == \"value\"` or `field != \"value\"`)", raw)
	}
	pathParts := strings.Split(m[1], ".")
	// Unescape "\\\"" -> "\"" and "\\\\" -> "\\".
	v, err := strconv.Unquote(`"` + m[3] + `"`)
	if err != nil {
		v = m[3]
	}
	return &Filter{raw: trimmed, path: pathParts, op: m[2], value: v}, nil
}

// Matches evaluates the filter against the supplied envelope. Unknown fields
// resolve to the empty string, so `field == ""` and `field != "x"` both fire
// for missing values.
func (f *Filter) Matches(env Envelope) bool {
	if f == nil || f.matchAll {
		return true
	}
	got := lookup(env, f.path)
	switch f.op {
	case "==":
		return got == f.value
	case "!=":
		return got != f.value
	}
	return false
}

// String returns the canonical text form of the filter (trimmed source).
func (f *Filter) String() string {
	if f == nil {
		return ""
	}
	return f.raw
}

func lookup(env Envelope, path []string) string {
	if len(path) == 0 {
		return ""
	}
	switch path[0] {
	case "event":
		// "event.<key>" addresses top-level envelope fields. We surface the
		// commonly-needed fields (tenant, type, id, schema) without exposing
		// the entire envelope; this keeps the grammar narrow and predictable.
		if len(path) != 2 {
			return ""
		}
		return envelopeField(env, path[1])
	case "tenant":
		return env.Tenant
	case "type":
		return env.Type
	case "body":
		return jsonLookup(env.Body, path[1:])
	default:
		// Treat unprefixed paths as body fields so a CLI can write
		// `kind == "x"` without the verbose `body.kind`.
		return jsonLookup(env.Body, path)
	}
}

func envelopeField(env Envelope, key string) string {
	switch key {
	case "tenant":
		return env.Tenant
	case "type":
		return env.Type
	case "id":
		return env.ID
	case "schema":
		return env.Schema
	}
	return ""
}

func jsonLookup(raw json.RawMessage, path []string) string {
	if len(raw) == 0 || len(path) == 0 {
		return ""
	}
	var cur any
	if err := json.Unmarshal(raw, &cur); err != nil {
		return ""
	}
	for _, p := range path {
		obj, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		cur, ok = obj[p]
		if !ok {
			return ""
		}
	}
	switch v := cur.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		if v {
			return "true"
		}
		return "false"
	case nil:
		return ""
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

// SubscriptionHandler handles one message of a subscription and decides what
// becomes of it: its answer, a failure, or another delivery later.
type SubscriptionHandler = messaging.Handler

// RunSubscription dispatches the matching messages of a tenant's topic to
// handler, with up to concurrency messages in flight, until ctx ends. Every
// message is completed only after its handler returned, so a crash delivers
// it again instead of losing it.
//
// A codeQ topic is a work queue: each message goes to one consumer. Messages
// the filter rejects are completed without being dispatched.
func RunSubscription(
	ctx context.Context,
	consumer SubscriptionConsumer,
	tenant, topic string,
	concurrency int,
	filter *Filter,
	handler SubscriptionHandler,
) error {
	if consumer == nil {
		return fmt.Errorf("codeq: subscription consumer is nil")
	}
	if handler == nil {
		return fmt.Errorf("codeq: subscription handler is nil")
	}
	if concurrency < 1 {
		concurrency = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, concurrency)
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- consumer.ConsumeTopic(ctx, tenant, topic, func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				if !filter.Matches(d.Envelope) {
					// The message is not for this subscription. It is answered,
					// so that it does not come back.
					return messaging.Outcome{Result: map[string]any{"skipped": "filter"}}, nil
				}
				return handler(ctx, d)
			})
			// One consumer that cannot go on ends the subscription, which
			// the caller restarts as a whole.
			cancel()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
