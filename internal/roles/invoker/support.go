package invoker

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// bundleCache keeps the bundles that were read and checked, by digest. The
// digest names the content, so an entry never goes stale; the cache only
// bounds how many bundles and how many bytes it holds.
type bundleCache struct {
	maxEntries int
	maxBytes   int

	mu      sync.Mutex
	bytes   int
	entries map[string][]byte
	order   []string // least recently used first
}

func newBundleCache(maxEntries, maxBytes int) *bundleCache {
	return &bundleCache{maxEntries: maxEntries, maxBytes: maxBytes, entries: map[string][]byte{}}
}

func (c *bundleCache) get(sha string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	raw, ok := c.entries[sha]
	if ok {
		c.touch(sha)
	}
	return raw, ok
}

func (c *bundleCache) put(sha string, raw []byte) {
	if c.maxEntries <= 0 || c.maxBytes <= 0 || len(raw) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[sha]; ok {
		c.touch(sha)
		return
	}
	c.entries[sha] = raw
	c.order = append(c.order, sha)
	c.bytes += len(raw)
	for len(c.order) > c.maxEntries || c.bytes > c.maxBytes {
		oldest := c.order[0]
		c.order = c.order[1:]
		c.bytes -= len(c.entries[oldest])
		delete(c.entries, oldest)
	}
}

// size returns how many bundles the cache holds and how many bytes they are.
func (c *bundleCache) size() (items, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.bytes
}

// touch moves sha to the end of the order. The caller holds the lock.
func (c *bundleCache) touch(sha string) {
	for i, s := range c.order {
		if s == sha {
			c.order = append(append(c.order[:i:i], c.order[i+1:]...), sha)
			return
		}
	}
}

// annotateTruncatedResult returns a copy of the function response with the
// documented X-CS-Truncated sentinel header set so synchronous HTTP callers
// can detect that the runtime capped the payload at the configured limits.
// When result is nil the function is a no-op.
func annotateTruncatedResult(result *domain.FunctionResponse) *domain.FunctionResponse {
	if result == nil {
		return nil
	}
	out := *result
	if out.Headers == nil {
		out.Headers = make(map[string]string, 1)
	} else {
		copyHeaders := make(map[string]string, len(out.Headers)+1)
		for k, v := range out.Headers {
			copyHeaders[k] = v
		}
		out.Headers = copyHeaders
	}
	out.Headers["X-CS-Truncated"] = "response"
	return &out
}

type runtimeKV struct {
	store persistence.Provider
}

func (k runtimeKV) Get(ctx context.Context, tenant, key string) (string, error) {
	return k.store.KVGet(ctx, tenant, key)
}

func (k runtimeKV) Set(ctx context.Context, tenant, key, value string, ttlSeconds int) error {
	return k.store.KVSet(ctx, tenant, key, value, time.Duration(max(0, ttlSeconds))*time.Second)
}

func (k runtimeKV) Del(ctx context.Context, tenant, key string) error {
	return k.store.KVDel(ctx, tenant, key)
}

// runtimePublisher publishes messages on behalf of functions. The envelope
// tenant is always the invoking tenant, and the platform's own topics are
// refused even if an operator renamed them outside the reserved "cs."
// namespace.
type runtimePublisher struct {
	broker         messaging.Provider
	platformTopics map[string]struct{}
}

func newRuntimePublisher(broker messaging.Provider, cfg config.Config) runtimePublisher {
	topics := cfg.Plugins.Messaging.CodeQ.Topics
	reserved := map[string]struct{}{}
	for _, t := range []string{topics.Invoke, topics.DLQInvoke} {
		if t = strings.TrimSpace(t); t != "" {
			reserved[t] = struct{}{}
		}
	}
	return runtimePublisher{broker: broker, platformTopics: reserved}
}

func (p runtimePublisher) Publish(ctx context.Context, tenant, topic string, payload any) error {
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq publish requires a tenant")
	}
	if _, reserved := p.platformTopics[topic]; reserved || runtime.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")
	}
	return p.broker.Publish(ctx, topic, tenant, "RuntimePublish", payload)
}

// resolveTraceParent stamps ParentActivationID / RootActivationID on the
// activation record using the trigger's parent_activation_id hint (set by
// the gateway after reading X-CS-Parent-Activation). When no parent is set
// the activation is the root of its decision tree and inherits its own ID
// as RootActivationID. When the parent activation has already terminated we
// reuse its RootActivationID so siblings share a stable root pointer.
// Lookup failures are non-fatal: tracing is best-effort and must never
// block the invocation hot path.
func resolveTraceParent(ctx context.Context, store persistence.Provider, rec *domain.Activation) {
	if rec == nil {
		return
	}
	parent := triggerParentActivationID(rec.Trigger)
	if parent == "" {
		// Root activation: every node in the call tree references this ID.
		rec.RootActivationID = rec.ActivationID
		return
	}
	rec.ParentActivationID = parent
	// Best-effort: ignore lookup errors. We default to "parent is its own
	// root" so the child still has a defined RootActivationID even if the
	// parent record has already expired.
	if parentRec, err := store.GetActivation(ctx, rec.Tenant, parent); err == nil {
		if parentRec.RootActivationID != "" {
			rec.RootActivationID = parentRec.RootActivationID
			return
		}
		rec.RootActivationID = parentRec.ActivationID
		return
	}
	rec.RootActivationID = parent
}

// triggerParentActivationID extracts the parent_activation_id hint that the
// gateway places in Trigger.Source when an inbound HTTP carries the
// X-CS-Parent-Activation header. Returns "" when no parent was advertised.
func triggerParentActivationID(t domain.Trigger) string {
	if t.Source == nil {
		return ""
	}
	v, _ := t.Source["parent_activation_id"].(string)
	return strings.TrimSpace(v)
}
