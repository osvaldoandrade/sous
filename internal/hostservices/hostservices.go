// Package hostservices serves the calls of functions to cs.kv, cs.codeq and
// the workflow API of Cadence from the storage, the queue and the Cadence of
// the platform: the adapters between its providers and the ports of the
// runtimes (runtime.KVProvider, runtime.CodeQProvider and
// runtime.CadenceWorkflows). It also turns the egress policy a tenant stored
// into what the runtimes hold cs.http to.
//
// Whoever runs functions against an installation gives its runtimes these:
// the invoker role, and cs fn test --stack, which runs a function on a
// developer's machine. Both then hold a function to its tenant with the
// same code, and the command line does not link the invoker for it.
package hostservices

import (
	"context"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// Store is what the keys of functions need of the storage of the platform:
// the part of persistence.Provider that keeps them, each tenant's in a key
// space of its own.
type Store interface {
	KVGet(ctx context.Context, tenant, key string) (string, error)
	KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error
	KVDel(ctx context.Context, tenant, key string) error
	KVIncr(ctx context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error)
	KVSetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error)
}

// Queue is what the messages of functions need of the queue of the platform:
// the part of messaging.Provider that publishes to the topics of a tenant.
type Queue interface {
	Publish(ctx context.Context, topic, tenant, typ string, body any) error
}

// KV keeps the keys of functions (cs.kv) in the storage of the platform.
type KV struct {
	store Store
}

var _ runtime.KVProvider = KV{}

// NewKV returns the keys of functions that store keeps.
func NewKV(store Store) KV { return KV{store: store} }

// Get returns the value of key in the key space of tenant.
func (k KV) Get(ctx context.Context, tenant, key string) (string, error) {
	return k.store.KVGet(ctx, tenant, key)
}

// Set stores value under key in the key space of tenant.
func (k KV) Set(ctx context.Context, tenant, key, value string, ttlSeconds int) error {
	return k.store.KVSet(ctx, tenant, key, value, seconds(ttlSeconds))
}

// Del removes key from the key space of tenant.
func (k KV) Del(ctx context.Context, tenant, key string) error {
	return k.store.KVDel(ctx, tenant, key)
}

// Incr adds delta to the integer under key in the key space of tenant.
func (k KV) Incr(ctx context.Context, tenant, key string, delta int64, ttlSeconds int) (int64, error) {
	return k.store.KVIncr(ctx, tenant, key, delta, seconds(ttlSeconds))
}

// SetIf stores value under key in the key space of tenant when cond holds.
func (k KV) SetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error) {
	return k.store.KVSetIf(ctx, tenant, key, value, cond, seconds(ttlSeconds))
}

// seconds is a lifetime in seconds of a function as the storage takes it:
// zero, for good, when it is not positive.
func seconds(ttlSeconds int) time.Duration {
	return time.Duration(max(0, ttlSeconds)) * time.Second
}

// Publisher publishes messages on behalf of functions (cs.codeq). The
// envelope tenant is always the invoking tenant, and the platform's own
// topics are refused even if an operator renamed them outside the reserved
// "cs." namespace.
type Publisher struct {
	queue          Queue
	platformTopics map[string]struct{}
}

var _ runtime.CodeQProvider = Publisher{}

// NewPublisher returns the publisher of the functions of the installation
// that cfg configures, on queue: the topics cfg gives the invocations and
// the dead letters of the platform are the platform's own.
func NewPublisher(queue Queue, cfg config.Config) Publisher {
	topics := cfg.Plugins.Messaging.CodeQ.Topics
	reserved := map[string]struct{}{}
	for _, t := range []string{topics.Invoke, topics.DLQInvoke} {
		if t = strings.TrimSpace(t); t != "" {
			reserved[t] = struct{}{}
		}
	}
	return Publisher{queue: queue, platformTopics: reserved}
}

// Publish puts payload on topic, a topic of tenant.
func (p Publisher) Publish(ctx context.Context, tenant, topic string, payload any) error {
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq publish requires a tenant")
	}
	if _, reserved := p.platformTopics[topic]; reserved || runtime.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")
	}
	return p.queue.Publish(ctx, topic, tenant, "RuntimePublish", payload)
}
