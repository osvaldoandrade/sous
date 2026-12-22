package runtime

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

// KVProvider stores the data of functions. tenant is the tenant of the running
// invocation, supplied by the runtime; providers must keep the keys of
// different tenants apart.
type KVProvider interface {
	Get(ctx context.Context, tenant, key string) (string, error)
	Set(ctx context.Context, tenant, key, value string, ttlSeconds int) error
	Del(ctx context.Context, tenant, key string) error
}

// CodeQProvider publishes a message on behalf of a function. tenant is the
// tenant of the running invocation, supplied by the runtime; providers must
// not take it from the payload, which is written by the function.
type CodeQProvider interface {
	Publish(ctx context.Context, tenant, topic string, payload any) error
}

// NopCodeQ is a CodeQProvider that drops what it is given.
type NopCodeQ struct{}

// Publish drops the message and reports success.
func (NopCodeQ) Publish(context.Context, string, string, any) error { return nil }

// MemoryKV keeps the data of functions for `cs fn test` and unit tests.
type MemoryKV struct {
	mu   sync.RWMutex
	data map[memoryKey]memoryItem
}

type memoryKey struct{ tenant, key string }

type memoryItem struct {
	value     string
	expiresAt time.Time
}

// NewMemoryKV returns an empty MemoryKV.
func NewMemoryKV() *MemoryKV {
	return &MemoryKV{data: make(map[memoryKey]memoryItem)}
}

// Get returns the value of key for tenant, or "" when it has none or it
// expired.
func (m *MemoryKV) Get(_ context.Context, tenant, key string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	item := m.data[memoryKey{tenant, key}]
	if !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		return "", nil
	}
	return item.value, nil
}

// Set stores value under key for tenant, for ttlSeconds when that is
// positive and for good otherwise.
func (m *MemoryKV) Set(_ context.Context, tenant, key, value string, ttlSeconds int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	item := memoryItem{value: value}
	if ttlSeconds > 0 {
		item.expiresAt = time.Now().Add(time.Duration(ttlSeconds) * time.Second)
	}
	m.data[memoryKey{tenant, key}] = item
	return nil
}

// Del removes key for tenant.
func (m *MemoryKV) Del(_ context.Context, tenant, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, memoryKey{tenant, key})
	return nil
}

// JSONString is v encoded as JSON, or "null" when v is nil or cannot be
// encoded.
func JSONString(v any) string {
	if v == nil {
		return "null"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "null"
	}
	return string(b)
}
