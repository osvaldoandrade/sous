package runtime

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// KVProvider stores the data of functions. tenant is the tenant of the running
// invocation, supplied by the runtime; providers must keep the keys of
// different tenants apart. A missing or expired key reads as "".
type KVProvider interface {
	Get(ctx context.Context, tenant, key string) (string, error)
	Set(ctx context.Context, tenant, key, value string, ttlSeconds int) error
	Del(ctx context.Context, tenant, key string) error
	// Incr adds delta to the integer under key, 0 when it has none, and
	// returns the sum (domain.KVIncrement). It is atomic: of increments at
	// once, each counts. ttlSeconds, when positive, is how long a key it
	// creates lives; a key that has a value keeps its expiry. A provider
	// that gives up while the key keeps changing fails with
	// domain.KVConflict.
	Incr(ctx context.Context, tenant, key string, delta int64, ttlSeconds int) (int64, error)
	// SetIf stores value under key, for ttlSeconds when that is positive,
	// only when cond holds of the value of the key as it writes, and
	// reports whether it wrote.
	SetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error)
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
	m.data[memoryKey{tenant, key}] = memoryItem{value: value, expiresAt: expiry(ttlSeconds)}
	return nil
}

// Del removes key for tenant.
func (m *MemoryKV) Del(_ context.Context, tenant, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, memoryKey{tenant, key})
	return nil
}

// Incr adds delta to the integer under key for tenant, under the lock that
// every write takes.
func (m *MemoryKV) Incr(_ context.Context, tenant, key string, delta int64, ttlSeconds int) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	item, found := m.live(tenant, key)
	sum, err := domain.KVIncrement(item.value, found, delta)
	if err != nil {
		return 0, err
	}
	if !found {
		item = memoryItem{expiresAt: expiry(ttlSeconds)}
	}
	item.value = strconv.FormatInt(sum, 10)
	m.data[memoryKey{tenant, key}] = item
	return sum, nil
}

// SetIf stores value under key for tenant when cond holds, under the lock
// that every write takes.
func (m *MemoryKV) SetIf(_ context.Context, tenant, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error) {
	if err := cond.Validate(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	item, found := m.live(tenant, key)
	if !cond.Holds(item.value, found) {
		return false, nil
	}
	m.data[memoryKey{tenant, key}] = memoryItem{value: value, expiresAt: expiry(ttlSeconds)}
	return true, nil
}

// live returns the item of key for tenant, and whether the key has a value:
// one that is not empty, and has not expired. The caller holds the lock.
func (m *MemoryKV) live(tenant, key string) (memoryItem, bool) {
	item, ok := m.data[memoryKey{tenant, key}]
	if !ok || item.value == "" || !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		return memoryItem{}, false
	}
	return item, true
}

// expiry is when an item written now for ttlSeconds expires: never when
// ttlSeconds is not positive.
func expiry(ttlSeconds int) time.Time {
	if ttlSeconds <= 0 {
		return time.Time{}
	}
	return time.Now().Add(time.Duration(ttlSeconds) * time.Second)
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
