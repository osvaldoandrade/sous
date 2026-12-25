package hostservices

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The keys of functions reach the storage as they were asked for, with
// their lifetime in seconds; a lifetime that is not positive is none.
func TestKVPassesIncrementsAndConditionalSets(t *testing.T) {
	var asked []string
	store := &testutil.FakePersistence{
		KVIncrFn: func(_ context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error) {
			asked = append(asked, fmt.Sprintf("incr %s %s %d %v", tenant, key, delta, ttl))
			return 7, nil
		},
		KVSetIfFn: func(_ context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error) {
			asked = append(asked, fmt.Sprintf("setIf %s %s %s %v %v", tenant, key, value, cond.Absent, ttl))
			return true, nil
		},
	}
	kv := NewKV(store)
	ctx := context.Background()
	if n, err := kv.Incr(ctx, "acme", "c", 2, 60); err != nil || n != 7 {
		t.Fatalf("incr: %d, %v", n, err)
	}
	if _, err := kv.Incr(ctx, "acme", "c", 1, -5); err != nil {
		t.Fatal(err)
	}
	if wrote, err := kv.SetIf(ctx, "acme", "lock", `"me"`, domain.KVCondition{Absent: true}, 30); err != nil || !wrote {
		t.Fatalf("setIf: %v, %v", wrote, err)
	}
	want := []string{"incr acme c 2 1m0s", "incr acme c 1 0s", `setIf acme lock "me" true 30s`}
	if fmt.Sprint(asked) != fmt.Sprint(want) {
		t.Fatalf("the storage was asked %q, want %q", asked, want)
	}
}

// The functions of one tenant reach only that tenant's keys and queues.
func TestTheAdaptersKeepTheTenant(t *testing.T) {
	var calls []string
	store := &testutil.FakePersistence{
		KVSetFn: func(_ context.Context, tenant, key, value string, ttl time.Duration) error {
			calls = append(calls, "set "+tenant+" "+key+" "+value+" "+ttl.String())
			return nil
		},
		KVGetFn: func(_ context.Context, tenant, key string) (string, error) {
			calls = append(calls, "get "+tenant+" "+key)
			return "v1", nil
		},
		KVDelFn: func(_ context.Context, tenant, key string) error {
			calls = append(calls, "del "+tenant+" "+key)
			return nil
		},
	}
	kv := NewKV(store)
	if err := kv.Set(t.Context(), "t1", "k1", "v1", 30); err != nil {
		t.Fatal(err)
	}
	if got, err := kv.Get(t.Context(), "t1", "k1"); err != nil || got != "v1" {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if err := kv.Del(t.Context(), "t1", "k1"); err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, "; ") != "set t1 k1 v1 30s; get t1 k1; del t1 k1" {
		t.Fatalf("the storage was asked: %v", calls)
	}

	var publishedTenant string
	pub := NewPublisher(&testutil.FakeMessaging{PublishFn: func(_ context.Context, _, tenant, _ string, _ any) error {
		publishedTenant = tenant
		return nil
	}}, config.Config{})
	// The tenant is the one of the invocation; a "tenant" the function writes
	// into its message changes nothing.
	if err := pub.Publish(t.Context(), "t_invoker", "jobs", map[string]any{"tenant": "t1"}); err != nil || publishedTenant != "t_invoker" {
		t.Fatalf("Publish = %v as tenant %q", err, publishedTenant)
	}
	if err := pub.Publish(t.Context(), "", "jobs", map[string]any{}); err == nil {
		t.Fatal("a message without a tenant was published")
	}
}

// The platform's own topics are refused whatever they are called: those of
// the reserved "cs." namespace, and the ones an installation renamed its
// invocations and its dead letters to. Any other topic reaches the queue as
// a message of the kind the platform gives the messages of functions.
func TestThePublisherRefusesThePlatformsTopics(t *testing.T) {
	var published []string
	queue := &testutil.FakeMessaging{PublishFn: func(_ context.Context, topic, tenant, typ string, _ any) error {
		published = append(published, topic+" "+tenant+" "+typ)
		return nil
	}}
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Topics.Invoke = " platform.invoke "
	cfg.Plugins.Messaging.CodeQ.Topics.DLQInvoke = "platform.dlq"
	pub := NewPublisher(queue, cfg)
	for _, topic := range []string{"cs.invoke", "cs.audit.acme", "platform.invoke", "platform.dlq"} {
		err := pub.Publish(t.Context(), "acme", topic, map[string]any{})
		var refused *cserrors.CSError
		if !errors.As(err, &refused) || refused.Code != cserrors.CSRuntimeCapDenied {
			t.Errorf("a message to %s = %v, want %s", topic, err, cserrors.CSRuntimeCapDenied)
		}
	}
	if len(published) != 0 {
		t.Fatalf("the queue received %q", published)
	}
	if err := pub.Publish(t.Context(), "acme", "platform.other", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"platform.other acme RuntimePublish"}; fmt.Sprint(published) != fmt.Sprint(want) {
		t.Fatalf("the queue received %q, want %q", published, want)
	}
}
