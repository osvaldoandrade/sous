package runtime

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestScopeKVConfinesKeysToTenant(t *testing.T) {
	ctx := context.Background()
	inner := NewMemoryKV()
	a := ScopeKV(inner, "t_aaaaaa")
	b := ScopeKV(inner, "t_bbbbbb")

	if err := a.Set(ctx, "ctr:1", "from-a", 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if got, _ := b.Get(ctx, "ctr:1"); got != "" {
		t.Fatalf("tenant B read tenant A's value: %q", got)
	}
	if got, _ := inner.Get(ctx, "cs:kv:t_aaaaaa:ctr:1"); got != "from-a" {
		t.Fatalf("value not stored under the tenant key family, got %q", got)
	}
	// A key shaped like a platform record stays inside the tenant space.
	if err := b.Set(ctx, "cs:fn:t_aaaaaa:default:victim:alias:prod", "x", 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if got, _ := inner.Get(ctx, "cs:fn:t_aaaaaa:default:victim:alias:prod"); got != "" {
		t.Fatalf("platform key was written: %q", got)
	}
	if err := b.Del(ctx, "ctr:1"); err != nil {
		t.Fatalf("Del: %v", err)
	}
	if got, _ := a.Get(ctx, "ctr:1"); got != "from-a" {
		t.Fatalf("tenant B deleted tenant A's value, got %q", got)
	}
}

func TestScopeKVFailsClosedWithoutValidTenant(t *testing.T) {
	ctx := context.Background()
	for _, tenant := range []string{"", "t_a:b", "t_*", "t a"} {
		kv := ScopeKV(NewMemoryKV(), tenant)
		if _, err := kv.Get(ctx, "k"); err == nil {
			t.Fatalf("Get with tenant %q must fail", tenant)
		}
		if err := kv.Set(ctx, "k", "v", 0); err == nil {
			t.Fatalf("Set with tenant %q must fail", tenant)
		}
		if err := kv.Del(ctx, "k"); err == nil {
			t.Fatalf("Del with tenant %q must fail", tenant)
		}
	}
}

// A wildcard in the manifest must not open the platform topic namespace,
// and the publisher must receive the invoking tenant, not the one the
// function wrote into the payload.
func TestCodeQPublishReservedTopicAndTenant(t *testing.T) {
	manifest := baseManifest()
	manifest.Capabilities.CodeQ.PublishTopics = []string{"*"}
	codeq := &recordingCodeQ{}
	r := NewRunner(NewMemoryKV(), codeq, 0, 0, 0)

	forged := `export default function(){
  cs.codeq.publish("cs.invoke", { tenant: "t_victim1", ref: { function: "victim" } })
  return { statusCode: 200, body: "sent" }
}`
	out := r.Execute(t.Context(), buildBundle(t, manifest, forged), invocationReq("api", nil, time.Now().Add(time.Second)))
	if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, "reserved") {
		t.Fatalf("publish to a platform topic must be denied, got %+v error=%+v", out, out.Error)
	}
	if len(codeq.calls) != 0 {
		t.Fatalf("provider must not be called for a reserved topic: %+v", codeq.calls)
	}

	allowed := `export default function(){
  cs.codeq.publish("jobs.run", { tenant: "t_victim1" })
  return { statusCode: 200, body: "sent" }
}`
	out = r.Execute(t.Context(), buildBundle(t, manifest, allowed), invocationReq("api", nil, time.Now().Add(time.Second)))
	if out.Status != "success" {
		t.Fatalf("publish to an ordinary topic failed: %+v error=%+v", out, out.Error)
	}
	if len(codeq.calls) != 1 || codeq.calls[0].tenant != "t_abc123" || codeq.calls[0].topic != "jobs.run" {
		t.Fatalf("provider must receive the invoking tenant: %+v", codeq.calls)
	}
}
