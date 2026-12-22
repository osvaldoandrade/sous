package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// keysManifest is the manifest of a cs-js function that may read the keys
// under k:.
func keysManifest() domain.Manifest {
	return domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 3000, MemoryMB: 64, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"k:"}, Ops: []string{"get"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
		},
	}
}

// sameEveryTime runs script runs times and fails unless every run answers
// want.
func sameEveryTime(t *testing.T, r *Runner, manifest domain.Manifest, script string, event map[string]any, want string) {
	t.Helper()
	bundle := buildBundle(t, manifest, script)
	seen := map[string]int{}
	for range 40 {
		out := r.Execute(t.Context(), bundle, invocationReq("api", event, time.Now().Add(2*time.Second)))
		if out.Status != "success" {
			t.Fatalf("%s: %+v", out.Status, out.Error)
		}
		seen[out.Result.Body]++
	}
	if len(seen) != 1 || seen[want] == 0 {
		t.Errorf("the function answered %v, want %q every time", seen, want)
	}
}

// The event and the ctx a cs-js function gets are objects of its own, whose
// keys come in one order, the same in every invocation and for every way of
// reading them, as JSON.parse would give them.
func TestTheEventAndTheCtxKeepTheOrderOfTheirKeys(t *testing.T) {
	event := map[string]any{"f": 1, "a": map[string]any{"z": true, "b": []any{1, 2.5}}, "c": "x", "e": nil, "d": 2, "b": 3}
	sameEveryTime(t, New(Wiring{}, nil), keysManifest(), `export default function (event, ctx) {
  return { statusCode: 200, body: JSON.stringify(event) + "|" + Object.keys(event).join(",") + "|" + Object.keys(event.a).join(",") + "|" + Object.keys(ctx).join(",") };
}`, event, `{"a":{"b":[1,2.5],"z":true},"b":3,"c":"x","d":2,"e":null,"f":1}|a,b,c,d,e,f|b,z|activation_id,deadline_ms,function,namespace,principal,ref,tenant,trigger`)
}

// cs.kv.get reads an object with its keys in the order it was stored with,
// every time.
func TestAKeyReadsAsItWasStored(t *testing.T) {
	kv := NewMemoryKV()
	if err := kv.Set(context.Background(), "t_abc123", "k:doc", `{"b":[1,2.5],"a":"x","c":{"y":1,"x":2}}`, 0); err != nil {
		t.Fatal(err)
	}
	sameEveryTime(t, New(Wiring{KV: kv}, nil), keysManifest(), `export default function () {
  const doc = cs.kv.get("k:doc");
  return { statusCode: 200, body: JSON.stringify(doc) + "|" + Object.keys(doc).join(",") };
}`, map[string]any{}, `{"b":[1,2.5],"a":"x","c":{"y":1,"x":2}}|b,a,c`)
}

// What cs.invoke answers has its fields in one order, its headers sorted, and
// a json() whose keys come in the order of the body.
func TestWhatCsInvokeAnswersKeepsTheOrderOfItsKeys(t *testing.T) {
	invoker := &fakeInvoker{result: answered(&domain.FunctionResponse{
		StatusCode: 200, Headers: map[string]string{"x-b": "2", "content-type": "application/json", "x-a": "1"}, Body: `{"z":1,"a":{"y":2,"b":3}}`,
	})}
	sameEveryTime(t, New(Wiring{Invoker: invoker}, nil), invokingManifest(), `export default function () {
  const res = cs.invoke("notify");
  return { statusCode: 200, body: Object.keys(res).join(",") + "|" + Object.keys(res.headers).join(",") + "|" + JSON.stringify(res.json()) };
}`, map[string]any{}, `activationId,statusCode,headers,body,isBase64Encoded|content-type,x-a,x-b|{"z":1,"a":{"y":2,"b":3}}`)
}
