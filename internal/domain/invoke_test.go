package domain

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The ref of cs.invoke names a function, in the namespace of the caller or
// in another one of the tenant, and an alias or a version of it, or neither
// for the latest version.
func TestParseCallRef(t *testing.T) {
	tests := []struct {
		ref       string
		namespace string
		want      Ref
	}{
		{"notify", "orders", Ref{Function: "notify"}},
		{"notify@prod", "orders", Ref{Function: "notify", Alias: "prod"}},
		{"notify@3", "orders", Ref{Function: "notify", Version: 3}},
		{"billing/charge", "billing", Ref{Function: "charge"}},
		{"billing/charge@canary", "billing", Ref{Function: "charge", Alias: "canary"}},
		{"billing/charge@12", "billing", Ref{Function: "charge", Version: 12}},
	}
	for _, tt := range tests {
		namespace, ref, err := ParseCallRef(tt.ref, "orders")
		if err != nil || namespace != tt.namespace || ref != tt.want {
			t.Errorf("%q: got %q %+v %v, want %q %+v", tt.ref, namespace, ref, err, tt.namespace, tt.want)
		}
	}
	for _, bad := range []string{
		"", " notify", "Notify", "no", "notify@", "@prod", "notify@0", "notify@-1", "notify@Prod",
		"notify@a@b", "billing/", "/charge", "a/b/c", "Billing/charge", "billing/charge@1.5", strings.Repeat("a", 65),
	} {
		_, _, err := ParseCallRef(bad, "orders")
		var coded *cserrors.CSError
		if !errors.As(err, &coded) || coded.Code != cserrors.CSValidationFailed {
			t.Errorf("%q: got %v, want CS_VALIDATION_FAILED", bad, err)
		}
	}
}

// A function may call what capabilities.invoke lists, by its name in the
// namespace of the caller or by namespace and name, and nothing else.
func TestManifestInvokeCapsAllows(t *testing.T) {
	caps := &ManifestInvokeCaps{Functions: []string{"notify", "billing/charge"}}
	tests := []struct {
		namespace, function string
		want                bool
	}{
		{"orders", "notify", true},
		{"orders", "charge", false},
		{"billing", "charge", true},
		{"billing", "notify", false},
		{"other", "notify", false},
	}
	for _, tt := range tests {
		if got := caps.Allows("orders", tt.namespace, tt.function); got != tt.want {
			t.Errorf("%s/%s from orders: %t, want %t", tt.namespace, tt.function, got, tt.want)
		}
	}
	// The caller's own namespace may be named.
	if !(&ManifestInvokeCaps{Functions: []string{"orders/notify"}}).Allows("orders", "orders", "notify") {
		t.Error("orders/notify does not allow notify of orders")
	}
	var none *ManifestInvokeCaps
	if none.Allows("orders", "orders", "notify") || (&ManifestInvokeCaps{}).Allows("orders", "orders", "notify") {
		t.Error("a manifest without capabilities.invoke allows a call")
	}
}

// capabilities.invoke is optional; when present it lists at most 64
// functions, each a function or namespace/function.
func TestManifestValidatesInvoke(t *testing.T) {
	base := `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
		"limits":{"timeoutMs":1000,"memoryMb":64,"maxConcurrency":1},
		"capabilities":{"kv":{"prefixes":[],"ops":[]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}%s}}`
	many := make([]string, 65)
	for i := range many {
		many[i] = `"fn` + strings.Repeat("x", i%10) + `"`
	}
	tests := []struct {
		name, invoke string
		ok           bool
	}{
		{"absent", ``, true},
		{"functions", `,"invoke":{"functions":["notify","billing/charge"]}`, true},
		{"empty list", `,"invoke":{"functions":[]}`, true},
		{"no functions", `,"invoke":{}`, false},
		{"null functions", `,"invoke":{"functions":null}`, false},
		{"a ref with an alias", `,"invoke":{"functions":["notify@prod"]}`, false},
		{"a bad name", `,"invoke":{"functions":["Notify"]}`, false},
		{"a bad namespace", `,"invoke":{"functions":["B/notify"]}`, false},
		{"too many", `,"invoke":{"functions":[` + strings.Join(many, ",") + `]}`, false},
	}
	for _, tt := range tests {
		_, err := ParseManifest([]byte(strings.Replace(base, "%s", tt.invoke, 1)))
		if (err == nil) != tt.ok {
			t.Errorf("%s: %v", tt.name, err)
		}
	}
	// A manifest without the section reads back without it.
	m, err := ParseManifest([]byte(strings.Replace(base, "%s", "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(m.Capabilities)
	if strings.Contains(string(raw), "invoke") {
		t.Errorf("the capabilities of a manifest without invoke encode as %s", raw)
	}
}

// A function that another one called waits for its answer, as an HTTP
// client does.
func TestAFunctionThatCallsAnotherWaits(t *testing.T) {
	if !(InvocationRequest{Trigger: Trigger{Type: TriggerInvoke}}).CallerWaits() {
		t.Fatal("an invocation of cs.invoke is not one whose caller waits")
	}
}

// A local activity of a workflow is told by the source of its Cadence
// trigger, also once its request crossed to another process as JSON; its
// caller waits, as that of any Cadence activity does.
func TestALocalActivityIsToldByItsTrigger(t *testing.T) {
	local := InvocationRequest{Trigger: Trigger{Type: "cadence", Source: map[string]any{"activityId": "local-0", "local": true}}}
	raw, err := json.Marshal(local)
	if err != nil {
		t.Fatal(err)
	}
	var crossed InvocationRequest
	if err := json.Unmarshal(raw, &crossed); err != nil {
		t.Fatal(err)
	}
	if !local.LocalActivity() || !crossed.LocalActivity() || !crossed.CallerWaits() {
		t.Fatalf("a local activity: %v, across a process %v, whose caller waits %v", local.LocalActivity(), crossed.LocalActivity(), crossed.CallerWaits())
	}
	for name, other := range map[string]Trigger{
		"a task of Cadence":    {Type: "cadence", Source: map[string]any{"activityId": "act-0"}},
		"a source that is not": {Type: "cadence", Source: map[string]any{"local": "true"}},
		"another trigger":      {Type: "http", Source: map[string]any{"local": true}},
		"no source":            {Type: "cadence"},
	} {
		if (InvocationRequest{Trigger: other}).LocalActivity() {
			t.Errorf("%s counts as a local activity", name)
		}
	}
}

// The configuration of a version names capabilities.invoke when the
// manifest lists functions under it, and only then, so that the
// configurations of manifests without it keep the form, and the signatures,
// they had.
func TestWithManifestDefaultsNamesInvokeWhenListed(t *testing.T) {
	m := Manifest{Capabilities: ManifestCapabilities{
		KV: ManifestKVCaps{Prefixes: []string{}, Ops: []string{}}, CodeQ: ManifestCodeQCaps{PublishTopics: []string{}},
		HTTP: ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
	}}
	for _, invoke := range []*ManifestInvokeCaps{nil, {Functions: []string{}}} {
		m.Capabilities.Invoke = invoke
		if _, ok := (VersionConfig{}).WithManifestDefaults(m).Capabilities["invoke"]; ok {
			t.Errorf("a manifest with invoke %+v names it in the configuration", invoke)
		}
	}
	m.Capabilities.Invoke = &ManifestInvokeCaps{Functions: []string{"notify", "billing/charge"}}
	got := (VersionConfig{}).WithManifestDefaults(m).Capabilities["invoke"]
	if want := map[string]any{"functions": []string{"notify", "billing/charge"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("capabilities.invoke = %#v, want %#v", got, want)
	}
}
