package python

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// publishedMessage is a message a function published.
type publishedMessage struct {
	tenant, topic string
	payload       any
}

// recordingCodeQ keeps what it is given to publish.
type recordingCodeQ struct {
	mu        sync.Mutex
	published []publishedMessage
}

func (q *recordingCodeQ) Publish(_ context.Context, tenant, topic string, payload any) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.published = append(q.published, publishedMessage{tenant: tenant, topic: topic, payload: payload})
	return nil
}

// heartbeats records the heartbeats it is given, and asks for the
// cancellation of the activity once cancel is set.
type heartbeats struct {
	mu      sync.Mutex
	details [][]byte
	cancel  bool
}

func (h *heartbeats) RecordActivityTaskHeartbeat(_ context.Context, _, details []byte) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.details = append(h.details, details)
	return h.cancel, nil
}

// callees is an invoker of the tests: it answers a call of a function with
// what answers holds for its name, and keeps the calls.
type callees struct {
	mu      sync.Mutex
	calls   []domain.FunctionCall
	answers map[string]domain.InvocationResult
}

func (c *callees) InvokeFunction(_ context.Context, _ domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, call)
	answer, ok := c.answers[call.Ref.Function]
	if !ok {
		return domain.InvocationResult{}, cserrors.New(cserrors.CSNotFound, "no function "+call.Ref.Function)
	}
	return answer, nil
}

// theCallees answer as the functions the tests call: total doubles an
// amount, bytes answers a body in base64, empty answers nothing, and
// declines fails with a code it chose.
func theCallees() *callees {
	no := false
	return &callees{answers: map[string]domain.InvocationResult{
		"total": {ActivationID: "act-total", Status: "success", Result: &domain.FunctionResponse{
			StatusCode: 201, Headers: map[string]string{"x-made": "1"}, Body: `{"total":42}`,
		}},
		"bytes":    {ActivationID: "act-bytes", Status: "success", Result: &domain.FunctionResponse{StatusCode: 200, Body: "Y2Fmw6k=", IsBase64Encoded: true}},
		"empty":    {ActivationID: "act-empty", Status: "success"},
		"declines": {ActivationID: "act-declines", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "the card was declined", Code: "CARD_DECLINED", Retryable: &no}},
	}}
}

// doubles are the services a host of the tests serves calls from.
type doubles struct {
	kv      *rt.MemoryKV
	codeq   *recordingCodeQ
	cadence *heartbeats
	invoker *callees
	server  *httptest.Server
}

func newDoubles(t *testing.T) *doubles {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Seen-Method", r.Method)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("hello \xff"))
	}))
	t.Cleanup(server.Close)
	return &doubles{kv: rt.NewMemoryKV(), codeq: &recordingCodeQ{}, cadence: &heartbeats{}, invoker: theCallees(), server: server}
}

// host is the host of an invocation of a function with the capabilities of
// defaultManifest, over d, with the secrets env.
func (d *doubles) host(request domain.InvocationRequest, env map[string]string) *rt.Host {
	services := rt.Services{
		KV: d.kv, CodeQ: d.codeq, Cadence: d.cadence, Invoker: d.invoker,
		HTTP:        egress.NewHTTPClient(func() bool { return false }),
		MaxLogBytes: rt.DefaultMaxLogBytes,
	}
	caps := allOps().Capabilities
	return rt.NewHost(rt.WithEnv(context.Background(), env), services, caps, request)
}

// call dispatches op with args, given as JSON.
func call(t *testing.T, h *rt.Host, op, args string) (string, error) {
	t.Helper()
	value, err := dispatch(t.Context(), h, op, json.RawMessage(args))
	if err != nil {
		return "", err
	}
	raw, jsonErr := json.Marshal(value)
	if jsonErr != nil {
		t.Fatalf("%s answered %#v, which is not JSON: %v", op, value, jsonErr)
	}
	return string(raw), nil
}

// codeOf is the code of the platform a host call failed with.
func codeOf(err error) cserrors.Code {
	if err == nil {
		return ""
	}
	return cserrors.Code(callErrorOf(err).Code)
}

// Each host call of the bridge is a call of the invocation's host, with the
// arguments the function sent, and answers what the host answers.
func TestTheBridgeDispatchesEachCallToTheHost(t *testing.T) {
	d := newDoubles(t)
	h := d.host(defaultInvocation(0), map[string]string{"TOKEN": "s3cret-value", "API_KEY": "k"})
	steps := []struct {
		op, args, want string
		code           cserrors.Code
	}{
		{"kv.get", `{"key":"ctr:a"}`, `null`, ""},
		// A value is stored as every runtime stores it: compact, with the
		// keys in order and numbers as they were written.
		{"kv.set", `{"key":"ctr:a","value":{"b": [1, 2.50], "a": "x"},"ttlSeconds":0}`, `null`, ""},
		{"kv.get", `{"key":"ctr:a"}`, `{"a":"x","b":[1,2.50]}`, ""},
		{"kv.del", `{"key":"ctr:a"}`, `null`, ""},
		{"kv.get", `{"key":"ctr:a"}`, `null`, ""},
		{"kv.incr", `{"key":"ctr:n"}`, `1`, ""},
		{"kv.incr", `{"key":"ctr:n","by":41,"ttlSeconds":60}`, `42`, ""},
		{"kv.incr", `{"key":"ctr:n","by":1.5}`, ``, cserrors.CSValidationFailed},
		{"kv.incr", `{"key":"ctr:n","by":true}`, ``, cserrors.CSValidationFailed},
		{"kv.setIf", `{"key":"ctr:lock","value":"me","ifAbsent":true,"ttlSeconds":30}`, `true`, ""},
		{"kv.setIf", `{"key":"ctr:lock","value":"you","ifAbsent":true}`, `false`, ""},
		{"kv.setIf", `{"key":"ctr:lock","value":"you","equals":"me"}`, `true`, ""},
		{"kv.get", `{"key":"ctr:lock"}`, `"you"`, ""},
		{"kv.setIf", `{"key":"ctr:none","value":1,"equals":null}`, `false`, ""},
		{"kv.setIf", `{"key":"ctr:lock","value":1}`, ``, cserrors.CSValidationFailed},
		{"kv.get", `{"key":"other:a"}`, ``, cserrors.CSRuntimeCapDenied},
		{"kv.get", `{"key":1}`, ``, cserrors.CSValidationFailed},
		{"kv.get", `[]`, ``, cserrors.CSValidationFailed},
		{"codeq.publish", `{"topic":"jobs.made","payload":{"n":12345678901234567890}}`, `null`, ""},
		{"codeq.publish", `{"topic":"cs.platform","payload":{}}`, ``, cserrors.CSRuntimeCapDenied},
		{"codeq.publish", `{"topic":"other","payload":{}}`, ``, cserrors.CSRuntimeCapDenied},
		{"env.get", `{"name":"TOKEN"}`, `"s3cret-value"`, ""},
		{"env.get", `{"name":"MISSING"}`, `null`, ""},
		{"env.list", `{}`, `["API_KEY","TOKEN"]`, ""},
		{"cadence.heartbeat", `{"details":{"done":1}}`, ``, cserrors.CSRuntimeCapDenied},
		{"http.fetch", `{"url":"https://example.com/x"}`, ``, cserrors.CSRuntimeCapDenied},
		{"http.fetch", `{"url":"ftp://127.0.0.1/x"}`, ``, cserrors.CSRuntimeCapDenied},
		{"kv.scan", `{}`, ``, cserrors.CSValidationFailed},
	}
	for _, s := range steps {
		got, err := call(t, h, s.op, s.args)
		if s.code != "" {
			if codeOf(err) != s.code {
				t.Fatalf("%s %s: %s, %v; want %s", s.op, s.args, got, err, s.code)
			}
			continue
		}
		if err != nil || got != s.want {
			t.Fatalf("%s %s: %s, %v; want %s", s.op, s.args, got, err, s.want)
		}
	}
	if len(d.codeq.published) != 1 || d.codeq.published[0].topic != "jobs.made" || d.codeq.published[0].tenant != "t_abc123" {
		t.Fatalf("published %+v", d.codeq.published)
	}
	if raw, _ := json.Marshal(d.codeq.published[0].payload); string(raw) != `{"n":12345678901234567890}` {
		t.Fatalf("the payload published is %s", raw)
	}
	if stored, _ := d.kv.Get(t.Context(), "t_abc123", "ctr:n"); stored != "42" {
		t.Fatalf("the counter holds %q", stored)
	}
}

// A value another runtime stored that is not JSON reads as a string.
func TestAValueThatIsNotJSONReadsAsAString(t *testing.T) {
	d := newDoubles(t)
	if err := d.kv.Set(t.Context(), "t_abc123", "ctr:raw", "plain text", 0); err != nil {
		t.Fatal(err)
	}
	if got, err := call(t, d.host(defaultInvocation(0), nil), "kv.get", `{"key":"ctr:raw"}`); err != nil || got != `"plain text"` {
		t.Fatalf("got %s, %v", got, err)
	}
}

// http.fetch makes the request through the host, which checks it against
// the manifest, and answers the response with its body in base64.
func TestTheBridgeFetchesThroughTheHost(t *testing.T) {
	d := newDoubles(t)
	h := d.host(defaultInvocation(0), nil)
	got, err := call(t, h, "http.fetch", `{"url":"`+d.server.URL+`/x","method":"post","headers":{"a":"b"},"body":"aGk=","isBase64Encoded":true,"timeoutMs":500}`)
	if err != nil {
		t.Fatal(err)
	}
	var res rt.FetchResponse
	if err := json.Unmarshal([]byte(got), &res); err != nil {
		t.Fatal(err)
	}
	body, _ := base64.StdEncoding.DecodeString(res.Body)
	if res.Status != http.StatusCreated || string(body) != "hello \xff" || !res.IsBase64Encoded || res.Headers["x-seen-method"] != http.MethodPost {
		t.Fatalf("got %+v (%q)", res, body)
	}
}

// A heartbeat of a Cadence activity reaches Cadence, and a cancellation it
// reports fails the call as the host fails it.
func TestTheBridgeSendsHeartbeats(t *testing.T) {
	d := newDoubles(t)
	req := defaultInvocation(0)
	req.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	req.CadenceTaskToken = []byte("token")
	h := d.host(req, nil)
	if got, err := call(t, h, "cadence.heartbeat", `{"details":{"step":2}}`); err != nil || got != "null" {
		t.Fatalf("got %s, %v", got, err)
	}
	if got, err := call(t, h, "cadence.heartbeat", `{}`); err != nil || got != "null" {
		t.Fatalf("without details: %s, %v", got, err)
	}
	if len(d.cadence.details) != 2 || string(d.cadence.details[0]) != `{"step":2}` || d.cadence.details[1] != nil {
		t.Fatalf("recorded %q", d.cadence.details)
	}
	d.cadence.cancel = true
	_, err := call(t, h, "cadence.heartbeat", `{}`)
	var detected *rt.Error
	if !errors.As(err, &detected) || detected.Type != rt.ErrorTypeActivityCanceled || codeOf(err) != cserrors.CSCadenceCanceled {
		t.Fatalf("after the cancellation: %v", err)
	}
}

// The error of a host call says its code, what happened without the code,
// and whether calling again may succeed.
func TestTheErrorOfAHostCall(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want callError
	}{
		"refused": {cserrors.New(cserrors.CSRuntimeCapDenied, "kv prefix not allowed"), callError{Code: "CS_RUNTIME_CAPABILITY_DENIED", Message: "kv prefix not allowed"}},
		"with its cause": {
			cserrors.Wrap(cserrors.CSStorageReadFailed, "the key could not be read", errors.New("timeout")),
			callError{Code: "CS_STORAGE_READ_FAILED", Message: "the key could not be read: timeout", Retryable: true},
		},
		"detected by the platform": {
			&rt.Error{Code: cserrors.CSCadenceCanceled, Type: rt.ErrorTypeActivityCanceled, Err: errors.New("canceled")},
			callError{Code: "CS_CADENCE_CANCELED", Message: "canceled"},
		},
		"without a code": {errors.New("the provider failed"), callError{Code: "CS_INTERNAL", Message: "the provider failed", Retryable: true}},
	} {
		t.Run(name, func(t *testing.T) {
			if got := callErrorOf(tc.err); *got != tc.want {
				t.Fatalf("got %+v, want %+v", *got, tc.want)
			}
		})
	}
}

// Whether a host call may succeed when it is made again is what the
// contract says of its code, as the function gets it.
func TestTheRetryableCodesAreTheContracts(t *testing.T) {
	raw, err := os.ReadFile("../../../spec/cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Errors struct {
			HostCalls struct {
				Codes map[string]struct {
					Retryable bool `json:"retryable"`
				} `json:"codes"`
			} `json:"hostCalls"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	if len(contract.Errors.HostCalls.Codes) == 0 {
		t.Fatal("the contract lists no codes of host calls")
	}
	for code, about := range contract.Errors.HostCalls.Codes {
		if got := callErrorOf(cserrors.New(cserrors.Code(code), "x")).Retryable; got != about.Retryable {
			t.Errorf("%s: retryable %v, the contract says %v", code, got, about.Retryable)
		}
	}
}

// A line of the log is the value the function logged, or its values joined
// by spaces, each a string as it is and anything else as JSON.
func TestTheValueOfALogLine(t *testing.T) {
	for _, tc := range []struct {
		values []string
		want   any
	}{
		{nil, ""},
		{[]string{`"plain"`}, "plain"},
		{[]string{`{"b":1,"a":[true]}`}, map[string]any{"a": []any{true}, "b": json.Number("1")}},
		{[]string{`"n ="`, `12.50`, `{"k":"v"}`, `null`}, `n = 12.50 {"k":"v"} null`},
	} {
		var values []json.RawMessage
		for _, v := range tc.values {
			values = append(values, json.RawMessage(v))
		}
		if got := logValue(values); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%v: got %#v, want %#v", tc.values, got, tc.want)
		}
	}
	if got := rt.LogLine(rt.LogInfo, logValue([]json.RawMessage{json.RawMessage(`{"b":1,"a":2}`)})); got != `[info] {"a":2,"b":1}` {
		t.Errorf("a value logs as %q", got)
	}
	if !strings.HasPrefix(rt.LogLine(rt.LogWarn, logValue(nil)), "[warn]") {
		t.Error("an empty line lost its level")
	}
}

// invoke calls another function through the host, which checks it against
// the manifest, and answers what the function answered; a failure the
// called function chose comes with the error of the call.
func TestTheBridgeCallsAnotherFunctionThroughTheHost(t *testing.T) {
	d := newDoubles(t)
	h := d.host(defaultInvocation(0), nil)
	got, err := call(t, h, "invoke", `{"ref":"total@prod","event":{"amount":21},"timeoutMs":500}`)
	if err != nil {
		t.Fatal(err)
	}
	var res rt.InvokeResponse
	if err := json.Unmarshal([]byte(got), &res); err != nil {
		t.Fatal(err)
	}
	if res.ActivationID != "act-total" || res.StatusCode != http.StatusCreated || res.Body != `{"total":42}` || res.Headers["x-made"] != "1" {
		t.Fatalf("got %+v", res)
	}
	called := d.invoker.calls[0]
	if called.Namespace != "payments" || called.Ref.Function != "total" || called.Ref.Alias != "prod" || called.TimeoutMS != 500 ||
		!reflect.DeepEqual(called.Event, map[string]any{"amount": 21.0}) {
		t.Fatalf("the call was %+v", called)
	}
	for _, tc := range []struct {
		args string
		code cserrors.Code
	}{
		{`{"ref":"other"}`, cserrors.CSRuntimeCapDenied},
		{`{"ref":1}`, cserrors.CSValidationFailed},
		{`{"ref":"total","timeoutMs":-1}`, cserrors.CSValidationFailed},
		{`{"ref":"declines","event":{}}`, cserrors.CSInvokeFailed},
	} {
		if _, err := call(t, h, "invoke", tc.args); codeOf(err) != tc.code {
			t.Fatalf("%s: %v, want %s", tc.args, err, tc.code)
		}
	}
	_, err = call(t, h, "invoke", `{"ref":"declines"}`)
	chosen := callErrorOf(err).FunctionError
	if chosen == nil || chosen.Code != "CARD_DECLINED" || chosen.Message != "the card was declined" || chosen.Retryable == nil || *chosen.Retryable {
		t.Fatalf("the failure the called function chose: %+v", chosen)
	}
	if other := callErrorOf(cserrors.New(cserrors.CSRuntimeCapDenied, "no")); other.FunctionError != nil {
		t.Fatalf("a refusal carries %+v", other.FunctionError)
	}
}
