package runtime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// logged runs a function whose body is calls and returns the lines it
// logged.
func logged(t *testing.T, ctx context.Context, calls string) []string {
	t.Helper()
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	src := "export default function() {\n" + calls + "\n  return { statusCode: 200 }\n}"
	out := r.Execute(ctx, buildBundle(t, baseManifest(), src), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
	if out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	return out.Logs
}

// cs.log writes one line of what it is given, "[level] message": a string as
// it is and any other value as JSON, several values joined by a space.
func TestCsLogWritesItsValuesOnOneLine(t *testing.T) {
	cases := []struct{ name, call, want string }{
		{"a string", `cs.log.info("starting")`, `[info] starting`},
		{"an object", `cs.log.warn({ b: 1, a: [2, "x"] })`, `[warn] {"a":[2,"x"],"b":1}`},
		{"a number", `cs.log.error(7)`, `[error] 7`},
		{"undefined", `cs.log.info(undefined)`, `[info] null`},
		{"nothing", `cs.log.info()`, `[info] `},
		{"several", `cs.log.info("order", 42, { ok: true }, [1], null, false, "done")`, `[info] order 42 {"ok":true} [1] null false done`},
		{"several strings", `cs.log.warn("a", "b")`, `[warn] a b`},
		{"bytes", `cs.log.info(new Uint8Array([1, 2]))`, `[info] "AQI="`},
		{"an object that holds itself", `const o = { name: "o" }; o.self = o; cs.log.info(o)`, `[info] {"name":"o","self":"[Circular]"}`},
		{"an array that holds itself", `const a = [1]; a.push(a); cs.log.info(a)`, `[info] [1,"[Circular]"]`},
		{"the same object twice", `const o = { n: 1 }; cs.log.info({ a: o, b: o })`, `[info] {"a":{"n":1},"b":{"n":1}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := logged(t, t.Context(), tc.call); len(got) != 1 || got[0] != tc.want {
				t.Fatalf("logged %q, want %q", got, tc.want)
			}
		})
	}
}

// errorLine is an Error as cs.log writes it.
type errorLine struct {
	Name      string     `json:"name"`
	Message   string     `json:"message"`
	Stack     string     `json:"stack"`
	Code      string     `json:"code"`
	Retryable *bool      `json:"retryable"`
	Cause     *errorLine `json:"cause"`
	ID        any        `json:"id"`
}

// An Error is logged as its name, its message and its stack, with its own
// fields, such as the code of a CsError, and its cause, wherever it is in
// what is logged.
func TestCsLogWritesAnError(t *testing.T) {
	cases := []struct {
		name, call, prefix, path string
		check                    func(t *testing.T, e errorLine)
	}{
		{"an error", `cs.log.error(new TypeError("boom"))`, "[error] ", "", func(t *testing.T, e errorLine) {
			if e.Name != "TypeError" || e.Message != "boom" || !strings.HasPrefix(e.Stack, "TypeError: boom") || !strings.Contains(e.Stack, "at __cs_default") {
				t.Fatalf("got %+v", e)
			}
		}},
		{"after a message", `cs.log.error("failed:", new Error("boom"))`, "[error] failed: ", "", func(t *testing.T, e errorLine) {
			if e.Name != "Error" || e.Message != "boom" {
				t.Fatalf("got %+v", e)
			}
		}},
		{"in an object", `cs.log.warn({ err: new RangeError("far") })`, "[warn] ", "err", func(t *testing.T, e errorLine) {
			if e.Name != "RangeError" || e.Message != "far" || e.Stack == "" {
				t.Fatalf("got %+v", e)
			}
		}},
		{"a CsError", `cs.log.error(new CsError("ORDER_MISSING", "no such order", { retryable: false }))`, "[error] ", "", func(t *testing.T, e errorLine) {
			if e.Name != "CsError" || e.Code != "ORDER_MISSING" || e.Retryable == nil || *e.Retryable || e.Message != "no such order" {
				t.Fatalf("got %+v", e)
			}
		}},
		{"a host error", `try { cs.kv.get("other:key") } catch (e) { cs.log.error(e) }`, "[error] ", "", func(t *testing.T, e errorLine) {
			if e.Name != "CsError" || e.Code != "CS_RUNTIME_CAPABILITY_DENIED" || e.Retryable == nil || *e.Retryable || !strings.HasPrefix(e.Message, "CS_RUNTIME_CAPABILITY_DENIED: ") {
				t.Fatalf("got %+v", e)
			}
		}},
		{"with a cause", `cs.log.error(new Error("outer", { cause: new Error("inner") }))`, "[error] ", "", func(t *testing.T, e errorLine) {
			if e.Message != "outer" || e.Cause == nil || e.Cause.Message != "inner" || e.Cause.Name != "Error" {
				t.Fatalf("got %+v", e)
			}
		}},
		{"with fields of its own", `const e = new Error("x"); e.id = 7; cs.log.error(e)`, "[error] ", "", func(t *testing.T, e errorLine) {
			if e.ID != float64(7) || e.Message != "x" {
				t.Fatalf("got %+v", e)
			}
		}},
		{"of a subclass", `class Mine extends Error { constructor(m) { super(m); this.name = "Mine" } }; cs.log.error(new Mine("mine"))`, "[error] ", "", func(t *testing.T, e errorLine) {
			if e.Name != "Mine" || e.Message != "mine" || !strings.HasPrefix(e.Stack, "Mine: mine") {
				t.Fatalf("got %+v", e)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lines := logged(t, t.Context(), tc.call)
			if len(lines) != 1 || !strings.HasPrefix(lines[0], tc.prefix) {
				t.Fatalf("logged %q", lines)
			}
			raw := []byte(strings.TrimPrefix(lines[0], tc.prefix))
			if tc.path != "" {
				var outer map[string]json.RawMessage
				if err := json.Unmarshal(raw, &outer); err != nil {
					t.Fatalf("%s: %v", raw, err)
				}
				raw = outer[tc.path]
			}
			var e errorLine
			if err := json.Unmarshal(raw, &e); err != nil {
				t.Fatalf("%s: %v", raw, err)
			}
			tc.check(t, e)
		})
	}
}

// A value with more values in it than a call reads one by one is written as
// goja exports it, as before errors were written.
func TestCsLogWritesAHugeValueAsItIs(t *testing.T) {
	lines := logged(t, t.Context(), `const a = []; a.length = 20000; a[0] = new Error("x"); cs.log.info(a)
  cs.log.info([new Error("y")])`)
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "[info] [{},null,null") || strings.Count(lines[0], "null") != 19999 {
		t.Fatalf("logged %.80q", lines)
	}
	if !strings.HasPrefix(lines[1], `[info] [{"message":"y","name":"Error"`) {
		t.Fatalf("logged %q", lines[1])
	}
}

// The secrets of the version are taken out of every value of a line,
// errors included.
func TestCsLogTakesTheSecretsOutOfEveryValue(t *testing.T) {
	ctx := WithEnv(t.Context(), map[string]string{"API_KEY": "s3cr3t-value"})
	lines := logged(t, ctx, `const k = cs.env.get("API_KEY")
  cs.log.info("key", k, { k })
  cs.log.error(new Error("the key " + k + " was refused"))`)
	if len(lines) != 2 {
		t.Fatalf("logged %q", lines)
	}
	for _, line := range lines {
		if strings.Contains(line, "s3cr3t") || !strings.Contains(line, "[redacted]") {
			t.Fatalf("a line keeps the secret: %q", line)
		}
	}
}
