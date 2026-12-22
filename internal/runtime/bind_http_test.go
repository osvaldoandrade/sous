package runtime

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// fetchServer answers each path of the tests: bodies of text, JSON and
// bytes, and /echo, which answers what it was sent as JSON.
func fetchServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/text":
			_, _ = w.Write([]byte("héllo wörld ✓"))
		case "/bom":
			_, _ = w.Write([]byte("\xEF\xBB\xBFhi"))
		case "/invalid":
			_, _ = w.Write([]byte{'f', 0xFF, 'o', 0xE2, 0x82})
		case "/json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"z":1,"a":[true,null,"ü"],"m":{"y":2,"b":3}}`))
		case "/bytes":
			_, _ = w.Write([]byte{0, 1, 2, 255})
		case "/empty":
			w.WriteHeader(http.StatusNoContent)
		case "/missing":
			http.NotFound(w, r)
		case "/echo":
			body, _ := io.ReadAll(r.Body)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"method":      r.Method,
				"contentType": r.Header.Get("Content-Type"),
				"body":        base64.StdEncoding.EncodeToString(body),
			})
		default:
			_, _ = w.Write([]byte("not json"))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// fetching runs a function that fetches from srv, whose URL it gets as
// event.url, and returns what it answered.
func fetching(t *testing.T, srv *httptest.Server, src string) map[string]any {
	t.Helper()
	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	manifest.Capabilities.HTTP.TimeoutMS = 2000
	manifest.Limits.TimeoutMS = 3000
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
	out := r.Execute(t.Context(), buildBundle(t, manifest, src), invocationReq("api", map[string]any{"url": srv.URL}, time.Now().Add(3*time.Second)))
	return answer(t, out)
}

// What cs.http.fetch answers reads as text, as JSON or as bytes, as the
// Response of the Fetch API does, and keeps its body in base64.
func TestTheAnswerOfAFetchReadsAsTextJSONOrBytes(t *testing.T) {
	srv := fetchServer(t)
	cases := []struct{ name, expr, want string }{
		{"text", `cs.http.fetch(event.url + "/text").text()`, `"héllo wörld ✓"`},
		{"text awaited", `await cs.http.fetch(event.url + "/text").text()`, `"héllo wörld ✓"`},
		{"text without its mark of order", `cs.http.fetch(event.url + "/bom").text()`, `"hi"`},
		{"text of bytes that are not UTF-8", `Array.from(cs.http.fetch(event.url + "/invalid").text(), (c) => c.codePointAt(0))`, `[102,65533,111,65533]`},
		{"no text", `cs.http.fetch(event.url + "/empty").text()`, `""`},
		{"json in its order", `JSON.stringify(cs.http.fetch(event.url + "/json").json())`, `"{\"z\":1,\"a\":[true,null,\"ü\"],\"m\":{\"y\":2,\"b\":3}}"`},
		{"json awaited", `(await (await cs.http.fetch(event.url + "/json")).json()).m.b`, `3`},
		{"bytes", `Array.from(cs.http.fetch(event.url + "/bytes").bytes())`, `[0,1,2,255]`},
		{"bytes of their own", `(() => { const res = cs.http.fetch(event.url + "/bytes"); const b = res.bytes(); b[0] = 9; return [b instanceof Uint8Array, res.bytes()[0]] })()`, `[true,0]`},
		{"an array buffer", `(() => { const ab = cs.http.fetch(event.url + "/bytes").arrayBuffer(); return [ab instanceof ArrayBuffer, ab.byteLength, new Uint8Array(ab)[3]] })()`, `[true,4,255]`},
		{"the body in base64", `(() => { const res = cs.http.fetch(event.url + "/bytes"); return [res.body, res.isBase64Encoded, res.status, res.ok] })()`, `["AAEC/w==",true,200,true]`},
		{"a status that is not ok", `(() => { const res = cs.http.fetch(event.url + "/missing"); return [res.status, res.ok] })()`, `[404,false]`},
		{"headers by their lower-case names", `cs.http.fetch(event.url + "/json").headers["content-type"]`, `"application/json"`},
		{"the fields of the answer", `Object.keys(cs.http.fetch(event.url + "/text"))`, `["status","ok","headers","body","isBase64Encoded"]`},
		{"text that is not JSON", `(() => { try { cs.http.fetch(event.url + "/other").json(); return "parsed" } catch (e) { return e instanceof SyntaxError } })()`, `true`},
		{"the answer as JSON", `JSON.parse(JSON.stringify(cs.http.fetch(event.url + "/bytes"))).body`, `"AAEC/w=="`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fetching(t, srv, `export default async function(event) { return { got: `+tc.expr+` } }`)
			if raw := mustJSON(t, got["got"]); raw != tc.want {
				t.Fatalf("got %s, want %s", raw, tc.want)
			}
		})
	}
}

// echoed is what /echo answered: the method, the content-type and the body
// of the request.
type echoed struct {
	Method      string `json:"method"`
	ContentType string `json:"contentType"`
	Body        []byte `json:"body"`
}

// The body of a request is text, bytes or a JSON value: text and bytes go
// as they are, a JSON value as JSON with its content-type, unless the
// request sets one.
func TestTheBodyOfAFetchIsTextBytesOrJSON(t *testing.T) {
	srv := fetchServer(t)
	cases := []struct {
		name, options string
		want          echoed
	}{
		{"text", `{ method: "POST", body: "x=1" }`, echoed{"POST", "", []byte("x=1")}},
		{"a string object", `{ method: "POST", body: new String("s") }`, echoed{"POST", "", []byte("s")}},
		{"text with a type", `{ method: "PUT", body: "<a/>", headers: { "content-type": "application/xml" } }`, echoed{"PUT", "application/xml", []byte("<a/>")}},
		{"bytes", `{ method: "POST", body: new Uint8Array([0, 255, 1]) }`, echoed{"POST", "", []byte{0, 255, 1}}},
		{"bytes of part of a buffer", `{ method: "POST", body: new Uint8Array(new Uint8Array([9, 1, 2, 9]).buffer, 1, 2) }`, echoed{"POST", "", []byte{1, 2}}},
		{"an array buffer", `{ method: "POST", body: new Uint8Array([7, 8]).buffer }`, echoed{"POST", "", []byte{7, 8}}},
		{"a data view", `{ method: "POST", body: new DataView(new Uint8Array([1, 2, 3, 4]).buffer, 2) }`, echoed{"POST", "", []byte{3, 4}}},
		{"a typed array of words", `{ method: "POST", body: new Uint16Array([0x0201, 0x0403]) }`, echoed{"POST", "", []byte{1, 2, 3, 4}}},
		{"an object", `{ method: "POST", body: { z: 1, a: [true, null] } }`, echoed{"POST", "application/json", []byte(`{"z":1,"a":[true,null]}`)}},
		{"an object with a type of its own", `{ method: "POST", body: { a: 1 }, headers: { "Content-Type": "application/vnd.api+json" } }`, echoed{"POST", "application/vnd.api+json", []byte(`{"a":1}`)}},
		{"an array", `{ method: "POST", body: [1, "two"] }`, echoed{"POST", "application/json", []byte(`[1,"two"]`)}},
		{"a number", `{ method: "POST", body: 42 }`, echoed{"POST", "application/json", []byte(`42`)}},
		{"a boolean", `{ method: "POST", body: false }`, echoed{"POST", "application/json", []byte(`false`)}},
		{"a value with toJSON", `{ method: "POST", body: { toJSON() { return { as: "json" } } } }`, echoed{"POST", "application/json", []byte(`{"as":"json"}`)}},
		{"no body", `{ method: "POST", body: null }`, echoed{"POST", "", nil}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fetching(t, srv, `export default function(event) { return { got: cs.http.fetch(event.url + "/echo", `+tc.options+`).json() } }`)
			var e echoed
			if err := json.Unmarshal([]byte(mustJSON(t, got["got"])), &e); err != nil {
				t.Fatal(err)
			}
			if e.Method != tc.want.Method || e.ContentType != tc.want.ContentType || string(e.Body) != string(tc.want.Body) {
				t.Fatalf("the request was %s %q %q, want %s %q %q", e.Method, e.ContentType, e.Body, tc.want.Method, tc.want.ContentType, tc.want.Body)
			}
		})
	}
}

// A body that cannot be sent fails the call before anything is sent: a
// value JSON cannot hold is refused with CS_VALIDATION_FAILED, and one whose
// encoding throws throws what it threw.
func TestABodyThatCannotBeSentFailsTheFetch(t *testing.T) {
	srv := fetchServer(t)
	cases := []struct{ name, body, want string }{
		{"a function", `() => 1`, `"CS_VALIDATION_FAILED"`},
		{"a symbol", `Symbol("s")`, `"CS_VALIDATION_FAILED"`},
		{"a bigint", `10n`, `"TypeError"`},
		{"a value whose toJSON throws", `{ toJSON() { throw new RangeError("no") } }`, `"RangeError"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fetching(t, srv, `export default function(event) {
  try { cs.http.fetch(event.url + "/echo", { method: "POST", body: `+tc.body+` }); return { got: "sent" } }
  catch (e) { return { got: e instanceof CsError ? e.code : e.name } }
}`)
			if raw := mustJSON(t, got["got"]); raw != tc.want {
				t.Fatalf("got %s, want %s", raw, tc.want)
			}
		})
	}
}
