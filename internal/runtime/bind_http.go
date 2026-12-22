package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/dop251/goja"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// bindHTTP exposes cs.http.fetch(url, options), a request the host makes
// for the function (Host.Fetch). The tenant's egress policy is the one on
// ctx, current when the invocation was dispatched. The body of the request
// may be text, bytes or a JSON value, and the answer reads as text, JSON or
// bytes, as the Fetch API reads one; what the host checks and limits of a
// request is the same in every runtime.
func bindHTTP(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	js, err := newJSTypes(rt)
	if err != nil {
		return err
	}
	jsonObj := rt.Get("JSON").ToObject(rt)
	stringify, okStringify := goja.AssertFunction(jsonObj.Get("stringify"))
	parse, okParse := goja.AssertFunction(jsonObj.Get("parse"))
	if !okStringify || !okParse {
		return errors.New("the runtime has no JSON")
	}
	f := &fetcher{js: js, stringify: stringify, parse: parse}
	httpObj := rt.NewObject()
	if err := httpObj.Set("fetch", func(call goja.FunctionCall) goja.Value {
		req := f.request(call.Argument(1))
		req.URL = call.Argument(0).String()
		resp, err := h.Fetch(ctx, req)
		if err != nil {
			throw(rt, err)
		}
		return f.answer(resp)
	}); err != nil {
		return err
	}
	return csObj.Set("http", httpObj)
}

// fetcher turns what a cs-js function gives cs.http.fetch into a
// FetchRequest, and a FetchResponse into what the function gets back, with
// the JSON of the runtime as it was before the function ran.
type fetcher struct {
	js               *jsTypes
	stringify, parse goja.Callable
}

// request reads the options argument of cs.http.fetch: method, headers,
// body and timeoutMs, any of them or none. What is missing, undefined or
// null keeps its default: GET, no headers, no body.
func (f *fetcher) request(arg goja.Value) FetchRequest {
	req := FetchRequest{Headers: map[string]string{}}
	if !present(arg) {
		return req
	}
	obj := arg.ToObject(f.js.rt)
	if m := obj.Get("method"); present(m) {
		req.Method = strings.ToUpper(m.String())
	}
	if h := obj.Get("headers"); present(h) {
		if exported, ok := h.Export().(map[string]any); ok {
			for k, v := range exported {
				req.Headers[k] = fmt.Sprintf("%v", v)
			}
		}
	}
	if t := obj.Get("timeoutMs"); present(t) {
		req.TimeoutMS = int(t.ToInteger())
	}
	if b := obj.Get("body"); present(b) {
		f.body(&req, b)
	}
	return req
}

// body sets the body of req to b: a string as it is, the bytes of an
// ArrayBuffer, a typed array or a DataView as they are, and any other value
// as JSON, with the header content-type: application/json unless req names
// a content-type. A value JSON cannot hold, such as a function, fails with
// CS_VALIDATION_FAILED; one whose encoding throws, such as a BigInt, throws
// what it threw.
func (f *fetcher) body(req *FetchRequest, b goja.Value) {
	if text, ok := b.(goja.String); ok {
		req.Body = text.String()
		return
	}
	if obj, ok := b.(*goja.Object); ok && obj.ClassName() == "String" {
		req.Body = obj.String()
		return
	}
	if data, ok := f.js.readBytes(b); ok {
		req.Body, req.IsBase64Encoded = base64.StdEncoding.EncodeToString(data), true
		return
	}
	encoded, err := f.stringify(goja.Undefined(), b)
	if err != nil {
		panic(err)
	}
	if goja.IsUndefined(encoded) {
		throw(f.js.rt, cserrors.New(cserrors.CSValidationFailed, "the body of the request cannot be encoded as JSON"))
	}
	req.Body = encoded.String()
	for name := range req.Headers {
		if strings.EqualFold(name, "content-type") {
			return
		}
	}
	req.Headers["content-type"] = "application/json"
}

// answer is resp as the function gets it: status, ok (a status from 200 to
// 299), headers by their names in lower case, body in base64 and
// isBase64Encoded, and the methods text(), json(), bytes() and
// arrayBuffer(), which read the body as the Response of the Fetch API does:
// text as UTF-8 without a byte order mark. They return their value at once;
// a function may await it, as it would a Response's.
func (f *fetcher) answer(resp FetchResponse) goja.Value {
	rt := f.js.rt
	headers := rt.NewObject()
	for _, name := range slices.Sorted(maps.Keys(resp.Headers)) {
		f.js.must(headers.Set(name, resp.Headers[name]))
	}
	obj := rt.NewObject()
	for _, field := range []struct {
		name  string
		value any
	}{
		{"status", resp.Status},
		{"ok", resp.Status >= 200 && resp.Status <= 299},
		{"headers", headers},
		{"body", resp.Body},
		{"isBase64Encoded", resp.IsBase64Encoded},
	} {
		f.js.must(obj.Set(field.name, field.value))
	}
	var data []byte
	read := false
	body := func() []byte {
		if !read {
			data, _ = base64.StdEncoding.DecodeString(resp.Body)
			read = true
		}
		return data
	}
	text := func() goja.Value {
		decoded, _ := newUTF8Decoder(false, false).decode(body(), false)
		return rt.ToValue(decoded)
	}
	methods := map[string]func(goja.FunctionCall) goja.Value{
		"text": func(goja.FunctionCall) goja.Value { return text() },
		"json": func(goja.FunctionCall) goja.Value {
			value, err := f.parse(goja.Undefined(), text())
			if err != nil {
				panic(err)
			}
			return value
		},
		"bytes": func(goja.FunctionCall) goja.Value { return f.js.bytes(bytes.Clone(body())) },
		"arrayBuffer": func(goja.FunctionCall) goja.Value {
			return rt.ToValue(rt.NewArrayBuffer(bytes.Clone(body())))
		},
	}
	for _, name := range slices.Sorted(maps.Keys(methods)) {
		f.js.must(obj.DefineDataProperty(name, rt.ToValue(methods[name]), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE))
	}
	return obj
}

// present reports whether v holds a value. goja gives nil for a property an
// object does not have, which is neither undefined nor null.
func present(v goja.Value) bool {
	return v != nil && !goja.IsUndefined(v) && !goja.IsNull(v)
}
