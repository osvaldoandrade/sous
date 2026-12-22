package runtime

import (
	"encoding/base64"
	"errors"
	"reflect"
	"strings"

	"github.com/dop251/goja"
)

// textDecoderKey keys, on a TextDecoder, the state of its decoder.
var textDecoderKey = goja.NewSymbol("cs.TextDecoder")

// bindEncoding installs the helpers of base64 and UTF-8 that goja lacks,
// under the names the Web and ECMAScript give them and with the behaviour
// their standards define, so that a function that uses them runs unchanged
// in other JavaScript runtimes: atob and btoa, TextEncoder and TextDecoder
// for UTF-8, and Uint8Array.fromBase64 and Uint8Array.prototype.toBase64.
// They run in the function and reach nothing of the platform.
func bindEncoding(rt *goja.Runtime) error {
	js, err := newJSTypes(rt)
	if err != nil {
		return err
	}
	encoder, err := js.class("TextEncoder", func(this *goja.Object, _ goja.ConstructorCall) {
		js.define(this, "encoding", rt.ToValue("utf-8"))
	}, map[string]func(goja.FunctionCall) goja.Value{
		"encode": func(call goja.FunctionCall) goja.Value {
			input := ""
			if arg := call.Argument(0); !goja.IsUndefined(arg) {
				input = arg.ToString().String()
			}
			return js.bytes([]byte(input))
		},
	})
	if err != nil {
		return err
	}
	decoder, err := js.class("TextDecoder", js.newTextDecoder, map[string]func(goja.FunctionCall) goja.Value{
		"decode": js.decodeText,
	})
	if err != nil {
		return err
	}
	globals := map[string]goja.Value{
		"atob":        js.function("atob", js.atob),
		"btoa":        js.function("btoa", js.btoa),
		"TextEncoder": encoder,
		"TextDecoder": decoder,
	}
	for name, value := range globals {
		if err := rt.GlobalObject().DefineDataProperty(name, value, goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE); err != nil {
			return err
		}
	}
	if err := js.uint8Array.DefineDataProperty("fromBase64", js.function("fromBase64", js.fromBase64), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE); err != nil {
		return err
	}
	return js.uint8Proto.DefineDataProperty("toBase64", js.function("toBase64", js.toBase64), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE)
}

// jsTypes are the constructors of a cs-js runtime the helpers make and read
// values with, taken before the function runs, so that a function that
// replaces a global does not change what the helpers do.
type jsTypes struct {
	rt          *goja.Runtime
	errorCtor   *goja.Object
	syntaxError *goja.Object
	rangeError  *goja.Object
	uint8Array  *goja.Object
	uint8Proto  *goja.Object
	isView      goja.Callable
}

func newJSTypes(rt *goja.Runtime) (*jsTypes, error) {
	js := &jsTypes{rt: rt}
	for name, into := range map[string]**goja.Object{"Error": &js.errorCtor, "SyntaxError": &js.syntaxError, "RangeError": &js.rangeError, "Uint8Array": &js.uint8Array} {
		ctor, ok := rt.Get(name).(*goja.Object)
		if !ok {
			return nil, errors.New("the runtime has no " + name)
		}
		*into = ctor
	}
	proto, ok := js.uint8Array.Get("prototype").(*goja.Object)
	if !ok {
		return nil, errors.New("the runtime has no Uint8Array.prototype")
	}
	js.uint8Proto = proto
	isView, ok := goja.AssertFunction(rt.Get("ArrayBuffer").ToObject(rt).Get("isView"))
	if !ok {
		return nil, errors.New("the runtime has no ArrayBuffer.isView")
	}
	js.isView = isView
	return js, nil
}

// class returns a constructor named name whose prototype has methods, and
// that makes its objects with init. Like the constructors of goja, it
// makes one when called without new as well.
func (js *jsTypes) class(name string, init func(this *goja.Object, args goja.ConstructorCall), methods map[string]func(goja.FunctionCall) goja.Value) (*goja.Object, error) {
	rt := js.rt
	var proto *goja.Object
	ctor, ok := rt.ToValue(func(call goja.ConstructorCall) *goja.Object {
		return js.construct(proto, call, init)
	}).(*goja.Object)
	if !ok {
		return nil, errors.New(name + " is not an object")
	}
	if err := ctor.DefineDataProperty("name", rt.ToValue(name), goja.FLAG_FALSE, goja.FLAG_TRUE, goja.FLAG_FALSE); err != nil {
		return nil, err
	}
	proto = ctor.Get("prototype").ToObject(rt)
	for method, fn := range methods {
		if err := proto.DefineDataProperty(method, js.function(method, fn), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE); err != nil {
			return nil, err
		}
	}
	return ctor, nil
}

// construct makes a new object of a class whose prototype is proto, or of
// the subclass whose constructor call.NewTarget is, and sets it up with
// init. It never sets up call.This otherwise, which is what a call without
// new was made on.
func (js *jsTypes) construct(proto *goja.Object, call goja.ConstructorCall, init func(*goja.Object, goja.ConstructorCall)) *goja.Object {
	if call.NewTarget != nil && call.This != nil && call.This.Prototype() != nil {
		proto = call.This.Prototype()
	}
	obj := js.rt.NewObject()
	js.must(obj.SetPrototype(proto))
	init(obj, call)
	return obj
}

// function is fn as a function of JavaScript named name.
func (js *jsTypes) function(name string, fn func(goja.FunctionCall) goja.Value) goja.Value {
	f := js.rt.ToValue(fn)
	if obj, ok := f.(*goja.Object); ok {
		js.must(obj.DefineDataProperty("name", js.rt.ToValue(name), goja.FLAG_FALSE, goja.FLAG_TRUE, goja.FLAG_FALSE))
	}
	return f
}

// must panics with err, which only a runtime that cannot set up a value of
// its own fails with; the invocation fails with ErrRuntimePanic.
func (js *jsTypes) must(err error) {
	if err != nil {
		panic(err)
	}
}

// define gives obj a field the function can read and not change.
func (js *jsTypes) define(obj *goja.Object, name string, value goja.Value) {
	if err := obj.DefineDataProperty(name, value, goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_FALSE); err != nil {
		panic(err)
	}
}

// fail throws a new error of the constructor ctor, saying message, named
// name when it is set.
func (js *jsTypes) fail(ctor *goja.Object, name, message string) {
	obj, err := js.rt.New(ctor, js.rt.ToValue(message))
	if err != nil {
		panic(err)
	}
	if name != "" {
		_ = obj.DefineDataProperty("name", js.rt.ToValue(name), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE)
	}
	panic(obj)
}

// bytes is a new Uint8Array over data.
func (js *jsTypes) bytes(data []byte) goja.Value {
	arr, err := js.rt.New(js.uint8Array, js.rt.ToValue(js.rt.NewArrayBuffer(data)))
	if err != nil {
		panic(err)
	}
	return arr
}

// readBytes returns the bytes v holds when it is an ArrayBuffer, a typed
// array or a DataView: the bytes it views, not a copy.
func (js *jsTypes) readBytes(v goja.Value) ([]byte, bool) {
	obj, ok := v.(*goja.Object)
	if !ok {
		return nil, false
	}
	if obj.ExportType() == reflect.TypeFor[goja.ArrayBuffer]() {
		buf, ok := obj.Export().(goja.ArrayBuffer)
		return buf.Bytes(), ok
	}
	if view, err := js.isView(goja.Undefined(), obj); err != nil || !view.ToBoolean() {
		return nil, false
	}
	buf, ok := obj.Get("buffer").Export().(goja.ArrayBuffer)
	if !ok {
		return nil, false
	}
	data := buf.Bytes()
	offset, length := obj.Get("byteOffset").ToInteger(), obj.Get("byteLength").ToInteger()
	if offset < 0 || length < 0 || offset > int64(len(data)) || length > int64(len(data))-offset {
		return nil, false
	}
	return data[offset : offset+length], true
}

// isUint8Array reports whether v is a Uint8Array.
func (js *jsTypes) isUint8Array(v goja.Value) bool {
	obj, ok := v.(*goja.Object)
	if !ok || obj.ExportType() != reflect.TypeFor[[]byte]() {
		return false
	}
	for p := obj.Prototype(); p != nil; p = p.Prototype() {
		if p == js.uint8Proto {
			return true
		}
	}
	return false
}

// atob is the atob of the Web: base64 to a string of bytes.
func (js *jsTypes) atob(call goja.FunctionCall) goja.Value {
	if len(call.Arguments) == 0 {
		panic(js.rt.NewTypeError("atob takes 1 argument"))
	}
	data, ok := forgivingBase64(call.Argument(0).ToString().String())
	if !ok {
		js.fail(js.errorCtor, "InvalidCharacterError", "The string to be decoded is not correctly encoded.")
	}
	return js.rt.ToValue(latin1Text(data))
}

// btoa is the btoa of the Web: a string of bytes to base64.
func (js *jsTypes) btoa(call goja.FunctionCall) goja.Value {
	if len(call.Arguments) == 0 {
		panic(js.rt.NewTypeError("btoa takes 1 argument"))
	}
	data, ok := latin1Bytes(call.Argument(0).ToString().String())
	if !ok {
		js.fail(js.errorCtor, "InvalidCharacterError", "The string to be encoded contains characters outside of the Latin1 range.")
	}
	return js.rt.ToValue(base64.StdEncoding.EncodeToString(data))
}

// options is the options argument of a helper: nil when it is undefined or
// null, the object otherwise; anything else is a TypeError.
func (js *jsTypes) options(arg goja.Value) *goja.Object {
	if arg == nil || goja.IsUndefined(arg) || goja.IsNull(arg) {
		return nil
	}
	obj, ok := arg.(*goja.Object)
	if !ok {
		panic(js.rt.NewTypeError("the options are not an object"))
	}
	return obj
}

// choice is the option name of options, one of allowed, or the first of
// allowed when it is not given.
func (js *jsTypes) choice(options *goja.Object, name string, allowed ...string) string {
	if options == nil {
		return allowed[0]
	}
	v := options.Get(name)
	if v == nil || goja.IsUndefined(v) {
		return allowed[0]
	}
	if s, ok := v.(goja.String); ok {
		for _, a := range allowed {
			if s.String() == a {
				return a
			}
		}
	}
	panic(js.rt.NewTypeError("the option " + name + " is one of " + strings.Join(allowed, ", ")))
}

// fromBase64 is Uint8Array.fromBase64(string, {alphabet, lastChunkHandling}).
func (js *jsTypes) fromBase64(call goja.FunctionCall) goja.Value {
	s, ok := call.Argument(0).(goja.String)
	if !ok {
		panic(js.rt.NewTypeError("Uint8Array.fromBase64 takes a string"))
	}
	options := js.options(call.Argument(1))
	url := js.choice(options, "alphabet", "base64", "base64url") == "base64url"
	last := map[string]lastChunkHandling{"loose": chunkLoose, "strict": chunkStrict, "stop-before-partial": chunkStopBeforePartial}[js.choice(options, "lastChunkHandling", "loose", "strict", "stop-before-partial")]
	data, err := fromBase64(s.String(), url, last)
	if err != nil {
		js.fail(js.syntaxError, "", err.Error())
	}
	return js.bytes(data)
}

// toBase64 is Uint8Array.prototype.toBase64({alphabet, omitPadding}).
func (js *jsTypes) toBase64(call goja.FunctionCall) goja.Value {
	if !js.isUint8Array(call.This) {
		panic(js.rt.NewTypeError("toBase64 is a method of a Uint8Array"))
	}
	options := js.options(call.Argument(0))
	encoding := base64.StdEncoding
	if js.choice(options, "alphabet", "base64", "base64url") == "base64url" {
		encoding = base64.URLEncoding
	}
	if flag(options, "omitPadding") {
		encoding = encoding.WithPadding(base64.NoPadding)
	}
	data, _ := call.This.Export().([]byte)
	return js.rt.ToValue(encoding.EncodeToString(data))
}

// newTextDecoder sets up new TextDecoder(label, {fatal, ignoreBOM}), which
// decodes UTF-8 and nothing else.
func (js *jsTypes) newTextDecoder(this *goja.Object, call goja.ConstructorCall) {
	if label := call.Argument(0); !goja.IsUndefined(label) && !isUTF8Label(label.ToString().String()) {
		js.fail(js.rangeError, "", "The encoding label provided ('"+label.String()+"') is invalid.")
	}
	options := js.options(call.Argument(1))
	fatal, ignoreBOM := flag(options, "fatal"), flag(options, "ignoreBOM")
	if err := this.DefineDataPropertySymbol(textDecoderKey, js.rt.ToValue(newUTF8Decoder(fatal, ignoreBOM)), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_FALSE); err != nil {
		panic(err)
	}
	js.define(this, "encoding", js.rt.ToValue("utf-8"))
	js.define(this, "fatal", js.rt.ToValue(fatal))
	js.define(this, "ignoreBOM", js.rt.ToValue(ignoreBOM))
}

// decodeText is TextDecoder.prototype.decode(input, {stream}).
func (js *jsTypes) decodeText(call goja.FunctionCall) goja.Value {
	var d *utf8Decoder
	if this, ok := call.This.(*goja.Object); ok {
		if held := this.GetSymbol(textDecoderKey); held != nil {
			d, _ = held.Export().(*utf8Decoder)
		}
	}
	if d == nil {
		panic(js.rt.NewTypeError("decode is a method of a TextDecoder"))
	}
	var in []byte
	if input := call.Argument(0); !goja.IsUndefined(input) {
		data, ok := js.readBytes(input)
		if !ok {
			panic(js.rt.NewTypeError("TextDecoder decodes an ArrayBuffer, a typed array or a DataView"))
		}
		in = data
	}
	out, err := d.decode(in, flag(js.options(call.Argument(1)), "stream"))
	if err != nil {
		panic(js.rt.NewTypeError(err.Error()))
	}
	return js.rt.ToValue(out)
}

// flag is the option name of options as a boolean, false when it is not
// given.
func flag(options *goja.Object, name string) bool {
	if options == nil {
		return false
	}
	v := options.Get(name)
	return v != nil && v.ToBoolean()
}

// isUTF8Label reports whether label names UTF-8 in the Encoding standard.
func isUTF8Label(label string) bool {
	switch strings.ToLower(strings.Trim(label, "\t\n\f\r ")) {
	case "unicode-1-1-utf-8", "unicode11utf8", "unicode20utf8", "utf-8", "utf8", "x-unicode20utf8":
		return true
	}
	return false
}
