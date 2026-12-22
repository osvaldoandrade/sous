package runtime

import (
	"encoding/json"
	"errors"

	"github.com/dop251/goja"
)

// jsJSON makes values of a cs-js function out of JSON: objects of the
// runtime's own, whose keys come in the order of the text, as JSON.parse
// gives them. goja wraps a Go map instead as an object whose keys come in a
// new order every time they are read, so that the same value encodes and
// lists its keys differently from one invocation to the next.
type jsJSON struct {
	rt    *goja.Runtime
	parse goja.Callable
}

// newJSJSON takes JSON.parse of rt as it is before any code of the function
// runs, so that what the function does to JSON changes nothing it is given.
func newJSJSON(rt *goja.Runtime) (*jsJSON, error) {
	jsonObj := rt.GlobalObject().Get("JSON")
	if jsonObj == nil {
		return nil, errors.New("the runtime has no JSON")
	}
	parse, ok := goja.AssertFunction(jsonObj.ToObject(rt).Get("parse"))
	if !ok {
		return nil, errors.New("the runtime has no JSON.parse")
	}
	return &jsJSON{rt: rt, parse: parse}, nil
}

// text is the value text holds as JSON. It fails as JSON.parse does for
// text that is not JSON.
func (j *jsJSON) text(text string) (goja.Value, error) {
	return j.parse(goja.Undefined(), j.rt.ToValue(text))
}

// value is v, a value JSON can hold, as a value of the function: v encoded
// and read again, the keys of its maps sorted as encoding/json writes them.
func (j *jsJSON) value(v any) (goja.Value, error) {
	if v == nil {
		return goja.Null(), nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return j.text(string(raw))
}
