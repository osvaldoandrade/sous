package runtime

import (
	"reflect"
	"strconv"
	"strings"

	"github.com/dop251/goja"
)

// bindLog exposes cs.log.info, cs.log.warn and cs.log.error, each a line of
// the log of h. A call writes what it is given on one line, the values
// joined by a space (logMessage).
func bindLog(rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	logObj := rt.NewObject()
	for _, level := range []string{LogInfo, LogWarn, LogError} {
		if err := logObj.Set(level, func(call goja.FunctionCall) goja.Value {
			h.Log(level, logMessage(call.Arguments))
			return goja.Undefined()
		}); err != nil {
			return err
		}
	}
	return csObj.Set("log", logObj)
}

// logMessage is what a call of cs.log writes of values, for Host.Log: one
// value as it is, a string as it is and any other value as JSON, and
// several values each so and joined by a space. An Error is written as its
// name, its message and its stack, wherever it is in a value (logWalk).
func logMessage(values []goja.Value) any {
	w := &logWalk{budget: maxLogValues}
	switch len(values) {
	case 0:
		return ""
	case 1:
		return w.value(values[0], nil)
	}
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = LogText(w.value(v, nil))
	}
	return strings.Join(parts, " ")
}

const (
	// maxLogDepth is how deep a logWalk goes into objects.
	maxLogDepth = 64
	// maxLogValues is how many values inside objects and arrays a logWalk
	// reads one by one. Past either limit a value is what goja exports of
	// it, as it was before errors were written: a call that logs a huge
	// value costs no more than it did, and its line is cut at the limit of
	// the log anyway.
	maxLogValues = 10000
)

// circular stands for an object inside itself.
const circular = "[Circular]"

// logWalk reads a value as the log writes it, within a budget of values.
type logWalk struct{ budget int }

// value is v as the log writes it: what goja exports of it, but for an
// Error, which is {name, message, stack} with its own fields and its cause,
// in an object or an array. An object inside itself is "[Circular]". within
// holds the objects v is inside of.
func (w *logWalk) value(v goja.Value, within []*goja.Object) any {
	obj, ok := v.(*goja.Object)
	if !ok || len(within) >= maxLogDepth {
		return exportedValue(v)
	}
	for _, outer := range within {
		if outer == obj {
			return circular
		}
	}
	within = append(within, obj)
	switch {
	case obj.ClassName() == "Error":
		return w.error(obj, within)
	case obj.ClassName() == "Array" && obj.ExportType() == reflect.TypeFor[[]any]():
		length := obj.Get("length").ToInteger()
		if length < 0 || length > int64(w.budget) {
			return obj.Export()
		}
		w.budget -= int(length)
		items := make([]any, 0, length)
		for i := range length {
			items = append(items, w.value(obj.Get(strconv.FormatInt(i, 10)), within))
		}
		return items
	case obj.ClassName() == "Object" && obj.ExportType() == reflect.TypeFor[map[string]any]():
		keys := obj.Keys()
		if len(keys) > w.budget {
			return obj.Export()
		}
		w.budget -= len(keys)
		return w.fields(obj, keys, within)
	default:
		return obj.Export()
	}
}

// error is an Error as the log writes it.
func (w *logWalk) error(obj *goja.Object, within []*goja.Object) map[string]any {
	keys := obj.Keys()
	w.budget -= min(len(keys), w.budget)
	fields := w.fields(obj, keys, within)
	fields["name"] = jsText(obj.Get("name"))
	fields["message"] = jsText(obj.Get("message"))
	if stack := obj.Get("stack"); present(stack) {
		fields["stack"] = stack.String()
	}
	if cause := obj.Get("cause"); cause != nil && !goja.IsUndefined(cause) {
		fields["cause"] = w.value(cause, within)
	}
	return fields
}

// fields are the values of the keys of obj as the log writes them.
func (w *logWalk) fields(obj *goja.Object, keys []string, within []*goja.Object) map[string]any {
	fields := make(map[string]any, len(keys))
	for _, key := range keys {
		fields[key] = w.value(obj.Get(key), within)
	}
	return fields
}

// exportedValue is what goja exports of v, nil for nothing.
func exportedValue(v goja.Value) any {
	if v == nil {
		return nil
	}
	return v.Export()
}

// jsText is v as a string, "" for nothing.
func jsText(v goja.Value) string {
	if !present(v) {
		return ""
	}
	return v.String()
}

// setMethods sets each function of methods on obj under its name.
func setMethods(obj *goja.Object, methods map[string]func(goja.FunctionCall) goja.Value) error {
	for name, fn := range methods {
		if err := obj.Set(name, fn); err != nil {
			return err
		}
	}
	return nil
}
