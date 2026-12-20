package openapitest

import (
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"testing"
)

// CheckSchema reports where components.schemas[name] and the Go type typ
// disagree: the properties against the JSON names of the fields, required
// properties that do not exist or that Go leaves out when empty, and the JSON
// types. It follows properties, items, additional properties and references
// into the nested types.
func CheckSchema(t testing.TB, name string, typ reflect.Type) {
	t.Helper()
	ref := "#/components/schemas/" + name
	if _, ok := Load(t).Resolve(ref); !ok {
		t.Errorf("%s does not exist", ref)
		return
	}
	CheckNode(t, "", map[string]any{"$ref": ref}, typ)
}

// CheckNode is CheckSchema for a schema of the document that may not be a
// component, such as the schema of a response; where names it in the
// reports.
func CheckNode(t testing.TB, where string, schema any, typ reflect.Type) {
	t.Helper()
	c := &schemaChecker{doc: Load(t), seen: map[string]bool{}}
	c.check(where, schema, typ)
	for _, p := range c.problems {
		t.Error(p)
	}
}

type schemaChecker struct {
	doc      Document
	seen     map[string]bool
	problems []string
}

func (c *schemaChecker) problemf(format string, args ...any) {
	c.problems = append(c.problems, fmt.Sprintf(format, args...))
}

func (c *schemaChecker) check(where string, raw any, typ reflect.Type) {
	schema, ok := raw.(map[string]any)
	if !ok {
		c.problemf("%s is not a schema", where)
		return
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if ref, ok := schema["$ref"].(string); ok {
		key := ref + " " + typ.String()
		if c.seen[key] {
			return
		}
		c.seen[key] = true
		target, ok := c.doc.Resolve(ref)
		if !ok {
			c.problemf("%s: %s does not resolve", where, ref)
			return
		}
		c.check(ref, target, typ)
		return
	}
	if parts, ok := schema["allOf"].([]any); ok {
		c.check(where, c.merge(where, parts), typ)
		return
	}
	// A value that may be null is written as oneOf a schema and null.
	for _, keyword := range []string{"oneOf", "anyOf"} {
		if branches, ok := schema[keyword].([]any); ok {
			var others []any
			for _, b := range branches {
				if branch, _ := b.(map[string]any); branch["type"] != "null" {
					others = append(others, b)
				}
			}
			if len(others) == 1 {
				c.check(where, others[0], typ)
			}
			return
		}
	}
	if typ.Kind() == reflect.Interface || marshalsItself(typ) {
		return
	}
	if want := jsonType(typ); want != "" && !schemaAllows(schema, want) {
		c.problemf("%s: %s is a JSON %s, the schema says %v", where, typ, want, schema["type"])
	}
	switch typ.Kind() {
	case reflect.Struct:
		c.checkStruct(where, schema, typ)
	case reflect.Slice, reflect.Array:
		if items, ok := schema["items"]; ok && typ.Elem().Kind() != reflect.Uint8 {
			c.check(where+"/items", items, typ.Elem())
		}
	case reflect.Map:
		if extra, ok := schema["additionalProperties"].(map[string]any); ok {
			c.check(where+"/additionalProperties", extra, typ.Elem())
		}
	default:
		// A scalar has no parts to check.
	}
}

// merge returns the schema that allOf parts describe together: the union
// of their properties and of their required lists. A property two parts
// describe keeps the description of the first that gives it a type.
func (c *schemaChecker) merge(where string, parts []any) map[string]any {
	properties := map[string]any{}
	var required []any
	for _, raw := range parts {
		part, _ := raw.(map[string]any)
		if ref, ok := part["$ref"].(string); ok {
			target, ok := c.doc.Resolve(ref)
			if !ok {
				c.problemf("%s: %s does not resolve", where, ref)
				continue
			}
			part, _ = target.(map[string]any)
		}
		props, _ := part["properties"].(map[string]any)
		for name, p := range props {
			if previous, ok := properties[name].(map[string]any); !ok || previous["type"] == nil && previous["$ref"] == nil {
				properties[name] = p
			}
		}
		req, _ := part["required"].([]any)
		required = append(required, req...)
	}
	return map[string]any{"type": "object", "properties": properties, "required": required}
}

func (c *schemaChecker) checkStruct(where string, schema map[string]any, typ reflect.Type) {
	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		c.problemf("%s describes %s but has no properties", where, typ)
		return
	}
	fields := jsonFields(typ)
	for _, name := range sortedKeys(fields) {
		if _, ok := properties[name]; !ok {
			c.problemf("%s: %s has the field %q, the schema does not", where, typ, name)
		}
	}
	for _, name := range sortedKeys(properties) {
		if _, ok := fields[name]; !ok {
			c.problemf("%s: the schema has the property %q, %s does not", where, name, typ)
		}
	}
	required, _ := schema["required"].([]any)
	for _, r := range required {
		name, _ := r.(string)
		if _, ok := properties[name]; !ok {
			c.problemf("%s: %q is required but is not a property", where, name)
		} else if f, ok := fields[name]; ok && f.omitempty {
			c.problemf("%s: %q is required but %s leaves it out when it is empty", where, name, typ)
		}
	}
	for _, name := range sortedKeys(fields) {
		if property, ok := properties[name]; ok {
			c.check(where+"/properties/"+name, property, fields[name].typ)
		}
	}
}

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

// marshalsItself reports whether the type chooses its own JSON, as time.Time
// does, so that its fields say nothing about it.
func marshalsItself(typ reflect.Type) bool {
	for _, t := range []reflect.Type{typ, reflect.PointerTo(typ)} {
		if t.Implements(jsonMarshaler) || t.Implements(textMarshaler) {
			return true
		}
	}
	return false
}

func jsonType(typ reflect.Type) string {
	switch typ.Kind() {
	case reflect.Bool:
		return "boolean"
	case reflect.String:
		return "string"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "integer"
	case reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Struct, reflect.Map:
		return "object"
	case reflect.Slice, reflect.Array:
		if typ.Elem().Kind() == reflect.Uint8 {
			return "string"
		}
		return "array"
	default:
		// An interface or a pointer is checked as what it holds.
		return ""
	}
}

// schemaAllows reports whether the schema's type admits want. A schema without
// a type admits anything.
func schemaAllows(schema map[string]any, want string) bool {
	switch declared := schema["type"].(type) {
	case nil:
		return true
	case string:
		return declared == want
	case []any:
		return slices.Contains(declared, any(want))
	}
	return false
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
