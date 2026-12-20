package openapitest

import (
	"reflect"
	"slices"
	"strings"
)

type jsonField struct {
	name      string
	typ       reflect.Type
	omitempty bool
	depth     int
	tagged    bool
}

// jsonFields returns the fields encoding/json writes for a struct, by the
// names it gives them. Of fields that share a name, the least deeply embedded
// one wins, and at equal depth the only tagged one; otherwise none is written.
func jsonFields(typ reflect.Type) map[string]jsonField {
	byName := map[string][]jsonField{}
	for _, f := range collectFields(typ, 0) {
		byName[f.name] = append(byName[f.name], f)
	}
	out := map[string]jsonField{}
	for name, candidates := range byName {
		shallowest := slices.MinFunc(candidates, func(a, b jsonField) int { return a.depth - b.depth }).depth
		var top, tagged []jsonField
		for _, f := range candidates {
			if f.depth == shallowest {
				top = append(top, f)
				if f.tagged {
					tagged = append(tagged, f)
				}
			}
		}
		switch {
		case len(top) == 1:
			out[name] = top[0]
		case len(tagged) == 1:
			out[name] = tagged[0]
		}
	}
	return out
}

func collectFields(typ reflect.Type, depth int) []jsonField {
	var out []jsonField
	for i := range typ.NumField() {
		f := typ.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, options, _ := strings.Cut(tag, ",")
		inner := f.Type
		if inner.Kind() == reflect.Pointer {
			inner = inner.Elem()
		}
		if f.Anonymous {
			if !f.IsExported() && inner.Kind() != reflect.Struct {
				continue
			}
			if name == "" && inner.Kind() == reflect.Struct {
				out = append(out, collectFields(inner, depth+1)...)
				continue
			}
		} else if !f.IsExported() {
			continue
		}
		tagged := name != ""
		if !tagged {
			name = f.Name
		}
		omitempty := slices.Contains(strings.Split(options, ","), "omitempty")
		out = append(out, jsonField{name: name, typ: f.Type, omitempty: omitempty, depth: depth, tagged: tagged})
	}
	return out
}
