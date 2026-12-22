package conformance

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// errUnbound is the error of a template that names a variable no step has
// set: a cleanup step that meets it is skipped.
var errUnbound = errors.New("not set")

// vars are the variables of a run of a scenario: run, env.<key>, the vars of
// the scenario and what its steps saved, as JSON values.
type vars map[string]any

// text evaluates a template: the value of its one reference with its JSON
// type, or a string with each reference replaced by the text of its value.
func (v vars) text(s string) (any, error) {
	if name, ok := WholeReference(s); ok {
		value, bound := v[name]
		if !bound {
			return nil, fmt.Errorf("${%s} is %w", name, errUnbound)
		}
		return value, nil
	}
	if _, err := References(s); err != nil {
		return nil, err
	}
	var failed error
	out := reference.ReplaceAllStringFunc(s, func(ref string) string {
		name := ref[2 : len(ref)-1]
		value, bound := v[name]
		if !bound {
			failed = errors.Join(failed, fmt.Errorf("${%s} is %w", name, errUnbound))
			return ""
		}
		part, err := scalarText(value)
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("${%s}: %w", name, err))
		}
		return part
	})
	return out, failed
}

// scalarText is the text of a value within a longer template.
func scalarText(value any) (string, error) {
	switch x := value.(type) {
	case string:
		return x, nil
	case bool:
		return strconv.FormatBool(x), nil
	case nil, map[string]any, []any:
		return "", fmt.Errorf("a %s cannot be part of a longer template", typeOf(x))
	}
	if f, ok := toFloat(value); ok {
		if f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return strconv.FormatInt(int64(f), 10), nil
		}
		return strconv.FormatFloat(f, 'f', -1, 64), nil
	}
	return "", fmt.Errorf("a %T is not a JSON value", value)
}

// eval evaluates every template of a value: the members of its objects and
// the items of its arrays. Names of members are left as they are.
func (v vars) eval(value any) (any, error) {
	switch x := value.(type) {
	case string:
		return v.text(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			e, err := v.eval(item)
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			e, err := v.eval(item)
			if err != nil {
				return nil, err
			}
			out[k] = e
		}
		return out, nil
	}
	return value, nil
}

// generate replaces the generators of an evaluated argument with the values
// they make. fixtures is the directory of the fixtures.
func generate(value any, fixtures string) (any, error) {
	switch x := value.(type) {
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			g, err := generate(item, fixtures)
			if err != nil {
				return nil, err
			}
			out[i] = g
		}
		return out, nil
	case map[string]any:
		if special(x) {
			return generator(x, fixtures)
		}
		out := make(map[string]any, len(x))
		for k, item := range x {
			g, err := generate(item, fixtures)
			if err != nil {
				return nil, err
			}
			out[k] = g
		}
		return out, nil
	}
	return value, nil
}

func generator(g map[string]any, fixtures string) (any, error) {
	if fill, ok := g[GenBase64Fill].(map[string]any); ok && len(g) == 1 {
		bytes, ok := toFloat(fill["bytes"])
		plus, okPlus := toFloat(fill["plus"])
		if !okPlus && fill["plus"] == nil {
			plus, okPlus = 0, true
		}
		n := bytes + plus
		if !ok || !okPlus || n < 0 || n != math.Trunc(n) || n > 1<<31 {
			return nil, fmt.Errorf("%s: bytes and plus must be whole numbers, got %v", GenBase64Fill, fill)
		}
		return base64.StdEncoding.EncodeToString([]byte(strings.Repeat("a", int(n)))), nil
	}
	if name, ok := g[GenFixtureFiles].(string); ok && len(g) == 1 {
		return FixtureFiles(filepath.Join(fixtures, name))
	}
	return nil, fmt.Errorf("%v is not a generator", g)
}

// FixtureFiles reads the files of a function directory that a draft of it
// holds: manifest.json and the entry its manifest names, each in standard
// base64 by its name.
func FixtureFiles(dir string) (map[string]any, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json")) //nolint:gosec // G304: a fixture of the suite
	if err != nil {
		return nil, err
	}
	var manifest struct {
		Entry string `json:"entry"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("%s/manifest.json: %w", dir, err)
	}
	if manifest.Entry == "" || filepath.Base(manifest.Entry) != manifest.Entry {
		return nil, fmt.Errorf("%s/manifest.json names no entry file of the directory", dir)
	}
	entry, err := os.ReadFile(filepath.Join(dir, manifest.Entry)) //nolint:gosec // G304: a file the fixture's manifest names
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"manifest.json": base64.StdEncoding.EncodeToString(raw),
		manifest.Entry:  base64.StdEncoding.EncodeToString(entry),
	}, nil
}

// path reads the value a save path names in a result.
func path(result any, p string) (any, error) {
	if p == WholeResult {
		return result, nil
	}
	value := result
	for seg := range strings.SplitSeq(p, ".") {
		switch x := value.(type) {
		case map[string]any:
			next, ok := x[seg]
			if !ok {
				return nil, fmt.Errorf("the result has no %s", p)
			}
			value = next
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(x) {
				return nil, fmt.Errorf("the result has no %s", p)
			}
			value = x[i]
		default:
			return nil, fmt.Errorf("the result has no %s", p)
		}
	}
	return value, nil
}

// Wire turns a value into its JSON on the wire, as encoding/json decodes it
// into an any: objects, arrays, strings, float64 numbers, booleans and nil.
func Wire(value any) (any, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
