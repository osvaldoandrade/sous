package conformance

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
)

// toFloat reads a JSON number as YAML or JSON decode one.
func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	}
	return 0, false
}

// typeOf names the JSON type of a value, as $type does.
func typeOf(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "boolean"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	default:
		if f, ok := toFloat(x); ok {
			if f == math.Trunc(f) {
				return "integer"
			}
			return "number"
		}
	}
	return fmt.Sprintf("%T", v)
}

// zero reports whether an expected value is one that a missing member
// matches: null, "", 0, false, [] or {}.
func zero(expected any) bool {
	switch x := expected.(type) {
	case nil:
		return true
	case string:
		return x == ""
	case bool:
		return !x
	case []any:
		return len(x) == 0
	case map[string]any:
		return len(x) == 0
	}
	f, ok := toFloat(expected)
	return ok && f == 0
}

// Mismatch returns why actual does not match expected as a subset, or ""
// when it does. present says whether the result has the member at all; at
// names it in the reason.
func Mismatch(expected, actual any, present bool, at string) string {
	if m, ok := expected.(map[string]any); ok && special(m) {
		return matcherMismatch(m, actual, present, at)
	}
	if !present {
		if zero(expected) {
			return ""
		}
		return fmt.Sprintf("%s: want %s, it is missing", at, show(expected))
	}
	switch x := expected.(type) {
	case map[string]any:
		object, ok := actual.(map[string]any)
		if !ok {
			return fmt.Sprintf("%s: want an object, got %s", at, show(actual))
		}
		for _, k := range sortedKeys(x) {
			value, has := object[k]
			if why := Mismatch(x[k], value, has, at+"."+k); why != "" {
				return why
			}
		}
		return ""
	case []any:
		array, ok := actual.([]any)
		if !ok || len(array) != len(x) {
			return fmt.Sprintf("%s: want an array of %d, got %s", at, len(x), show(actual))
		}
		for i := range x {
			if why := Mismatch(x[i], array[i], true, fmt.Sprintf("%s[%d]", at, i)); why != "" {
				return why
			}
		}
		return ""
	case nil:
		if actual != nil {
			return fmt.Sprintf("%s: want null, got %s", at, show(actual))
		}
		return ""
	}
	if equal(expected, actual) {
		return ""
	}
	return fmt.Sprintf("%s: want %s, got %s", at, show(expected), show(actual))
}

// equal compares two scalars: numbers by value.
func equal(a, b any) bool {
	fa, okA := toFloat(a)
	fb, okB := toFloat(b)
	if okA || okB {
		return okA && okB && fa == fb
	}
	return a == b
}

func matcherMismatch(m map[string]any, actual any, present bool, at string) string {
	for _, k := range sortedKeys(m) {
		operand := m[k]
		var ok bool
		switch k {
		case MatchType:
			got := "null"
			if present {
				got = typeOf(actual)
			}
			want, _ := operand.(string)
			ok = got == want || want == "number" && got == "integer"
		case MatchContains:
			switch x := actual.(type) {
			case string:
				sub, isString := operand.(string)
				ok = present && isString && strings.Contains(x, sub)
			case []any:
				for _, item := range x {
					if Mismatch(operand, item, true, at) == "" {
						ok = true
						break
					}
				}
			}
		case MatchNot:
			ok = Mismatch(operand, actual, present, at) != ""
		case MatchLen:
			array, isArray := actual.([]any)
			n, isNumber := toFloat(operand)
			ok = present && isArray && isNumber && float64(len(array)) == n
		case MatchGTE, MatchLTE:
			value, isNumber := toFloat(actual)
			bound, isBound := toFloat(operand)
			ok = present && isNumber && isBound && (k == MatchGTE && value >= bound || k == MatchLTE && value <= bound)
		default:
			return fmt.Sprintf("%s: %s is not a matcher", at, k)
		}
		if !ok {
			got := "it is missing"
			if present {
				got = "got " + show(actual)
			}
			return fmt.Sprintf("%s: want %s, %s", at, show(map[string]any{k: operand}), got)
		}
	}
	return ""
}

// listMismatch checks a list expectation against a result.
func listMismatch(l *ListExpectation, result any) string {
	items, ok := result.([]any)
	if page, isPage := result.(map[string]any); isPage {
		items, ok = page["items"].([]any)
	}
	if !ok {
		return "list: the result is neither an array nor a page: " + show(result)
	}
	if l.Count != nil && len(items) != *l.Count {
		return fmt.Sprintf("list: want %d items, got %d", *l.Count, len(items))
	}
	if l.MinCount != nil && len(items) < *l.MinCount {
		return fmt.Sprintf("list: want %d items at least, got %d", *l.MinCount, len(items))
	}
	for _, want := range l.Contains {
		if !anyMatches(want, items) {
			return fmt.Sprintf("list: no item of %d matches %s", len(items), show(want))
		}
	}
	for _, unwanted := range l.Excludes {
		if anyMatches(unwanted, items) {
			return "list: an item matches " + show(unwanted)
		}
	}
	return ""
}

func anyMatches(expected any, items []any) bool {
	for _, item := range items {
		if Mismatch(expected, item, true, "item") == "" {
			return true
		}
	}
	return false
}

// show is a value as compact JSON, cut short when it is long.
func show(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	const most = 400
	if len(raw) > most {
		return string(raw[:most]) + "..."
	}
	return string(raw)
}

func sortedKeys(m map[string]any) []string { return slices.Sorted(maps.Keys(m)) }
