package conformance

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
)

// RunVar is the variable that holds the run's unique token.
const RunVar = "run"

// EnvPrefix starts the names of the values a runner gives the scenarios.
const EnvPrefix = "env."

// The matchers an expectation may use, as the only keys of an object.
const (
	MatchType     = "$type"
	MatchContains = "$contains"
	MatchNot      = "$not"
	MatchLen      = "$len"
	MatchGTE      = "$gte"
	MatchLTE      = "$lte"
)

// The generators an argument may use, as the only key of an object.
const (
	GenBase64Fill   = "$base64_fill"
	GenFixtureFiles = "$fixture_files"
)

// MatchTypes are the operands of $type.
var MatchTypes = []string{"string", "number", "integer", "boolean", "object", "array", "null"}

var (
	reference = regexp.MustCompile(`\$\{([^}]*)\}`)
	varName   = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	envName   = regexp.MustCompile(`^env\.[a-z][a-z0-9_]*$`)
	pathSyn   = regexp.MustCompile(`^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)*$`)
)

// References returns the variables s names with ${...}, in order. It fails
// on a reference that is not a variable name and on a ${ that is not
// closed.
func References(s string) ([]string, error) {
	var names []string
	for _, m := range reference.FindAllStringSubmatch(s, -1) {
		name := m[1]
		if !varName.MatchString(name) && !envName.MatchString(name) {
			return nil, fmt.Errorf("${%s} does not name a variable", name)
		}
		names = append(names, name)
	}
	if strings.Contains(reference.ReplaceAllString(s, ""), "${") {
		return nil, errors.New("a ${ is not closed")
	}
	return names, nil
}

// WholeReference returns the variable that s names when s is one reference
// and nothing else. Such a string takes the value of the variable with its
// JSON type.
func WholeReference(s string) (string, bool) {
	m := reference.FindStringSubmatchIndex(s)
	if m == nil || m[0] != 0 || m[1] != len(s) {
		return "", false
	}
	return s[m[2]:m[3]], true
}

// ValidVarName reports whether name may be a variable of vars or save.
func ValidVarName(name string) bool { return varName.MatchString(name) && name != RunVar }

// WholeResult is the path of the whole result.
const WholeResult = "."

// ValidPath reports whether p is a path into a result: names of members and
// indexes of arrays, separated by dots, or WholeResult.
func ValidPath(p string) bool { return p == WholeResult || pathSyn.MatchString(p) }

// integer reports whether v is a whole number, as YAML or JSON decode one.
func integer(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case float64:
		if n != math.Trunc(n) || math.Abs(n) > 1<<53 {
			return 0, false
		}
		return int64(n), true
	}
	return 0, false
}

// number reports whether v is a number, as YAML or JSON decode one.
func number(v any) bool {
	switch v.(type) {
	case int, int64, uint64, float64:
		return true
	}
	return false
}

// special reports whether an object is a matcher or a generator: one whose
// keys start with $.
func special(m map[string]any) bool {
	for k := range m {
		if strings.HasPrefix(k, "$") {
			return true
		}
	}
	return false
}
