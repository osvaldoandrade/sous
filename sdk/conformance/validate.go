package conformance

import (
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/osvaldoandrade/sous/api"
)

var (
	scenarioName = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	errorCode    = regexp.MustCompile(`^CS_[A-Z0-9_]+$`)
)

// Validate returns what is wrong with the suite: its format, the order and
// uniqueness of its scenarios, and each scenario's own problems.
func (s Suite) Validate(fixture func(name string) bool) []string {
	var problems []string
	if s.Format != Format {
		problems = append(problems, fmt.Sprintf("the format is %q, want %q", s.Format, Format))
	}
	for i, sc := range s.Scenarios {
		if i > 0 && s.Scenarios[i-1].Name >= sc.Name {
			problems = append(problems, fmt.Sprintf("scenario %q is not after %q: they go by name, once each", sc.Name, s.Scenarios[i-1].Name))
		}
		problems = append(problems, sc.Validate(fixture)...)
	}
	return problems
}

// Validate returns what is wrong with the scenario, each problem as a
// sentence that says where it is. fixture reports whether a fixture of that
// name exists.
func (s Scenario) Validate(fixture func(name string) bool) []string {
	c := &checker{scenario: s.Name, fixture: fixture}
	if !scenarioName.MatchString(s.Name) {
		c.add("", "the name %q is not lower-case words joined by -", s.Name)
	}
	if strings.TrimSpace(s.Description) == "" {
		c.add("", "it has no description")
	}
	bound := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(s.Vars)) {
		if !ValidVarName(name) {
			c.add("vars", "%q is not a variable name", name)
		}
		// A var is computed from the run and the environment, before
		// anything else.
		c.template("vars."+name, s.Vars[name], map[string]bool{})
		bound[name] = true
	}
	c.template("namespace", s.Namespace, bound)
	if len(s.Steps) == 0 {
		c.add("", "it has no steps")
	}
	for i, step := range s.Steps {
		c.step(fmt.Sprintf("step %d (%s)", i+1, step.Call), step, bound)
		for name := range step.Save {
			bound[name] = true
		}
	}
	// A cleanup step may name what any step saved: the runner skips it when
	// that step did not run. It passes on success and on 404, so it has no
	// expectation of its own.
	for i, step := range s.Cleanup {
		where := fmt.Sprintf("cleanup %d (%s)", i+1, step.Call)
		if step.Expect != nil || step.Save != nil || step.Eventually != nil {
			c.add(where, "a cleanup step has no expect, save or eventually")
		}
		c.step(where, step, bound)
	}
	return c.problems
}

// Fixtures returns the fixtures the scenario uses, sorted, once each.
func (s Scenario) Fixtures() []string {
	seen := map[string]bool{}
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if name, ok := v[GenFixtureFiles].(string); ok {
				seen[name] = true
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	for _, step := range slices.Concat(s.Steps, s.Cleanup) {
		if name, ok := step.Args["fixture"].(string); ok {
			seen[name] = true
		}
		walk(step.Args)
	}
	return slices.Sorted(maps.Keys(seen))
}

type checker struct {
	scenario string
	fixture  func(string) bool
	problems []string
}

func (c *checker) add(where, format string, args ...any) {
	prefix := c.scenario
	if where != "" {
		prefix += ", " + where
	}
	c.problems = append(c.problems, prefix+": "+fmt.Sprintf(format, args...))
}

// template checks the references of a string against the variables bound.
func (c *checker) template(where, s string, bound map[string]bool) {
	names, err := References(s)
	if err != nil {
		c.add(where, "%v", err)
		return
	}
	for _, name := range names {
		switch {
		case name == RunVar || bound[name]:
		case strings.HasPrefix(name, EnvPrefix):
			if !slices.Contains(EnvKeys, strings.TrimPrefix(name, EnvPrefix)) {
				c.add(where, "${%s} is not one of the values a runner gives: env.%s", name, strings.Join(EnvKeys, ", env."))
			}
		default:
			c.add(where, "${%s} is not set before it is used", name)
		}
	}
}

func (c *checker) step(where string, s Step, bound map[string]bool) {
	m, ok := Methods[s.Call]
	if !ok {
		c.add(where, "%q is not a method of the suite (see Methods)", s.Call)
	}
	if s.As != "" && !slices.Contains(Principals, s.As) {
		c.add(where, "as %q is not one of %s", s.As, strings.Join(Principals, ", "))
	}
	c.template(where+", tenant", s.Tenant, bound)
	c.template(where+", namespace", s.Namespace, bound)
	if s.TimeoutMS < 0 {
		c.add(where, "timeout_ms is negative")
	}
	if e := s.Eventually; e != nil && (e.TimeoutMS <= 0 || e.IntervalMS < 0) {
		c.add(where, "eventually needs a timeout_ms above 0 and an interval_ms of 0 or more")
	}
	if ok {
		c.args(where, m, s.Args, bound)
		c.expect(where, m, s.Expect, bound)
	}
	for _, name := range slices.Sorted(maps.Keys(s.Save)) {
		if !ValidVarName(name) {
			c.add(where, "save: %q is not a variable name", name)
		}
		if !ValidPath(s.Save[name]) {
			c.add(where, "save: %q is not a path into the result", s.Save[name])
		}
	}
	if ok && len(s.Save) > 0 && m.Result == resultNone {
		c.add(where, "save: the method returns nothing")
	}
}

func (c *checker) args(where string, m Method, args map[string]any, bound map[string]bool) {
	for _, a := range m.Args {
		if name, optional := strings.CutSuffix(a, "?"); !optional {
			if _, ok := args[name]; !ok {
				c.add(where, "the argument %s is missing", name)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(args)) {
		v := args[name]
		at := where + ", args." + name
		if known, _ := m.Has(name); !known {
			c.add(where, "%s is not an argument of the method, whose arguments are %s", name, strings.Join(m.Args, ", "))
			continue
		}
		switch m.argKind(name) {
		case kindString:
			if _, ok := v.(string); !ok {
				c.add(at, "must be a string")
			}
		case kindInteger:
			if _, ok := integer(v); !ok && !wholeRef(v) {
				c.add(at, "must be an integer or one ${variable}")
			}
		case kindObject:
			// One ${variable} may hold an object a step saved whole.
			obj, ok := v.(map[string]any)
			if wholeRef(v) {
				break
			}
			if !ok || special(obj) {
				c.add(at, "must be an object or one ${variable}")
				continue
			}
			c.members(at, name, m, obj)
		}
		c.value(at, v, false, bound)
		if name == "fixture" {
			if s, ok := v.(string); ok && !c.fixture(s) {
				c.add(at, "there is no fixture %q", s)
			}
		}
	}
}

// members checks the members of an object argument: the query parameters of
// the method, or the fields of its request.
func (c *checker) members(where, arg string, m Method, obj map[string]any) {
	var allowed []string
	switch arg {
	case "query":
		allowed = m.Query
	case "headers":
		allowed = []string{AnyName}
	default:
		if m.Body != nil {
			allowed = jsonFields(reflect.TypeOf(m.Body))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		if !slices.Contains(allowed, k) && !slices.Contains(allowed, AnyName) {
			c.add(where, "%s is not one of %s", k, strings.Join(allowed, ", "))
		}
		switch arg {
		case "query":
			if _, ok := obj[k].(string); !ok && !number(obj[k]) {
				c.add(where+"."+k, "a query parameter is a string or a number")
			}
		case "headers":
			if _, ok := obj[k].(string); !ok {
				c.add(where+"."+k, "a header is a string")
			}
		}
	}
	if _, invoke := m.Body.(api.InvokeAPIRequest); invoke && arg == "body" {
		// The method of an invocation sets the mode itself.
		if _, ok := obj["mode"]; ok {
			c.add(where, "mode is the method's to set: invocations.sync or invocations.async")
		}
	}
}

func (c *checker) expect(where string, m Method, e *Expect, bound map[string]bool) {
	if e == nil {
		return
	}
	if e.Error != nil {
		if e.Result != nil || e.List != nil {
			c.add(where, "expect has an error and a result: it is one or the other")
		}
		if e.Error.Status < 100 || e.Error.Status > 599 {
			c.add(where, "expect.error.status %d is not an HTTP status", e.Error.Status)
		}
		if e.Error.Code != "" && !errorCode.MatchString(e.Error.Code) {
			c.add(where, "expect.error.code %q is not a CS_ code", e.Error.Code)
		}
		if r := e.Error.RetryAfter; r != "" && r != RetryPresent && r != RetryAbsent {
			c.add(where, "expect.error.retry_after is %q, want %s or %s", r, RetryPresent, RetryAbsent)
		}
		return
	}
	if m.Result == resultNone && (e.Result != nil || e.List != nil) {
		c.add(where, "the method returns nothing, so there is no result to expect")
	}
	if e.Result != nil {
		c.value(where+", expect.result", e.Result, true, bound)
	}
	if l := e.List; l != nil {
		if !strings.HasPrefix(m.Result, "array of") && !strings.Contains(m.Result, "api.List[") {
			c.add(where, "expect.list needs a method that returns a list")
		}
		if l.Count != nil && *l.Count < 0 || l.MinCount != nil && *l.MinCount < 0 {
			c.add(where, "expect.list counts are 0 or more")
		}
		for i, v := range l.Contains {
			c.value(fmt.Sprintf("%s, expect.list.contains[%d]", where, i), v, true, bound)
		}
		for i, v := range l.Excludes {
			c.value(fmt.Sprintf("%s, expect.list.excludes[%d]", where, i), v, true, bound)
		}
	}
}

// value checks a value of an argument, which may hold generators, or of an
// expectation, which may hold matchers.
func (c *checker) value(where string, v any, expectation bool, bound map[string]bool) {
	switch v := v.(type) {
	case nil, bool, int, int64, uint64, float64:
	case string:
		c.template(where, v, bound)
	case []any:
		for i, child := range v {
			c.value(fmt.Sprintf("%s[%d]", where, i), child, expectation, bound)
		}
	case map[string]any:
		switch {
		case !special(v):
			for _, k := range slices.Sorted(maps.Keys(v)) {
				c.value(where+"."+k, v[k], expectation, bound)
			}
		case expectation:
			c.matcher(where, v, bound)
		default:
			c.generator(where, v, bound)
		}
	default:
		c.add(where, "a %T is not a JSON value", v)
	}
}

func (c *checker) matcher(where string, m map[string]any, bound map[string]bool) {
	for _, k := range slices.Sorted(maps.Keys(m)) {
		operand := m[k]
		at := where + "." + k
		switch k {
		case MatchType:
			if s, ok := operand.(string); !ok || !slices.Contains(MatchTypes, s) {
				c.add(at, "must be one of %s", strings.Join(MatchTypes, ", "))
			}
		case MatchContains, MatchNot:
			c.value(at, operand, true, bound)
		case MatchLen:
			if n, ok := integer(operand); (!ok || n < 0) && !wholeRef(operand) {
				c.add(at, "must be an integer of 0 or more")
			}
			c.value(at, operand, true, bound)
		case MatchGTE, MatchLTE:
			if !number(operand) && !wholeRef(operand) {
				c.add(at, "must be a number")
			}
			c.value(at, operand, true, bound)
		default:
			if strings.HasPrefix(k, "$") {
				c.add(where, "%s is not a matcher", k)
			} else {
				c.add(where, "a matcher holds $ keys only, and %s is not one", k)
			}
		}
	}
}

func (c *checker) generator(where string, g map[string]any, bound map[string]bool) {
	if len(g) != 1 {
		c.add(where, "a generator is an object with one $ key")
		return
	}
	for k, operand := range g {
		switch k {
		case GenBase64Fill:
			fill, ok := operand.(map[string]any)
			if !ok {
				c.add(where+"."+k, "must be {bytes, plus}")
				return
			}
			for _, field := range slices.Sorted(maps.Keys(fill)) {
				n, isInt := integer(fill[field])
				switch {
				case field != "bytes" && field != "plus":
					c.add(where+"."+k, "%s is not one of bytes, plus", field)
				case isInt && n < 0:
					c.add(where+"."+k+"."+field, "must not be negative")
				case !isInt && (field == "plus" || !wholeRef(fill[field])):
					c.add(where+"."+k+"."+field, "must be an integer or one ${variable}")
				}
				c.value(where+"."+k+"."+field, fill[field], false, bound)
			}
			if _, ok := fill["bytes"]; !ok {
				c.add(where+"."+k, "bytes is missing")
			}
		case GenFixtureFiles:
			name, ok := operand.(string)
			if !ok || !c.fixture(name) {
				c.add(where+"."+k, "there is no fixture %v", operand)
			}
		default:
			c.add(where, "%s is not a generator", k)
		}
	}
}

func wholeRef(v any) bool {
	s, ok := v.(string)
	if !ok {
		return false
	}
	_, ok = WholeReference(s)
	return ok
}

// jsonFields returns the names on the wire of the fields of a struct type.
func jsonFields(t reflect.Type) []string {
	var names []string
	for f := range t.Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name != "" && name != "-" {
			names = append(names, name)
		}
	}
	return names
}
