package conformance

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestTemplates(t *testing.T) {
	v := vars{"run": "abc12345", "env.tenant": "acme-dev", "max": 16.0, "ratio": 0.5, "on": true, "obj": map[string]any{"a": 1.0}}
	for _, tc := range []struct {
		in   string
		want any
	}{
		{"conf-${run}-fn", "conf-abc12345-fn"},
		{"${env.tenant}/${run}", "acme-dev/abc12345"},
		{"${max}", 16.0},
		{"${obj}", map[string]any{"a": 1.0}},
		{"size ${max}, ratio ${ratio}, ${on}", "size 16, ratio 0.5, true"},
		{"no reference", "no reference"},
	} {
		got, err := v.text(tc.in)
		if err != nil || Mismatch(tc.want, got, true, "") != "" {
			t.Errorf("text(%q) = %#v, %v; want %#v", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{"${missing}", "x ${missing}", "x ${obj}", "${run"} {
		if _, err := v.text(bad); err == nil {
			t.Errorf("text(%q) found no problem", bad)
		}
	}
	if _, err := v.text("${missing}"); !errors.Is(err, errUnbound) {
		t.Errorf("an unset variable is %v, want errUnbound", err)
	}
	got, err := v.eval(map[string]any{"${run}": []any{"${max}", map[string]any{"k": "${run}"}}})
	want := map[string]any{"${run}": []any{16.0, map[string]any{"k": "abc12345"}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("eval = %#v, %v; want %#v: the names of members stay", got, err, want)
	}
}

func TestGenerators(t *testing.T) {
	got, err := generate(map[string]any{"files": map[string]any{
		"big.js": map[string]any{GenBase64Fill: map[string]any{"bytes": 4.0, "plus": 1.0}},
		"app":    map[string]any{GenFixtureFiles: "hello"},
	}}, "fixtures")
	if err != nil {
		t.Fatal(err)
	}
	files := got.(map[string]any)["files"].(map[string]any)
	if files["big.js"] != base64.StdEncoding.EncodeToString([]byte("aaaaa")) {
		t.Errorf("$base64_fill of 4 + 1 = %v", files["big.js"])
	}
	app, _ := files["app"].(map[string]any)
	if len(app) != 2 || app["manifest.json"] == nil || app["function.js"] == nil {
		t.Errorf("$fixture_files of hello = %v, want manifest.json and function.js", app)
	}
	for _, bad := range []map[string]any{
		{GenBase64Fill: map[string]any{"bytes": "many"}},
		{GenBase64Fill: map[string]any{"bytes": 1.5}},
		{GenFixtureFiles: "nothing"},
		{"$other": 1.0},
	} {
		if _, err := generate(bad, "fixtures"); err == nil {
			t.Errorf("generate(%v) found no problem", bad)
		}
	}
}

func TestMatching(t *testing.T) {
	result := map[string]any{
		"name": "fn", "version": 2.0, "ratio": 0.5, "on": false, "list": []any{"a", map[string]any{"k": "v", "n": 3.0}},
		"text": "hello, world", "empty": "", "null": nil,
	}
	for _, tc := range []struct {
		expected any
		ok       bool
	}{
		{map[string]any{"name": "fn"}, true},
		{map[string]any{"name": "other"}, false},
		{map[string]any{"version": 2}, true},
		{map[string]any{"version": 2.5}, false},
		{map[string]any{"version": "2"}, false},
		{map[string]any{"list": []any{"a", map[string]any{"k": "v"}}}, true},
		{map[string]any{"list": []any{"a"}}, false},
		{map[string]any{"missing": nil, "absent": "", "gone": 0, "none": false, "nothing": []any{}, "empty_object": map[string]any{}}, true},
		{map[string]any{"missing": "x"}, false},
		{map[string]any{"null": nil, "empty": ""}, true},
		{map[string]any{"text": map[string]any{MatchContains: "world"}}, true},
		{map[string]any{"text": map[string]any{MatchContains: "moon"}}, false},
		{map[string]any{"list": map[string]any{MatchContains: map[string]any{"n": 3}}}, true},
		{map[string]any{"list": map[string]any{MatchContains: "b"}}, false},
		{map[string]any{"list": map[string]any{MatchLen: 2}}, true},
		{map[string]any{"list": map[string]any{MatchLen: 3}}, false},
		{map[string]any{"version": map[string]any{MatchType: "integer", MatchGTE: 1, MatchLTE: 2}}, true},
		{map[string]any{"version": map[string]any{MatchGTE: 3}}, false},
		{map[string]any{"ratio": map[string]any{MatchType: "number"}}, true},
		{map[string]any{"ratio": map[string]any{MatchType: "integer"}}, false},
		{map[string]any{"on": map[string]any{MatchType: "boolean"}, "list": map[string]any{MatchType: "array"}}, true},
		{map[string]any{"missing": map[string]any{MatchType: "null"}}, true},
		{map[string]any{"missing": map[string]any{MatchType: "string"}}, false},
		{map[string]any{"missing": map[string]any{MatchContains: ""}}, false},
		{map[string]any{"name": map[string]any{MatchType: "string", MatchNot: ""}}, true},
		{map[string]any{"empty": map[string]any{MatchType: "string", MatchNot: ""}}, false},
		{map[string]any{"missing": map[string]any{MatchNot: ""}}, false},
		{map[string]any{"text": map[string]any{MatchNot: map[string]any{MatchContains: "moon"}}}, true},
	} {
		why := Mismatch(tc.expected, result, true, "result")
		if (why == "") != tc.ok {
			t.Errorf("Mismatch(%s) = %q, want a match: %v", show(tc.expected), why, tc.ok)
		}
	}
	if why := Mismatch(map[string]any{"name": "x"}, result, true, "result"); !strings.Contains(why, "result.name") {
		t.Errorf("the reason %q does not name the member", why)
	}
}

func TestLists(t *testing.T) {
	two, three := 2, 3
	items := []any{map[string]any{"name": "a"}, map[string]any{"name": "b"}}
	page := map[string]any{"items": items, "next_cursor": ""}
	for _, tc := range []struct {
		l      ListExpectation
		result any
		ok     bool
	}{
		{ListExpectation{Count: &two}, items, true},
		{ListExpectation{Count: &three}, items, false},
		{ListExpectation{MinCount: &two}, page, true},
		{ListExpectation{MinCount: &three}, page, false},
		{ListExpectation{Contains: []any{map[string]any{"name": "b"}, map[string]any{"name": "a"}}}, page, true},
		{ListExpectation{Contains: []any{map[string]any{"name": "c"}}}, items, false},
		{ListExpectation{Excludes: []any{map[string]any{"name": "c"}}}, items, true},
		{ListExpectation{Excludes: []any{map[string]any{"name": "a"}}}, items, false},
		{ListExpectation{}, map[string]any{"name": "a"}, false},
	} {
		if why := listMismatch(&tc.l, tc.result); (why == "") != tc.ok {
			t.Errorf("listMismatch(%+v, %s) = %q, want a pass: %v", tc.l, show(tc.result), why, tc.ok)
		}
	}
}

func TestSavePaths(t *testing.T) {
	result := map[string]any{"limits": map[string]any{"max": 7.0}, "items": []any{map[string]any{"name": "a"}}}
	for p, want := range map[string]any{".": result, "limits.max": 7.0, "items.0.name": "a"} {
		got, err := path(result, p)
		if err != nil || Mismatch(want, got, true, "") != "" {
			t.Errorf("path(%q) = %v, %v; want %v", p, got, err, want)
		}
	}
	for _, p := range []string{"limits.min", "items.1.name", "items.x", "limits.max.more"} {
		if _, err := path(result, p); err == nil {
			t.Errorf("path(%q) found something", p)
		}
	}
}

// script is a Dispatcher that answers each method with the outcomes it is
// given, in turn, and keeps the calls.
type script struct {
	answers map[string][]any
	calls   []Call
}

func (s *script) Call(_ context.Context, c Call) (any, error) {
	s.calls = append(s.calls, c)
	queue := s.answers[c.Method]
	if len(queue) == 0 {
		return nil, errors.New("no answer for " + c.Method)
	}
	next := queue[0]
	if len(queue) > 1 {
		s.answers[c.Method] = queue[1:]
	}
	if err, ok := next.(error); ok {
		return nil, err
	}
	return next, nil
}

var notFound = &APIError{Status: 404, Code: "CS_NOT_FOUND"}

func run(t *testing.T, d Dispatcher, sc Scenario) (string, error) {
	t.Helper()
	var out bytes.Buffer
	r := &Runner{Dispatcher: d, Env: map[string]string{"tenant": "acme-dev"}, Fixtures: "fixtures", Out: &out, Token: func() string { return "abc12345" }}
	_, err := r.Run(context.Background(), Suite{Format: Format, Scenarios: []Scenario{sc}}, nil)
	return out.String(), err
}

func TestSavedValuesReachLaterSteps(t *testing.T) {
	d := &script{answers: map[string][]any{
		"functions.create": {map[string]any{"name": "conf-abc12345-fn", "created_at_ms": 7}},
		"audit.list":       {[]any{}},
	}}
	sc := Scenario{Name: "saved", Description: "d", Vars: map[string]string{"fn": "conf-${run}-fn"}, Steps: []Step{
		{
			Call: "functions.create", As: "admin", Namespace: "ns-${run}", Args: map[string]any{"body": map[string]any{"name": "${fn}"}},
			Expect: &Expect{Result: map[string]any{"name": "${fn}"}}, Save: map[string]string{"since": "created_at_ms", "all": "."},
		},
		{Call: "audit.list", Tenant: "${env.tenant}", Args: map[string]any{"query": map[string]any{"since": "${since}", "about": "${all}"}}},
	}}
	if out, err := run(t, d, sc); err != nil || out != "PASS saved\n" {
		t.Fatalf("run = %q, %v", out, err)
	}
	first, second := d.calls[0], d.calls[1]
	if first.As != "admin" || first.Namespace != "ns-abc12345" || first.Fixtures != "fixtures" {
		t.Errorf("the first call is %+v", first)
	}
	if second.As != "default" || second.Tenant != "acme-dev" {
		t.Errorf("the second call is %+v", second)
	}
	query := second.Args["query"].(map[string]any)
	if query["since"] != 7.0 || query["about"].(map[string]any)["name"] != "conf-abc12345-fn" {
		t.Errorf("the second call has %v: the saved values did not reach it", query)
	}
}

func TestEventuallyTriesAgainUntilTheExpectationHolds(t *testing.T) {
	steps := func(e *Eventually) []Step {
		return []Step{{Call: "activations.get", Args: map[string]any{"activation_id": "a"}, Eventually: e, Expect: &Expect{Result: map[string]any{"status": "success"}}}}
	}
	answers := func() map[string][]any {
		return map[string][]any{"activations.get": {notFound, map[string]any{"status": "running"}, map[string]any{"status": "success"}}}
	}
	d := &script{answers: answers()}
	if out, _ := run(t, d, Scenario{Name: "later", Steps: steps(&Eventually{TimeoutMS: 2000, IntervalMS: 1})}); out != "PASS later\n" || len(d.calls) != 3 {
		t.Errorf("with eventually: %q after %d calls", out, len(d.calls))
	}
	d = &script{answers: answers()}
	if out, _ := run(t, d, Scenario{Name: "now", Steps: steps(nil)}); !strings.HasPrefix(out, "FAIL now: step 1 (activations.get): want a result, got error 404") || len(d.calls) != 1 {
		t.Errorf("without eventually: %q after %d calls", out, len(d.calls))
	}
	d = &script{answers: map[string][]any{"activations.get": {notFound}}}
	if out, _ := run(t, d, Scenario{Name: "never", Steps: steps(&Eventually{TimeoutMS: 30, IntervalMS: 5})}); !strings.Contains(out, "attempts)") || len(d.calls) < 2 {
		t.Errorf("an expectation that never holds: %q after %d calls", out, len(d.calls))
	}
}

func TestErrorExpectations(t *testing.T) {
	limited := &APIError{Status: 429, Code: "CS_RATE_LIMITED", RetryAfter: true}
	for _, tc := range []struct {
		want   ExpectedError
		answer any
		pass   bool
	}{
		{ExpectedError{Status: 429, Code: "CS_RATE_LIMITED", RetryAfter: RetryPresent}, limited, true},
		{ExpectedError{Status: 429}, limited, true},
		{ExpectedError{Status: 429, RetryAfter: RetryAbsent}, limited, false},
		{ExpectedError{Status: 404, Code: "CS_NOT_FOUND", RetryAfter: RetryPresent}, notFound, false},
		{ExpectedError{Status: 404, Code: "CS_ALREADY_EXISTS"}, notFound, false},
		{ExpectedError{Status: 404}, map[string]any{"name": "fn"}, false},
		{ExpectedError{Status: 404}, errors.New("connection refused"), false},
	} {
		want := tc.want
		d := &script{answers: map[string][]any{"functions.get": {tc.answer}}}
		out, _ := run(t, d, Scenario{Name: "e", Steps: []Step{{Call: "functions.get", Expect: &Expect{Error: &want}}}})
		if strings.HasPrefix(out, "PASS") != tc.pass {
			t.Errorf("want %+v, answer %v: %q", tc.want, tc.answer, out)
		}
	}
}

func TestCleanupRunsWhateverTheStepsDid(t *testing.T) {
	cleanup := []Step{
		{Call: "functions.delete", Args: map[string]any{"function": "a"}},
		{Call: "functions.delete", Args: map[string]any{"function": "${saved_later}"}},
		{Call: "functions.delete", Args: map[string]any{"function": "b"}},
	}
	// A cleanup step passes on success and on 404, and one that names what
	// no step saved is skipped.
	d := &script{answers: map[string][]any{"functions.get": {map[string]any{}}, "functions.delete": {nil, notFound}}}
	out, _ := run(t, d, Scenario{Name: "tidy", Steps: []Step{{Call: "functions.get"}}, Cleanup: cleanup})
	if out != "PASS tidy\n" || len(d.calls) != 3 {
		t.Errorf("%q after %d calls, want PASS after the step and two deletes", out, len(d.calls))
	}
	// A cleanup step that fails fails a scenario whose steps passed.
	d = &script{answers: map[string][]any{"functions.get": {map[string]any{}}, "functions.delete": {&APIError{Status: 500, Code: "CS_INTERNAL"}}}}
	out, _ = run(t, d, Scenario{Name: "broken", Steps: []Step{{Call: "functions.get"}}, Cleanup: cleanup})
	if !strings.HasPrefix(out, "FAIL broken: cleanup 1 (functions.delete): got error 500") {
		t.Errorf("a failing cleanup after passing steps: %q", out)
	}
	// After a failed step, the cleanup still runs, and the step's failure is
	// the reason.
	d = &script{answers: map[string][]any{"functions.get": {notFound}, "functions.delete": {&APIError{Status: 500, Code: "CS_INTERNAL"}}}}
	out, _ = run(t, d, Scenario{Name: "failed", Steps: []Step{{Call: "functions.get"}, {Call: "functions.get"}}, Cleanup: cleanup})
	if !strings.HasPrefix(out, "FAIL failed: step 1 (functions.get)") || len(d.calls) != 3 {
		t.Errorf("a failed step: %q after %d calls, want its reason after one step and two deletes", out, len(d.calls))
	}
}

func TestRunChoosesAndReports(t *testing.T) {
	d := &script{answers: map[string][]any{"health.live": {map[string]any{"status": "ok"}}}}
	var out bytes.Buffer
	r := &Runner{Dispatcher: d, Out: &out}
	s := Suite{Format: Format, Scenarios: []Scenario{
		{Name: "error-one", Steps: []Step{{Call: "health.live", Expect: &Expect{Result: map[string]any{"status": "down"}}}}},
		{Name: "live", Steps: []Step{{Call: "health.live", Expect: &Expect{Result: map[string]any{"status": "ok"}}}}},
	}}
	failed, err := r.Run(context.Background(), s, nil)
	if err != nil || failed != 1 {
		t.Fatalf("Run = %d, %v", failed, err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "FAIL error-one: step 1 (health.live): result.status: want \"down\", got \"ok\"") || lines[1] != "PASS live" {
		t.Errorf("the report is %q", lines)
	}
	out.Reset()
	if failed, err := r.Run(context.Background(), s, regexp.MustCompile("^li")); err != nil || failed != 0 || out.String() != "PASS live\n" {
		t.Errorf("a filter: %q, %d, %v", out.String(), failed, err)
	}
	if _, err := r.Run(context.Background(), s, regexp.MustCompile("^nothing$")); err == nil {
		t.Error("a filter that matches nothing ran")
	}
	if _, err := r.Run(context.Background(), Suite{Format: "other/v9"}, nil); err == nil {
		t.Error("a suite of another format ran")
	}
}
