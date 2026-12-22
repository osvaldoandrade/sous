package conformance

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Call is the call of a method that a step makes, with its templates
// evaluated and its generators made.
type Call struct {
	// Method is the name of the method, such as functions.create.
	Method string
	// As is the principal whose client makes the call.
	As string
	// Tenant and Namespace, when set, make the call with a copy of the
	// client for them.
	Tenant    string
	Namespace string
	// Args are the arguments of the method, as JSON values.
	Args map[string]any
	// Fixtures is the directory of the fixtures, which the argument fixture
	// of functions.deploy names one of.
	Fixtures string
}

// Dispatcher makes the calls of the steps through an SDK. Call returns the
// result, which the runner turns into its JSON on the wire, or an error: an
// *APIError for the SDK's error of an answer outside 2xx, any other error for
// a failure.
type Dispatcher interface {
	Call(ctx context.Context, c Call) (any, error)
}

// APIError is the typed error of an SDK as the suite reads it.
type APIError struct {
	Status int
	Code   string
	// RetryAfter says whether the answer carried Retry-After.
	RetryAfter bool
	Message    string
}

func (e *APIError) Error() string {
	retry := ""
	if e.RetryAfter {
		retry = " with Retry-After"
	}
	return fmt.Sprintf("error %d %s%s: %s", e.Status, e.Code, retry, e.Message)
}

// Runner runs the scenarios of a suite through a Dispatcher.
type Runner struct {
	Dispatcher Dispatcher
	// Env holds the values of ${env.<key>}, by key.
	Env map[string]string
	// Fixtures is the directory of the fixtures.
	Fixtures string
	// Out gets a line for each scenario: PASS <name> or FAIL <name>: <reason>.
	Out io.Writer
	// Log, when set, gets what the runner does, step by step.
	Log io.Writer
	// Token makes the value of ${run}: 8 random characters of a-z0-9 when
	// nil.
	Token func() string
}

// Run runs the scenarios of the suite whose names filter matches, every one
// when filter is nil, one after the other, and returns how many failed. It
// fails without running any when the suite has another format or filter
// matches no scenario.
func (r *Runner) Run(ctx context.Context, s Suite, filter *regexp.Regexp) (int, error) {
	if s.Format != Format {
		return 0, fmt.Errorf("the suite has the format %q, and this runner reads %q", s.Format, Format)
	}
	var chosen []Scenario
	for _, sc := range s.Scenarios {
		if filter == nil || filter.MatchString(sc.Name) {
			chosen = append(chosen, sc)
		}
	}
	if len(chosen) == 0 {
		return 0, fmt.Errorf("no scenario matches %v", filter)
	}
	failed := 0
	for _, sc := range chosen {
		if err := r.Scenario(ctx, sc); err != nil {
			failed++
			_, _ = fmt.Fprintf(r.Out, "FAIL %s: %s\n", sc.Name, oneLine(err.Error()))
			continue
		}
		_, _ = fmt.Fprintf(r.Out, "PASS %s\n", sc.Name)
	}
	return failed, nil
}

// Scenario runs one scenario: its steps, and its cleanup whatever they did.
// It returns why the scenario failed, or nil.
func (r *Runner) Scenario(ctx context.Context, sc Scenario) error {
	v := vars{RunVar: r.token()}
	for k, value := range r.Env {
		v[EnvPrefix+k] = value
	}
	for name, template := range sc.Vars {
		value, err := v.text(template)
		if err != nil {
			return fmt.Errorf("vars.%s: %w", name, err)
		}
		v[name] = value
	}
	var failure error
	for i, step := range sc.Steps {
		label := stepLabel("step", i, step)
		r.logf("%s: %s", sc.Name, label)
		if err := r.step(ctx, sc, step, v); err != nil {
			failure = fmt.Errorf("%s: %w", label, err)
			break
		}
	}
	for i, step := range sc.Cleanup {
		label := stepLabel("cleanup", i, step)
		err := r.cleanup(ctx, sc, step, v)
		switch {
		case errors.Is(err, errUnbound):
			r.logf("%s: %s skipped: %v", sc.Name, label, err)
		case err != nil && failure == nil:
			failure = fmt.Errorf("%s: %w", label, err)
		case err != nil:
			r.logf("%s: %s: %v", sc.Name, label, err)
		}
	}
	return failure
}

func stepLabel(kind string, i int, s Step) string {
	if s.Name == "" {
		return fmt.Sprintf("%s %d (%s)", kind, i+1, s.Call)
	}
	return fmt.Sprintf("%s %d (%s, %s)", kind, i+1, s.Call, s.Name)
}

// prepare evaluates what a step calls with.
func (r *Runner) prepare(sc Scenario, s Step, v vars) (Call, error) {
	c := Call{Method: s.Call, As: s.As, Fixtures: r.Fixtures}
	if c.As == "" {
		c.As = Principals[0]
	}
	for _, f := range []struct {
		template string
		into     *string
	}{{s.Tenant, &c.Tenant}, {s.Namespace, &c.Namespace}} {
		value, err := v.text(f.template)
		if err != nil {
			return c, err
		}
		*f.into = fmt.Sprint(value)
	}
	if c.Namespace == "" && sc.Namespace != "" {
		value, err := v.text(sc.Namespace)
		if err != nil {
			return c, err
		}
		c.Namespace = fmt.Sprint(value)
	}
	args, err := v.eval(s.Args)
	if err != nil {
		return c, err
	}
	generated, err := generate(args, r.Fixtures)
	if err != nil {
		return c, err
	}
	c.Args, _ = generated.(map[string]any)
	return c, nil
}

// outcome is what one attempt of a call gave.
type outcome struct {
	result any
	api    *APIError
	err    error
}

func (o outcome) String() string {
	switch {
	case o.api != nil:
		return "got " + o.api.Error()
	case o.err != nil:
		return "failed: " + o.err.Error()
	}
	return "got result " + show(o.result)
}

func (r *Runner) attempt(ctx context.Context, c Call, timeoutMS int) outcome {
	if timeoutMS <= 0 {
		timeoutMS = DefaultTimeoutMS
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()
	result, err := r.Dispatcher.Call(ctx, c)
	if err != nil {
		var api *APIError
		if errors.As(err, &api) {
			return outcome{api: api}
		}
		return outcome{err: err}
	}
	wire, err := Wire(result)
	if err != nil {
		return outcome{err: fmt.Errorf("the result is not JSON: %w", err)}
	}
	return outcome{result: wire}
}

func (r *Runner) step(ctx context.Context, sc Scenario, s Step, v vars) error {
	c, err := r.prepare(sc, s, v)
	if err != nil {
		return err
	}
	var expect Expect
	if s.Expect != nil {
		e, err := v.eval(map[string]any{"result": s.Expect.Result})
		if err != nil {
			return err
		}
		expect = Expect{Result: e.(map[string]any)["result"], Error: s.Expect.Error}
		if l := s.Expect.List; l != nil {
			contains, err := v.eval(l.Contains)
			if err != nil {
				return err
			}
			excludes, err := v.eval(l.Excludes)
			if err != nil {
				return err
			}
			expect.List = &ListExpectation{Count: l.Count, MinCount: l.MinCount, Contains: asSlice(contains), Excludes: asSlice(excludes)}
		}
	}
	first := time.Now()
	var o outcome
	for attempt := 1; ; attempt++ {
		o = r.attempt(ctx, c, s.TimeoutMS)
		why := check(expect, s.Expect != nil, o)
		if why == "" {
			break
		}
		e := s.Eventually
		if e == nil || time.Since(first) >= time.Duration(e.TimeoutMS)*time.Millisecond {
			if attempt > 1 {
				why = fmt.Sprintf("%s (after %d attempts)", why, attempt)
			}
			return errors.New(why)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(e.IntervalMS) * time.Millisecond):
		}
	}
	for _, name := range slices.Sorted(maps.Keys(s.Save)) {
		value, err := path(o.result, s.Save[name])
		if err != nil {
			return fmt.Errorf("save %s: %w", name, err)
		}
		v[name] = value
	}
	return nil
}

// check returns why an outcome does not meet an expectation, or "".
func check(e Expect, expected bool, o outcome) string {
	if e.Error != nil {
		want := fmt.Sprintf("want error %d", e.Error.Status)
		if e.Error.Code != "" {
			want += " " + e.Error.Code
		}
		if o.api == nil {
			return fmt.Sprintf("%s, %s", want, o)
		}
		switch {
		case o.api.Status != e.Error.Status, e.Error.Code != "" && o.api.Code != e.Error.Code:
			return fmt.Sprintf("%s, %s", want, o)
		case e.Error.RetryAfter == RetryPresent && !o.api.RetryAfter:
			return fmt.Sprintf("%s with Retry-After, %s", want, o)
		case e.Error.RetryAfter == RetryAbsent && o.api.RetryAfter:
			return fmt.Sprintf("%s without Retry-After, %s", want, o)
		}
		return ""
	}
	if o.api != nil || o.err != nil {
		return "want a result, " + o.String()
	}
	if !expected {
		return ""
	}
	if e.Result != nil {
		if why := Mismatch(e.Result, o.result, true, "result"); why != "" {
			return why + "; " + o.String()
		}
	}
	if e.List != nil {
		if why := listMismatch(e.List, o.result); why != "" {
			return why + "; " + o.String()
		}
	}
	return ""
}

// cleanup runs a cleanup step once. It passes on a result and on a 404, and
// returns an error that wraps errUnbound when it names what no step saved.
func (r *Runner) cleanup(ctx context.Context, sc Scenario, s Step, v vars) error {
	c, err := r.prepare(sc, s, v)
	if err != nil {
		return err
	}
	o := r.attempt(ctx, c, s.TimeoutMS)
	switch {
	case o.api != nil && o.api.Status == http.StatusNotFound:
		return nil
	case o.api != nil || o.err != nil:
		return errors.New(o.String())
	}
	return nil
}

func (r *Runner) token() string {
	if r.Token != nil {
		return r.Token()
	}
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

func (r *Runner) logf(format string, args ...any) {
	if r.Log != nil {
		_, _ = fmt.Fprintf(r.Log, format+"\n", args...)
	}
}

// oneLine keeps a reason on the line of its scenario.
func oneLine(s string) string {
	return strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ").Replace(s)
}

func asSlice(v any) []any { s, _ := v.([]any); return s }
