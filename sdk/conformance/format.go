// Package conformance holds the conformance suite of the Sous client SDKs:
// scenarios that every SDK (Go, TypeScript and Rust) runs against the real
// stack, so that the three behave alike.
//
// The scenarios are written in YAML, one per file, under scenarios/.
// scenarios.json is all of them in one canonical JSON document, which the
// runners read without a YAML parser; a test fails when the two differ.
// After a change to a scenario, write the JSON with
//
//	go test ./sdk/conformance -run TestTheJSONIsTheYAML -update
//
// README.md specifies the format and how a runner interprets it. This
// package holds the format as Go types, the methods a step may call and the
// rules a scenario must follow. It depends on the standard library and on
// package api alone.
package conformance

// Format names the version of the format. scenarios.json carries it.
const Format = "sous-conformance/v1"

// DefaultTimeoutMS bounds one attempt of a step that sets no timeout_ms.
const DefaultTimeoutMS = 60000

// Suite is scenarios.json: every scenario, by name.
type Suite struct {
	Format    string     `json:"format" yaml:"format"`
	Scenarios []Scenario `json:"scenarios" yaml:"scenarios"`
}

// Scenario is one file under scenarios/: steps that run one after the other
// against one Sous, and the steps that clean up after them.
type Scenario struct {
	// Name is the name of the file without .yaml.
	Name        string `json:"name" yaml:"name"`
	Description string `json:"description" yaml:"description"`
	// Namespace is the namespace of the steps that name none. Without it,
	// they use the client's own, default.
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	// Vars are values the scenario computes once, before its first step,
	// from ${run} and ${env.*} only.
	Vars    map[string]string `json:"vars,omitempty" yaml:"vars,omitempty"`
	Steps   []Step            `json:"steps" yaml:"steps"`
	Cleanup []Step            `json:"cleanup,omitempty" yaml:"cleanup,omitempty"`
}

// Step is one call of an SDK method and what it must give.
type Step struct {
	// Name says what the step does, for reports.
	Name string `json:"name,omitempty" yaml:"name,omitempty"`
	// Call is the method, service.method in lower camel case, such as
	// functions.create.
	Call string `json:"call" yaml:"call"`
	// As is the principal whose client makes the call: default when empty.
	As string `json:"as,omitempty" yaml:"as,omitempty"`
	// Tenant and Namespace make the call with a copy of the client for
	// another tenant or namespace (WithTenant, WithNamespace).
	Tenant    string `json:"tenant,omitempty" yaml:"tenant,omitempty"`
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	// Args are the arguments of the method, by the names of Methods.
	Args map[string]any `json:"args,omitempty" yaml:"args,omitempty"`
	// TimeoutMS bounds one attempt: DefaultTimeoutMS when it is 0.
	TimeoutMS  int         `json:"timeout_ms,omitempty" yaml:"timeout_ms,omitempty"`
	Eventually *Eventually `json:"eventually,omitempty" yaml:"eventually,omitempty"`
	// Expect is what the call must give: success, with no further check,
	// when it is nil.
	Expect *Expect `json:"expect,omitempty" yaml:"expect,omitempty"`
	// Save names variables after paths into the result.
	Save map[string]string `json:"save,omitempty" yaml:"save,omitempty"`
}

// Eventually repeats a step whose outcome does not meet its expectation, for
// what the system does a moment later.
type Eventually struct {
	// TimeoutMS is how long after the first attempt the last may start.
	TimeoutMS int `json:"timeout_ms" yaml:"timeout_ms"`
	// IntervalMS is the wait between the end of one attempt and the next.
	IntervalMS int `json:"interval_ms" yaml:"interval_ms"`
}

// Expect is the outcome a step must have: an error, or a result that
// matches Result and List.
type Expect struct {
	// Result must match the result of the call in its wire JSON, as a
	// subset.
	Result any              `json:"result,omitempty" yaml:"result,omitempty"`
	List   *ListExpectation `json:"list,omitempty" yaml:"list,omitempty"`
	Error  *ExpectedError   `json:"error,omitempty" yaml:"error,omitempty"`
}

// ListExpectation checks the items of a list: the result when it is an
// array, its items when it is a page.
type ListExpectation struct {
	Count    *int `json:"count,omitempty" yaml:"count,omitempty"`
	MinCount *int `json:"min_count,omitempty" yaml:"min_count,omitempty"`
	// Contains are values that each match at least one item.
	Contains []any `json:"contains,omitempty" yaml:"contains,omitempty"`
	// Excludes are values that match no item.
	Excludes []any `json:"excludes,omitempty" yaml:"excludes,omitempty"`
}

// ExpectedError is the API error a step must end with.
type ExpectedError struct {
	Status int    `json:"status" yaml:"status"`
	Code   string `json:"code,omitempty" yaml:"code,omitempty"`
	// RetryAfter is RetryPresent or RetryAbsent, or empty for no check.
	RetryAfter string `json:"retry_after,omitempty" yaml:"retry_after,omitempty"`
}

// The values of ExpectedError.RetryAfter.
const (
	RetryPresent = "present"
	RetryAbsent  = "absent"
)

// Principals are the identities a step may act as, each a Tikti API key of
// a tenant. README.md says where a runner finds them.
var Principals = []string{"default", "reader", "throttled", "admin"}

// EnvKeys are the values a runner gives the scenarios as ${env.<key>}.
var EnvKeys = []string{"tenant", "other_tenant", "throttled_tenant", "admin_tenant"}
