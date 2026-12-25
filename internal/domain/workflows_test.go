package domain

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func validStart() WorkflowStart {
	return WorkflowStart{
		Domain: "orders", WorkflowID: "order-7", WorkflowType: "OrderFlow", TaskList: "orders-tl",
		ExecutionStartToCloseTimeoutSeconds: 60,
	}
}

// refusedFor reports whether err is a CS_VALIDATION_FAILED that says what.
func refusedFor(err error, what string) bool {
	var coded *cserrors.CSError
	return errors.As(err, &coded) && coded.Code == cserrors.CSValidationFailed && strings.Contains(coded.Message, what)
}

// A start names its domain, workflow ID, type, task list and how long the run
// may take; its other members are optional, but must be in range, and its
// input and memo JSON.
func TestAStartOfAWorkflowNamesWhatCadenceNeeds(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*WorkflowStart)
		refuse string
	}{
		"the least":                  {func(*WorkflowStart) {}, ""},
		"every member":               {func(s *WorkflowStart) { *s = everyMember() }, ""},
		"each policy of reuse":       {func(s *WorkflowStart) { s.WorkflowIDReusePolicy = WorkflowIDReuseTerminateIfRunning }, ""},
		"no domain":                  {func(s *WorkflowStart) { s.Domain = " " }, "domain is required"},
		"no workflow ID":             {func(s *WorkflowStart) { s.WorkflowID = "" }, "workflowId is required"},
		"no type":                    {func(s *WorkflowStart) { s.WorkflowType = "" }, "workflowType is required"},
		"no task list":               {func(s *WorkflowStart) { s.TaskList = "" }, "taskList is required"},
		"no timeout of the run":      {func(s *WorkflowStart) { s.ExecutionStartToCloseTimeoutSeconds = 0 }, "executionStartToCloseTimeoutSeconds is required"},
		"a negative run timeout":     {func(s *WorkflowStart) { s.ExecutionStartToCloseTimeoutSeconds = -1 }, "executionStartToCloseTimeoutSeconds is required"},
		"an infinite run timeout":    {func(s *WorkflowStart) { s.ExecutionStartToCloseTimeoutSeconds = math.Inf(1) }, "executionStartToCloseTimeoutSeconds is required"},
		"a negative task timeout":    {func(s *WorkflowStart) { s.TaskStartToCloseTimeoutSeconds = -2 }, "taskStartToCloseTimeoutSeconds"},
		"a policy Cadence has not":   {func(s *WorkflowStart) { s.WorkflowIDReusePolicy = "Sometimes" }, `workflowIdReusePolicy "Sometimes"`},
		"a policy in other capitals": {func(s *WorkflowStart) { s.WorkflowIDReusePolicy = "rejectDuplicate" }, "workflowIdReusePolicy"},
		"a negative retry interval": {func(s *WorkflowStart) {
			s.RetryPolicy = &WorkflowRetryPolicy{InitialIntervalSeconds: -1}
		}, "retry policy"},
		"negative attempts": {func(s *WorkflowStart) { s.RetryPolicy = &WorkflowRetryPolicy{MaximumAttempts: -1} }, "retry policy"},
		"an input not JSON": {func(s *WorkflowStart) { s.Input = json.RawMessage(`{oops`) }, "input is not JSON"},
		"a memo without name": {func(s *WorkflowStart) {
			s.Memo = map[string]json.RawMessage{"": json.RawMessage(`1`)}
		}, "a field of the memo has no name"},
		"a memo not JSON": {func(s *WorkflowStart) { s.Memo = map[string]json.RawMessage{"m": json.RawMessage(`x`)} }, "the memo field m is not JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			s := validStart()
			tc.change(&s)
			err := s.Validate()
			if tc.refuse == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			if !refusedFor(err, tc.refuse) {
				t.Fatalf("err = %v, want CS_VALIDATION_FAILED saying %q", err, tc.refuse)
			}
		})
	}
}

func everyMember() WorkflowStart {
	s := validStart()
	s.Input = json.RawMessage(`{"sku":"a-1"}`)
	s.TaskStartToCloseTimeoutSeconds = 15
	s.WorkflowIDReusePolicy = WorkflowIDReuseAllowDuplicate
	s.RetryPolicy = &WorkflowRetryPolicy{InitialIntervalSeconds: 1, BackoffCoefficient: 2, MaximumIntervalSeconds: 10, MaximumAttempts: 3, ExpirationIntervalSeconds: 60}
	s.CronSchedule = "*/5 * * * *"
	s.Memo = map[string]json.RawMessage{"owner": json.RawMessage(`"shop"`)}
	return s
}

// The other calls name a run by its domain and workflow ID, and what each
// sends besides must be there and be JSON.
func TestTheCallsOfARunNameIt(t *testing.T) {
	ref := WorkflowRef{Domain: "orders", WorkflowID: "order-7"}
	for name, tc := range map[string]struct {
		err    error
		refuse string
	}{
		"a ref":                       {ref.Validate(), ""},
		"a ref with a run":            {WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "r"}.Validate(), ""},
		"a ref without domain":        {WorkflowRef{WorkflowID: "order-7"}.Validate(), "domain is required"},
		"a ref without workflow":      {WorkflowRef{Domain: "orders"}.Validate(), "workflowId is required"},
		"a signal":                    {WorkflowSignal{WorkflowRef: ref, SignalName: "paid", Input: json.RawMessage(`1`)}.Validate(), ""},
		"a signal without name":       {WorkflowSignal{WorkflowRef: ref}.Validate(), "signalName is required"},
		"a signal without run":        {WorkflowSignal{SignalName: "paid"}.Validate(), "domain is required"},
		"a signal input not JSON":     {WorkflowSignal{WorkflowRef: ref, SignalName: "paid", Input: json.RawMessage(`{`)}.Validate(), "input is not JSON"},
		"a signal with start":         {WorkflowSignalWithStart{WorkflowStart: validStart(), SignalName: "paid"}.Validate(), ""},
		"a signal with a bad start":   {WorkflowSignalWithStart{SignalName: "paid"}.Validate(), "domain is required"},
		"a signal with start unnamed": {WorkflowSignalWithStart{WorkflowStart: validStart()}.Validate(), "signalName is required"},
		"a signal input with start":   {WorkflowSignalWithStart{WorkflowStart: validStart(), SignalName: "s", SignalInput: json.RawMessage(`[`)}.Validate(), "signalInput is not JSON"},
		"a query":                     {WorkflowQuery{WorkflowRef: ref, QueryType: "state", Args: json.RawMessage(`[1]`)}.Validate(), ""},
		"a query without type":        {WorkflowQuery{WorkflowRef: ref}.Validate(), "queryType is required"},
		"query arguments not JSON":    {WorkflowQuery{WorkflowRef: ref, QueryType: "state", Args: json.RawMessage(`a`)}.Validate(), "args is not JSON"},
		"a termination":               {WorkflowTerminate{WorkflowRef: ref, Reason: "stuck"}.Validate(), ""},
		"a termination without run":   {WorkflowTerminate{Reason: "stuck"}.Validate(), "domain is required"},
		"details not JSON":            {WorkflowTerminate{WorkflowRef: ref, Details: json.RawMessage(`}`)}.Validate(), "details is not JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.refuse == "" {
				if tc.err != nil {
					t.Fatalf("refused: %v", tc.err)
				}
				return
			}
			if !refusedFor(tc.err, tc.refuse) {
				t.Fatalf("err = %v, want CS_VALIDATION_FAILED saying %q", tc.err, tc.refuse)
			}
		})
	}
}

// The members of the calls have the names of the host contract, which a
// cs-wasm module and the bridge of cs-python send: a call reads them as they
// are written.
func TestTheCallsReadTheMembersOfTheContract(t *testing.T) {
	var start WorkflowSignalWithStart
	raw := `{"domain":"orders","workflowId":"order-7","workflowType":"OrderFlow","taskList":"orders-tl","input":{"a":1},
		"executionStartToCloseTimeoutSeconds":60,"taskStartToCloseTimeoutSeconds":5,"workflowIdReusePolicy":"RejectDuplicate",
		"retryPolicy":{"initialIntervalSeconds":1,"backoffCoefficient":2,"maximumIntervalSeconds":3,"maximumAttempts":4,
		"nonRetriableErrorReasons":["x"],"expirationIntervalSeconds":5},"cronSchedule":"@hourly","memo":{"m":true},
		"signalName":"paid","signalInput":[1]}`
	if err := json.Unmarshal([]byte(raw), &start); err != nil {
		t.Fatal(err)
	}
	p := start.RetryPolicy
	if start.Domain != "orders" || start.WorkflowID != "order-7" || start.WorkflowType != "OrderFlow" || start.TaskList != "orders-tl" ||
		string(start.Input) != `{"a":1}` || start.ExecutionStartToCloseTimeoutSeconds != 60 || start.TaskStartToCloseTimeoutSeconds != 5 ||
		start.WorkflowIDReusePolicy != WorkflowIDReuseRejectDuplicate || start.CronSchedule != "@hourly" || string(start.Memo["m"]) != "true" ||
		start.SignalName != "paid" || string(start.SignalInput) != "[1]" ||
		p == nil || p.InitialIntervalSeconds != 1 || p.BackoffCoefficient != 2 || p.MaximumIntervalSeconds != 3 || p.MaximumAttempts != 4 ||
		len(p.NonRetriableErrorReasons) != 1 || p.ExpirationIntervalSeconds != 5 {
		t.Fatalf("read %+v", start)
	}
	var terminate WorkflowTerminate
	if err := json.Unmarshal([]byte(`{"domain":"orders","workflowId":"order-7","runId":"r1","reason":"stuck","details":{"s":1}}`), &terminate); err != nil {
		t.Fatal(err)
	}
	if terminate.RunID != "r1" || terminate.Reason != "stuck" || string(terminate.Details) != `{"s":1}` {
		t.Fatalf("read %+v", terminate)
	}
}
