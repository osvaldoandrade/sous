package workflow

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// attributes are search attributes as Cadence keeps them: each value the
// JSON it is.
func attributes(fields map[string]string) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(fields))
	for name, value := range fields {
		out[name] = json.RawMessage(value)
	}
	return out
}

// taggedStart is runStarted with the search attributes the run started with.
func taggedStart(input string, fields map[string]string) cadence.HistoryEvent {
	ev := runStarted(input)
	ev.SearchAttributes = attributes(fields)
	return ev
}

// upserted is the UpsertWorkflowSearchAttributes event of an upsert of
// fields.
func upserted(fields map[string]string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventUpsertWorkflowSearchAttributes, SearchAttributes: attributes(fields)}
}

const upsertFlow = `export default async function() {
	cs.workflow.upsertSearchAttributes({ CustomKeywordField: "paid", CustomIntField: 7, CustomBoolField: true, CustomDoubleField: 1.5, tags: ["a", "b"] });
	await cs.workflow.waitForSignal("more");
	cs.workflow.upsertSearchAttributes({ CustomIntField: 8 });
	await cs.workflow.waitForSignal("never");
}`

// upsertSearchAttributes decides an upsert of the attributes it is given,
// each value as JSON.
func TestUpsertSearchAttributesDecidesAnUpsert(t *testing.T) {
	decisions := decided(t, upsertFlow, runStarted(`{}`), decisionStarted())
	want := []cadence.Decision{{Type: cadence.DecisionUpsertWorkflowSearchAttributes, UpsertWorkflowSearchAttributes: &cadence.UpsertWorkflowSearchAttributesDecision{
		SearchAttributes: attributes(map[string]string{
			"CustomKeywordField": `"paid"`, "CustomIntField": `7`, "CustomBoolField": `true`, "CustomDoubleField": `1.5`, "tags": `["a","b"]`,
		}),
	}}}
	if !reflect.DeepEqual(decisions, want) {
		t.Fatalf("decisions = %+v\nwant %+v", decisions, want)
	}
}

// A replay makes no decision for an upsert the history has: the n-th call is
// the n-th upsert of the history. A call past them is a new decision.
func TestAReplayDoesNotUpsertAgain(t *testing.T) {
	first := upserted(map[string]string{"CustomKeywordField": `"paid"`, "CustomIntField": `7`, "CustomBoolField": `true`, "CustomDoubleField": `1.5`, "tags": `["a","b"]`})
	waiting := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted(), first}
	if again := decided(t, upsertFlow, waiting...); len(again) != 0 {
		t.Fatalf("a replay decided %+v", again)
	}
	signaled := append(append([]cadence.HistoryEvent{}, waiting...), cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionSignaled, SignalName: "more"}, decisionStarted())
	second := decided(t, upsertFlow, signaled...)
	want := []cadence.Decision{{Type: cadence.DecisionUpsertWorkflowSearchAttributes, UpsertWorkflowSearchAttributes: &cadence.UpsertWorkflowSearchAttributesDecision{
		SearchAttributes: attributes(map[string]string{"CustomIntField": `8`}),
	}}}
	if !reflect.DeepEqual(second, want) {
		t.Fatalf("past the first upsert the workflow decided %+v\nwant %+v", second, want)
	}
	both := append(append([]cadence.HistoryEvent{}, signaled...), upserted(map[string]string{"CustomIntField": `8`}))
	if again := decided(t, upsertFlow, both...); len(again) != 0 {
		t.Fatalf("a replay of both upserts decided %+v", again)
	}
}

// A history whose upsert at the place of a call set other attributes than
// the call names contradicts the code: the decision task fails.
func TestAnUpsertOfOtherAttributesThanTheHistoryHasIsNondeterministic(t *testing.T) {
	src := `export default async function() {
		cs.workflow.upsertSearchAttributes({ CustomKeywordField: "paid", CustomIntField: 7 });
		await cs.workflow.waitForSignal("never");
	}`
	for name, tc := range map[string]struct {
		recorded map[string]string
		want     string
	}{
		"another name": {
			map[string]string{"CustomKeywordField": `"paid"`, "CustomDoubleField": `7`},
			`workflow: nondeterministic search attributes at upsert-0: history had "CustomDoubleField, CustomKeywordField", code upserts "CustomIntField, CustomKeywordField"`,
		},
		"fewer names": {
			map[string]string{"CustomKeywordField": `"paid"`},
			`workflow: nondeterministic search attributes at upsert-0: history had "CustomKeywordField", code upserts "CustomIntField, CustomKeywordField"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			res, err := inDomain(t, &Executor{}, src, runStarted(`{}`), decisionStarted(), upserted(tc.recorded))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("execute = %v\nwant %s", err, tc.want)
			}
			if len(res.Decisions) != 0 {
				t.Fatalf("a run that could not decide decided %+v", res.Decisions)
			}
		})
	}
	// The same names with other values are the same upsert: the history says
	// what the values were.
	same := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted(), upserted(map[string]string{"CustomKeywordField": `"due"`, "CustomIntField": `1`})}
	if again := decided(t, src, same...); len(again) != 0 {
		t.Fatalf("a replay with other values decided %+v", again)
	}
}

const readingFlow = `export default async function() {
	const before = cs.workflow.searchAttributes();
	cs.workflow.upsertSearchAttributes({ CustomIntField: 8, CustomBoolField: true });
	const after = cs.workflow.searchAttributes();
	after.mine = "a change of the workflow's own";
	return { before, after: cs.workflow.searchAttributes(), names: Object.keys(cs.workflow.searchAttributes()) };
}`

// searchAttributes are those the run started with, with the upserts the
// workflow made up to there merged in: before an upsert and after it, in the
// decision task that makes it and in a replay of it. What it returns is the
// workflow's to change, and its names are in order.
func TestSearchAttributesAreThoseOfTheStartWithTheUpsertsMergedIn(t *testing.T) {
	start := taggedStart(`{}`, map[string]string{"CustomKeywordField": `"k1"`, "CustomIntField": `7`, "note": `plain text`})
	want := map[string]any{
		"before": map[string]any{"CustomKeywordField": "k1", "CustomIntField": float64(7), "note": "plain text"},
		"after":  map[string]any{"CustomKeywordField": "k1", "CustomIntField": float64(8), "CustomBoolField": true, "note": "plain text"},
		"names":  []any{"CustomBoolField", "CustomIntField", "CustomKeywordField", "note"},
	}
	first := decided(t, readingFlow, start, decisionStarted())
	if len(first) != 2 || first[0].Type != cadence.DecisionUpsertWorkflowSearchAttributes {
		t.Fatalf("decisions = %+v", first)
	}
	if got := completion(t, first); !reflect.DeepEqual(got, want) {
		t.Fatalf("the first decision read %v\nwant %v", got, want)
	}
	replayed := decided(t, readingFlow, start, decisionStarted(), upserted(map[string]string{"CustomIntField": `8`, "CustomBoolField": `true`}), decisionStarted())
	if len(replayed) != 1 {
		t.Fatalf("a replay decided %+v", replayed)
	}
	if got := completion(t, replayed); !reflect.DeepEqual(got, want) {
		t.Fatalf("a replay read %v\nwant %v", got, want)
	}
	// A run started without any has none until it sets one.
	bare := decided(t, `export default function() {
		const before = cs.workflow.searchAttributes();
		cs.workflow.upsertSearchAttributes({ CustomKeywordField: "late" });
		return { before, after: cs.workflow.searchAttributes() };
	}`, runStarted(`{}`), decisionStarted())
	if got, want := completion(t, bare), map[string]any{"before": map[string]any{}, "after": map[string]any{"CustomKeywordField": "late"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("a run started without search attributes read %v, want %v", got, want)
	}
}

// A replay reads the values the history has for an upsert, which are what
// Cadence keeps, whatever the code gives now.
func TestAReplayReadsTheValuesTheHistoryHas(t *testing.T) {
	src := `export default function() {
		cs.workflow.upsertSearchAttributes({ CustomIntField: 9 });
		return cs.workflow.searchAttributes();
	}`
	got := completion(t, decided(t, src, runStarted(`{}`), decisionStarted(), upserted(map[string]string{"CustomIntField": `8`}), decisionStarted()))
	if want := map[string]any{"CustomIntField": float64(8)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the replay read %v, want %v", got, want)
	}
}

// upsertSearchAttributes takes an object with an attribute at least: anything
// else is a TypeError the workflow may catch, and decides nothing.
func TestUpsertSearchAttributesRefusesWhatIsNoObjectOfAttributes(t *testing.T) {
	const notAnObject = "TypeError: upsertSearchAttributes: the search attributes must be an object of attribute names, each with a JSON value"
	for arg, want := range map[string]string{
		``:                           notAnObject,
		`null`:                       notAnObject,
		`"CustomIntField"`:           notAnObject,
		`7`:                          notAnObject,
		`["CustomIntField"]`:         notAnObject,
		`() => 1`:                    notAnObject,
		`{ CustomDoubleField: NaN }`: notAnObject,
		`{}`:                         "TypeError: upsertSearchAttributes: the search attributes name no attribute",
	} {
		decisions := decided(t, `export default function() {
			try { cs.workflow.upsertSearchAttributes(`+arg+`) } catch (e) { return String(e) }
			return "upserted";
		}`, runStarted(`{}`), decisionStarted())
		if got := completion(t, decisions); got != want || len(decisions) != 1 {
			t.Errorf("upsertSearchAttributes(%s) = %v, deciding %v\nwant %s", arg, got, decisionTypes(decisions), want)
		}
	}
	_, err := inDomain(t, &Executor{}, `export default function() { cs.workflow.upsertSearchAttributes([]) }`, runStarted(`{}`), decisionStarted())
	if err == nil || !strings.Contains(err.Error(), "the search attributes must be an object") {
		t.Fatalf("an upsert the workflow does not catch = %v, want the decision task to fail", err)
	}
}

// The search attributes of the options of executeChild reach the decision
// that starts the child, each value as JSON; a child started without the
// option has none, whatever its parent has.
func TestTheSearchAttributesOfAChildReachItsDecision(t *testing.T) {
	start := taggedStart(`{}`, map[string]string{"CustomKeywordField": `"parent"`})
	decisions := decided(t, `export default function() {
		cs.workflow.executeChild("Child", null, { searchAttributes: { CustomKeywordField: "child", CustomIntField: 3 } });
		cs.workflow.executeChild("Child", null);
		cs.workflow.executeChild("Child", null, { searchAttributes: {} });
		return new Promise(() => {});
	}`, start, decisionStarted())
	if len(decisions) != 3 {
		t.Fatalf("decisions = %+v", decisions)
	}
	want := attributes(map[string]string{"CustomKeywordField": `"child"`, "CustomIntField": `3`})
	if got := decisions[0].StartChildWorkflowExecution.SearchAttributes; !reflect.DeepEqual(got, want) {
		t.Fatalf("the child starts with %s, want %s", got, want)
	}
	for i, d := range decisions[1:] {
		if got := d.StartChildWorkflowExecution.SearchAttributes; got != nil {
			t.Errorf("child %d starts with %s, want none", i+1, got)
		}
	}
	_, err := inDomain(t, &Executor{}, `export default function() { cs.workflow.executeChild("Child", null, { searchAttributes: ["CustomIntField"] }) }`, runStarted(`{}`), decisionStarted())
	if err == nil || !strings.Contains(err.Error(), "TypeError: executeChild: the options are not valid: searchAttributes must be an object of attribute names, each with a JSON value") {
		t.Fatalf("search attributes that are no object = %v", err)
	}
}

// A run that continues as new keeps its search attributes: the decision
// names those the run has as it closes, its start's with its upserts, because
// Cadence gives the new run only what the decision names. The option
// searchAttributes names others, or none.
func TestContinueAsNewKeepsTheSearchAttributesOfTheRun(t *testing.T) {
	start := taggedStart(`{}`, map[string]string{"CustomKeywordField": `"first"`, "CustomIntField": `1`})
	continuation := func(t *testing.T, src string, events ...cadence.HistoryEvent) *cadence.ContinueAsNewWorkflowDecision {
		t.Helper()
		decisions := decided(t, src, events...)
		last := decisions[len(decisions)-1]
		if last.Type != cadence.DecisionContinueAsNewWorkflowExecution {
			t.Fatalf("decisions = %+v", decisions)
		}
		return last.ContinueAsNewWorkflowExecution
	}
	for name, tc := range map[string]struct {
		src    string
		events []cadence.HistoryEvent
		want   map[string]string
	}{
		"those of the start": {
			`export default function() { cs.workflow.continueAsNew({ n: 2 }) }`,
			[]cadence.HistoryEvent{start, decisionStarted()},
			map[string]string{"CustomKeywordField": `"first"`, "CustomIntField": `1`},
		},
		"with an upsert of this decision task": {
			`export default function() {
				cs.workflow.upsertSearchAttributes({ CustomIntField: 2, CustomBoolField: true });
				cs.workflow.continueAsNew({ n: 2 });
			}`,
			[]cadence.HistoryEvent{start, decisionStarted()},
			map[string]string{"CustomKeywordField": `"first"`, "CustomIntField": `2`, "CustomBoolField": `true`},
		},
		"with an upsert of the history": {
			`export default async function() {
				cs.workflow.upsertSearchAttributes({ CustomIntField: 2 });
				await cs.workflow.waitForSignal("go");
				cs.workflow.continueAsNew({ n: 2 });
			}`,
			[]cadence.HistoryEvent{
				start, decisionStarted(), upserted(map[string]string{"CustomIntField": `2`}),
				{Type: cadence.EventWorkflowExecutionSignaled, SignalName: "go"},
				decisionStarted(),
			},
			map[string]string{"CustomKeywordField": `"first"`, "CustomIntField": `2`},
		},
		"with an upsert made before the run closes": {
			`export default function() {
				try { cs.workflow.continueAsNew({ n: 2 }) } finally { cs.workflow.upsertSearchAttributes({ CustomIntField: 2 }) }
			}`,
			[]cadence.HistoryEvent{start, decisionStarted()},
			map[string]string{"CustomKeywordField": `"first"`, "CustomIntField": `2`},
		},
		"those of the start, by an option of null": {
			`export default function() { cs.workflow.continueAsNew({ n: 2 }, { searchAttributes: null, taskList: undefined }) }`,
			[]cadence.HistoryEvent{start, decisionStarted()},
			map[string]string{"CustomKeywordField": `"first"`, "CustomIntField": `1`},
		},
		"those the option names": {
			`export default function() { cs.workflow.continueAsNew({ n: 2 }, { searchAttributes: { CustomStringField: "second" } }) }`,
			[]cadence.HistoryEvent{start, decisionStarted()},
			map[string]string{"CustomStringField": `"second"`},
		},
		"none, by the option": {
			`export default function() { cs.workflow.continueAsNew({ n: 2 }, { searchAttributes: {} }) }`,
			[]cadence.HistoryEvent{start, decisionStarted()},
			nil,
		},
		"none, of a run that has none": {
			`export default function() { cs.workflow.continueAsNew({ n: 2 }) }`,
			[]cadence.HistoryEvent{runStarted(`{}`), decisionStarted()},
			nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var want map[string]json.RawMessage
			if tc.want != nil {
				want = attributes(tc.want)
			}
			got := continuation(t, tc.src, tc.events...)
			if !reflect.DeepEqual(got.SearchAttributes, want) {
				t.Fatalf("the new run starts with %s, want %s", got.SearchAttributes, want)
			}
			if got.WorkflowType != "Flow" || got.Tasklist != "flows" || got.ExecutionStartToCloseTimeout != time.Hour {
				t.Fatalf("the continuation is %+v", got)
			}
		})
	}
	_, err := inDomain(t, &Executor{}, `export default function() { cs.workflow.continueAsNew(null, { searchAttributes: "CustomIntField" }) }`, start, decisionStarted())
	if err == nil || !strings.Contains(err.Error(), "TypeError: continueAsNew: the options are not valid: searchAttributes must be an object of attribute names, each with a JSON value") {
		t.Fatalf("search attributes that are no object = %v", err)
	}
}

// A query handler reads the search attributes of the run, as the replay left
// them, and may not set any: an upsert decides.
func TestAHandlerReadsTheSearchAttributesAndMayNotUpsert(t *testing.T) {
	src := `export default async function() {
		cs.workflow.setQueryHandler("attributes", () => cs.workflow.searchAttributes());
		cs.workflow.setQueryHandler("upsert", () => cs.workflow.upsertSearchAttributes({ CustomIntField: 9 }));
		cs.workflow.upsertSearchAttributes({ CustomIntField: 8 });
		await cs.workflow.waitForSignal("never");
	}`
	events := history(taggedStart(`{}`, map[string]string{"CustomKeywordField": `"k1"`}), decisionStarted(), upserted(map[string]string{"CustomIntField": `8`}))
	task := &cadence.DecisionTask{Domain: "orders", RunID: "run-1", History: events, Queries: map[string]cadence.Query{"1": {Type: "attributes"}, "2": {Type: "upsert"}, "3": {Type: "attributes"}}}
	res, err := (&Executor{}).Execute(context.Background(), []byte(src), task)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"CustomKeywordField": "k1", "CustomIntField": float64(8)}
	for _, id := range []string{"1", "3"} {
		if got := answerOf(t, res.QueryResults[id]); !reflect.DeepEqual(got, want) {
			t.Errorf("query %s answered %v, want %v", id, got, want)
		}
	}
	if got, want := res.QueryResults["2"].Error, `query "upsert" failed: TypeError: upsertSearchAttributes: a query handler may not decide or wait`; got != want {
		t.Errorf("the handler that upserts answered %q, want the error %q", got, want)
	}
	if len(res.Decisions) != 0 {
		t.Fatalf("a handler decided %v", decisionTypes(res.Decisions))
	}
}
