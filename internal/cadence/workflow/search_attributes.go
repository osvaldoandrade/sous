package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// The search attributes of a run are what Cadence indexes it by: attribute
// names, each with a value, which Cadence keeps as JSON. A run has those its
// start gave it, in its WorkflowExecutionStarted event, and those the
// workflow set since with upsertSearchAttributes, each upsert an
// UpsertWorkflowSearchAttributes event. A replay finds the n-th upsert of
// the workflow in the n-th such event of the history, and does not decide it
// again.

// searchAttributes are search attributes as a workflow writes them: an
// object of attribute names, each with a value JSON can hold.
type searchAttributes map[string]json.RawMessage

// notSearchAttributes says what a workflow gave in the place of search
// attributes that are none.
const notSearchAttributes = "must be an object of attribute names, each with a JSON value"

// UnmarshalJSON reads the attributes of an object, each value as the JSON it
// is, and nothing from null. Any other JSON is an error that says what the
// option searchAttributes takes.
func (s *searchAttributes) UnmarshalJSON(raw []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return errors.New("searchAttributes " + notSearchAttributes)
	}
	*s = fields
	return nil
}

// fields are the attributes as a decision carries them: nil when there are
// none.
func (s searchAttributes) fields() map[string]json.RawMessage {
	if len(s) == 0 {
		return nil
	}
	return s
}

// attributeNames are the names of attributes, in order, as a message lists
// them.
func attributeNames(attributes map[string]json.RawMessage) string {
	return strings.Join(slices.Sorted(maps.Keys(attributes)), ", ")
}

// upsertSearchAttributes is cs.workflow.upsertSearchAttributes(attributes):
// it sets the search attributes named, each to its value as JSON, and leaves
// the others of the run as they are. The upsert is decided unless the
// history has it: the upserts of a run are found in the order the workflow
// makes them, and the history contradicts the code when the upsert it has at
// that place set other attributes.
func (a *activation) upsertSearchAttributes(call goja.FunctionCall) goja.Value {
	a.step()
	raw, err := encodeJSON(call.Argument(0))
	var attributes searchAttributes
	if err == nil && raw != nil {
		err = json.Unmarshal(raw, &attributes)
	}
	if err != nil || raw == nil {
		panic(a.rt.NewTypeError("upsertSearchAttributes: the search attributes " + notSearchAttributes))
	}
	if len(attributes) == 0 {
		panic(a.rt.NewTypeError("upsertSearchAttributes: the search attributes name no attribute"))
	}
	n := a.upserts
	a.upserts++
	if n < len(a.log.upserts) {
		// The values are those the history has, which are what Cadence
		// keeps, whatever the code gives now.
		recorded := a.log.upserts[n].SearchAttributes
		if had, upserts := attributeNames(recorded), attributeNames(attributes); had != upserts {
			a.fail(fmt.Errorf("workflow: nondeterministic search attributes at upsert-%d: history had %q, code upserts %q", n, had, upserts))
		}
		maps.Copy(a.attributes, recorded)
		return goja.Undefined()
	}
	a.decisions = append(a.decisions, cadence.Decision{
		Type:                           cadence.DecisionUpsertWorkflowSearchAttributes,
		UpsertWorkflowSearchAttributes: &cadence.UpsertWorkflowSearchAttributesDecision{SearchAttributes: attributes},
	})
	maps.Copy(a.attributes, attributes)
	return goja.Undefined()
}

// readSearchAttributes is cs.workflow.searchAttributes(): the search
// attributes of the run where the workflow stands, those it started with and
// those its upserts set up to there, each value decoded from JSON, as a new
// object whose names are in order. It decides nothing.
func (a *activation) readSearchAttributes(goja.FunctionCall) goja.Value {
	attributes := a.rt.NewObject()
	for _, name := range slices.Sorted(maps.Keys(a.attributes)) {
		_ = attributes.Set(name, a.decode(a.attributes[name]))
	}
	return attributes
}
