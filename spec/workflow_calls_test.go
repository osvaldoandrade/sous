package spec

import (
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime/types"
)

// members are the names a JSON object of typ has: the JSON names of its
// fields, sorted.
func members(typ reflect.Type) []string {
	var out []string
	for i := range typ.NumField() {
		if name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ","); name != "" && name != "-" {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// The start and the description of a workflow have the same members in the
// code that reads and writes them (domain.WorkflowStart and
// domain.WorkflowDescription), in the contract, and in what cs.d.ts and
// cs_python.pyi declare: the search attributes of the run among them, which
// cs-python takes as the keyword argument search_attributes.
func TestTheStartAndTheDescriptionOfAWorkflowAreTheDomains(t *testing.T) {
	raw, err := os.ReadFile("cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Calls map[string]struct {
			Args []struct {
				Name string `json:"name"`
			} `json:"args"`
			Result   string `json:"result"`
			Runtimes map[string]struct {
				Description string `json:"description"`
			} `json:"runtimes"`
		} `json:"calls"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}

	start := members(reflect.TypeFor[domain.WorkflowStart]())
	if !slices.Contains(start, "searchAttributes") {
		t.Errorf("a start has the members %v, and no searchAttributes", start)
	}
	var args []string
	for _, arg := range contract.Calls["cadence.startWorkflow"].Args {
		args = append(args, arg.Name)
	}
	if slices.Sort(args); !slices.Equal(args, start) {
		t.Errorf("the contract gives cadence.startWorkflow the args %v, domain.WorkflowStart reads %v", args, start)
	}
	if got := declaredFields(t, types.JavaScript, "interface CsWorkflowStart {"); !slices.Equal(got, start) {
		t.Errorf("CsWorkflowStart of cs.d.ts declares %v, domain.WorkflowStart reads %v", got, start)
	}
	for _, call := range []string{"start_workflow", "signal_with_start_workflow"} {
		signature := regexp.MustCompile(`(?m)^\s*def ` + call + `\(.*$`).FindString(string(types.Python))
		if !strings.Contains(signature, "search_attributes: dict[str, Any] | None = None") {
			t.Errorf("cs_python.pyi declares %q, without the keyword argument search_attributes", strings.TrimSpace(signature))
		}
	}
	if about := contract.Calls["cadence.startWorkflow"].Runtimes["cs-python@1"].Description; !strings.Contains(about, "search_attributes=None") {
		t.Errorf("the contract says of cs.cadence.start_workflow: %s", about)
	}

	description := members(reflect.TypeFor[domain.WorkflowDescription]())
	if !slices.Contains(description, "searchAttributes") {
		t.Errorf("a description has the members %v, and no searchAttributes", description)
	}
	result := contract.Calls["cadence.describeWorkflow"].Result
	named, _, _ := strings.Cut(strings.TrimPrefix(result, "{"), "}")
	inContract := strings.Split(named, ", ")
	if slices.Sort(inContract); !slices.Equal(inContract, description) {
		t.Errorf("the contract gives cadence.describeWorkflow the result %v, domain.WorkflowDescription writes %v", inContract, description)
	}
	if got := declaredFields(t, types.JavaScript, "interface CsWorkflowDescription {"); !slices.Equal(got, description) {
		t.Errorf("CsWorkflowDescription of cs.d.ts declares %v, domain.WorkflowDescription writes %v", got, description)
	}
	if got := declaredFields(t, types.Python, "class WorkflowDescription(TypedDict):"); !slices.Equal(got, description) {
		t.Errorf("WorkflowDescription of cs_python.pyi declares %v, domain.WorkflowDescription writes %v", got, description)
	}
}
