package workflow

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// namedDefault matches the export of a named function declaration, whose
// name the module may use before the declaration.
var namedDefault = regexp.MustCompile(`export default(\s+async)?\s+function\s+([A-Za-z_$][\w$]*)\s*\(`)

// wrapWorkflowSource adapts the publisher's ESM `export default` module into
// a script the goja interpreter can parse, and lands the default export on
// globalThis under a known name. A named function stays a declaration; any
// other default export (an anonymous function, with or without a space
// before its parameters, an arrow function) becomes the value of a const.
func wrapWorkflowSource(src string) string {
	if m := namedDefault.FindStringSubmatchIndex(src); m != nil {
		name := src[m[4]:m[5]]
		out := src[:m[0]] + strings.TrimPrefix(src[m[0]:m[1]], "export default") + src[m[1]:]
		return out + "\nglobalThis.__cs_workflow_default = " + name + ";\n"
	}
	if strings.Contains(src, "export default ") {
		out := strings.Replace(src, "export default ", "const __cs_workflow_default = ", 1)
		return out + "\nglobalThis.__cs_workflow_default = __cs_workflow_default;\n"
	}
	// CommonJS-style fallback: pick up module.exports.default.
	return src + "\nif (typeof module !== 'undefined' && module.exports && module.exports.default) { globalThis.__cs_workflow_default = module.exports.default; }\n"
}

// workflowInput shapes the input payload passed to the workflow function:
// the JSON input of the first WorkflowExecutionStarted event that carries
// one, as an object, and an empty object when none does.
func workflowInput(task *cadence.DecisionTask) map[string]any {
	for _, ev := range task.History {
		if ev.Type != cadence.EventWorkflowExecutionStarted {
			continue
		}
		if input, ok := startedInput(ev); ok {
			return input
		}
	}
	return map[string]any{}
}

// startedInput decodes the input of a WorkflowExecutionStarted event. A value
// that is not an object is put under "value".
func startedInput(ev cadence.HistoryEvent) (map[string]any, bool) {
	if len(ev.Payload) == 0 {
		return nil, false
	}
	var v any
	if err := json.Unmarshal(ev.Payload, &v); err != nil {
		return nil, false
	}
	if m, ok := v.(map[string]any); ok {
		return m, true
	}
	return map[string]any{"value": v}, true
}
