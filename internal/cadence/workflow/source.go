package workflow

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// wrapWorkflowSource adapts the publisher's ESM `export default`
// module into a script the goja interpreter can parse, then lands the
// default export on globalThis under a known name. The wrapper mirrors
// runner.transformESModule but uses a workflow-scoped global to keep
// the surfaces apart in mixed test rigs.
func wrapWorkflowSource(src string) string {
	switch {
	case strings.Contains(src, "export default function "):
		// `export default function name(...) { ... }` — rename then reassign.
		out := strings.Replace(src, "export default function ", "function ", 1)
		name := identAfter(out, "function ")
		return out + "\nglobalThis.__cs_workflow_default = " + name + ";\n"
	case strings.Contains(src, "export default async function "):
		out := strings.Replace(src, "export default async function ", "async function ", 1)
		name := identAfter(out, "async function ")
		return out + "\nglobalThis.__cs_workflow_default = " + name + ";\n"
	case strings.Contains(src, "export default function("):
		out := strings.Replace(src, "export default function(", "const __cs_workflow_default = function(", 1)
		return out + "\nglobalThis.__cs_workflow_default = __cs_workflow_default;\n"
	case strings.Contains(src, "export default async function("):
		out := strings.Replace(src, "export default async function(", "const __cs_workflow_default = async function(", 1)
		return out + "\nglobalThis.__cs_workflow_default = __cs_workflow_default;\n"
	case strings.Contains(src, "export default "):
		out := strings.Replace(src, "export default ", "const __cs_workflow_default = ", 1)
		return out + "\nglobalThis.__cs_workflow_default = __cs_workflow_default;\n"
	default:
		// CommonJS-style fallback: pick up module.exports.default.
		return src + "\nif (typeof module !== 'undefined' && module.exports && module.exports.default) { globalThis.__cs_workflow_default = module.exports.default; }\n"
	}
}

// identAfter returns the JS-identifier-like token immediately after
// the first occurrence of marker. Used by wrapWorkflowSource to
// recover the function name from a `function NAME(...)` shape.
func identAfter(s, marker string) string {
	idx := strings.Index(s, marker)
	if idx < 0 {
		return ""
	}
	start := idx + len(marker)
	end := start
	for end < len(s) && isIdentByte(s[end]) {
		end++
	}
	return s[start:end]
}

func isIdentByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '$'
}

// workflowInput shapes the input payload passed to the workflow function:
// the JSON input of the first WorkflowExecutionStarted event that carries
// one, as an object, and an empty object when none does.
func workflowInput(task *cadence.DecisionTask) map[string]any {
	for _, ev := range task.History {
		if ev.Type != "WorkflowExecutionStarted" {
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
	b64, _ := ev.Attributes["input_base64"].(string)
	if b64 == "" {
		return nil, false
	}
	raw := decodeBase64Tolerant(b64)
	if raw == nil {
		return nil, false
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, false
	}
	if m, ok := v.(map[string]any); ok {
		return m, true
	}
	return map[string]any{"value": v}, true
}

// isPendingException reports whether err is the pendingMarker thrown
// from inside a scheduleActivity call. The marker crosses the JS
// boundary, where workflow code may catch and rethrow it inside an
// error of its own, so it is recognised by its text: the canonical
// handshake between the binding and the executor.
func isPendingException(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), pendingMarker)
}

// decodeBase64Tolerant accepts std and url-safe alphabets and silently
// drops a decode failure by returning nil. The caller treats nil as
// "no payload" — workflow authors that need the byte-exact value
// should not encode it as base64 in the first place.
func decodeBase64Tolerant(s string) []byte {
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b
	}
	if b, err := base64.URLEncoding.DecodeString(s); err == nil {
		return b
	}
	if b, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return b
	}
	return nil
}
