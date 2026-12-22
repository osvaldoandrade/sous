package types

import (
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// contractPath is the host contract, which types the event and the source of
// each trigger.
const contractPath = "../../../spec/cs.host.v1.json"

// contractTrigger is a trigger as the contract describes it.
type contractTrigger struct {
	Event    string   `json:"event"`
	Source   []string `json:"source"`
	Produced *bool    `json:"produced"`
}

// contractTriggers reads the triggers the contract says a function is
// started by, by their type.
func contractTriggers(t *testing.T) map[string]contractTrigger {
	t.Helper()
	raw, err := os.ReadFile(contractPath)
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Triggers map[string]json.RawMessage `json:"triggers"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	out := map[string]contractTrigger{}
	for name, rawTrigger := range contract.Triggers {
		if name == "description" {
			continue
		}
		var trigger contractTrigger
		if err := json.Unmarshal(rawTrigger, &trigger); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if trigger.Produced != nil && !*trigger.Produced {
			continue
		}
		out[name] = trigger
	}
	return out
}

// sortedKeys are the keys of m in order.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// fieldTypes reads the fields of the interface that opening starts whose
// type is a name alone, as "api: CsApiSource;", by field.
func fieldTypes(t *testing.T, opening string) map[string]string {
	t.Helper()
	i := strings.Index(string(JavaScript), opening)
	if i < 0 {
		t.Fatalf("no %q", opening)
	}
	field := regexp.MustCompile(`^\s*(\w+)\??:\s*(\w+);`)
	out := map[string]string{}
	for _, line := range strings.Split(string(JavaScript[i:]), "\n")[1:] {
		if strings.TrimSpace(line) == "}" {
			break
		}
		if m := field.FindStringSubmatch(line); m != nil {
			out[m[1]] = m[2]
		}
	}
	return out
}

// queuedKeys are the keys of the source of queued work, which the contract
// names for all triggers at once.
var queuedKeys = []string{"attempt", "retry_of"}

// cs.d.ts types the source of every trigger the contract has, with the keys
// the contract gives it, and those of queued work where it may be queued.
func TestCsDTSTypesTheSourceOfEachTrigger(t *testing.T) {
	triggers := contractTriggers(t)
	sources := fieldTypes(t, "interface CsTriggerSources {")
	if got, want := sortedKeys(sources), sortedKeys(triggers); !slices.Equal(got, want) {
		t.Fatalf("CsTriggerSources types %v, the contract has the triggers %v", got, want)
	}
	for name, trigger := range triggers {
		declared := declaredFields(t, JavaScript, "interface "+sources[name]+" {")
		for _, key := range trigger.Source {
			if !slices.Contains(declared, key) {
				t.Errorf("%s: %s declares %v, without %s of the contract", name, sources[name], declared, key)
			}
		}
		for _, key := range declared {
			if !slices.Contains(trigger.Source, key) && !slices.Contains(queuedKeys, key) {
				t.Errorf("%s: %s declares %s, which the contract does not give", name, sources[name], key)
			}
		}
	}
	events := declaredFields(t, JavaScript, "interface CsEvents {")
	if want := sortedKeys(triggers); !slices.Equal(events, want) {
		t.Errorf("CsEvents types the events of %v, the contract has the triggers %v", events, want)
	}
}

// The events the contract gives a shape have the fields cs.d.ts declares.
func TestCsDTSTypesTheEventsTheContractShapes(t *testing.T) {
	triggers := contractTriggers(t)
	for _, tc := range []struct {
		trigger string
		// interfaces is the interface of the event, by the path of its
		// object in the event: "" for the event itself.
		interfaces map[string]string
	}{
		{"http", map[string]string{"": "CsHttpEvent"}},
		{"cadence", map[string]string{"": "CsCadenceEvent", "cadence": "CsCadenceSource", "input": "CsCadenceInput"}},
	} {
		shape := objectKeys(t, triggers[tc.trigger].Event)
		for path, name := range tc.interfaces {
			if got, want := declaredFields(t, JavaScript, "interface "+name+" {"), shape[path]; !slices.Equal(got, want) {
				t.Errorf("%s: %s declares %v, the contract gives %q the keys %v", tc.trigger, name, got, path, want)
			}
		}
	}
}

// objectKeys reads the first object the description of an event writes, as
// {version: "2.0", headers, requestContext: {http: {method, path}}}: the
// keys of each object in it, sorted, by its path, "" for the outer one.
func objectKeys(t *testing.T, text string) map[string][]string {
	t.Helper()
	start := strings.Index(text, "{")
	if start < 0 {
		t.Fatalf("no object in %q", text)
	}
	out := map[string][]string{}
	var path []string // the keys that lead to the object being read
	var last string   // the last key read
	expectKey := false
	for i := start; i < len(text); i++ {
		switch c := text[i]; {
		case c == '{':
			if i != start {
				path = append(path, last)
			}
			expectKey = true
		case c == '}':
			if len(path) == 0 {
				for k := range out {
					sort.Strings(out[k])
				}
				return out
			}
			path = path[:len(path)-1]
		case c == ',':
			expectKey = true
		case c == '"':
			end := strings.IndexByte(text[i+1:], '"')
			if end < 0 {
				t.Fatalf("an open string in %q", text)
			}
			i += end + 1
		case isWord(c):
			end := i
			for end < len(text) && isWord(text[end]) {
				end++
			}
			if expectKey {
				last = text[i:end]
				key := strings.Join(path, ".")
				out[key] = append(out[key], last)
				expectKey = false
			}
			i = end - 1
		}
	}
	t.Fatalf("an open object in %q", text)
	return nil
}

func isWord(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

func TestObjectKeys(t *testing.T) {
	got := objectKeys(t, `The request: {version: "2.0", routeKey: "$default", rawPath, requestContext: {http: {method, path}}, body, isBase64Encoded: true}. Not {this}.`)
	want := map[string][]string{
		"":                    {"body", "isBase64Encoded", "rawPath", "requestContext", "routeKey", "version"},
		"requestContext":      {"http"},
		"requestContext.http": {"method", "path"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for k, v := range want {
		if !slices.Equal(got[k], v) {
			t.Errorf("%q: got %v, want %v", k, got[k], v)
		}
	}
}
