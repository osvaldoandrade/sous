package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api/openapi"
)

// notClientOperations are the operations of the API that are not part of
// the client API, which sdk/README.md lists: no SDK has a method for them,
// and cs has no command.
func notClientOperations() []string {
	return []string{"getMetrics", "getOpenAPIJSON", "getOpenAPIYAML"}
}

// operationIDs returns the operationId of every operation of the OpenAPI
// document.
func operationIDs(t *testing.T) []string {
	t.Helper()
	var doc struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(openapi.JSON(), &doc); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, item := range doc.Paths {
		for _, raw := range item {
			var op struct {
				OperationID string `json:"operationId"`
			}
			if json.Unmarshal(raw, &op) == nil && op.OperationID != "" {
				ids = append(ids, op.OperationID)
			}
		}
	}
	sort.Strings(ids)
	return ids
}

// Every operation of the client API has a command of cs, and every command
// names operations that exist. With the coverage test of the SDK, this keeps
// the API, the SDK and the CLI in step.
func TestEveryOperationHasACommand(t *testing.T) {
	ids := operationIDs(t)
	if len(ids) < 50 {
		t.Fatalf("found only %d operations", len(ids))
	}
	excluded := map[string]bool{}
	for _, id := range notClientOperations() {
		excluded[id] = true
	}
	commands := Operations(newHarness(t).app(nil, nil).Command())
	known := map[string]bool{}
	for _, id := range ids {
		known[id] = true
		switch {
		case excluded[id] && len(commands[id]) > 0:
			t.Errorf("%s is not part of the client API, and %v calls it", id, commands[id])
		case !excluded[id] && len(commands[id]) == 0:
			t.Errorf("no command calls %s", id)
		}
	}
	for id, paths := range commands {
		if !known[id] {
			t.Errorf("%v call %s, which the OpenAPI document does not have", paths, id)
		}
	}
	for _, id := range notClientOperations() {
		if !known[id] {
			t.Errorf("the excluded operation %s is not in the OpenAPI document", id)
		}
	}
}

// The operations left out are those that sdk/README.md lists as not part of
// the client API.
func TestTheExcludedOperationsAreThoseOfTheSDKDesign(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "sdk", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, after, ok := strings.Cut(string(raw), "operations have no method")
	if !ok {
		t.Fatal("sdk/README.md does not list the operations that have no method")
	}
	section, _, _ := strings.Cut(after, "\n## ")
	for _, id := range notClientOperations() {
		if !strings.Contains(section, "`"+id+"`") {
			t.Errorf("sdk/README.md does not exclude %s", id)
		}
	}
}
