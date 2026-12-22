package spec

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// hostContract is spec/cs.host.v1.json, as far as the tests read it.
type hostContract struct {
	ID       string                     `json:"$id"`
	Runtimes map[string]json.RawMessage `json:"runtimes"`
	Response struct {
		Schema map[string]any `json:"schema"`
		Limits struct {
			MaxResultBytes int `json:"maxResultBytes"`
		} `json:"limits"`
		Examples []struct {
			Name     string          `json:"name"`
			Value    json.RawMessage `json:"value"`
			Response json.RawMessage `json:"response"`
			Error    string          `json:"error"`
		} `json:"examples"`
	} `json:"response"`
}

func loadHostContract(t *testing.T) (hostContract, map[string]any) {
	t.Helper()
	raw, err := os.ReadFile("cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract hostContract
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatalf("the host contract is not JSON: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return contract, doc
}

// The contract names a version of each runtime the manifest accepts, and
// no other.
func TestTheHostContractVersionsEveryRuntime(t *testing.T) {
	contract, _ := loadHostContract(t)
	if contract.ID != "cs.host.v1" {
		t.Errorf("$id is %q", contract.ID)
	}
	var want []string
	for _, name := range []string{domain.RuntimeCSJS, domain.RuntimeCSPython, domain.RuntimeCSWASM} {
		want = append(want, name+"@1")
	}
	if got := slices.Sorted(maps.Keys(contract.Runtimes)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
		t.Errorf("the contract versions %v, the runtimes are %v", got, want)
	}
}

// Each example of the response rule makes, by runtime.ResponseOf, the
// response or the error type the contract says, and every response the
// contract shows passes its own schema of a response.
func TestTheResponseRuleIsResponseOf(t *testing.T) {
	contract, _ := loadHostContract(t)
	schema := contract.Response.Schema
	for _, ex := range contract.Response.Examples {
		value := []byte("")
		if ex.Value != nil {
			value = ex.Value
		}
		res, err := runtime.ResponseOfJSON(value)
		if ex.Error != "" {
			var failure *runtime.Error
			if !errors.As(err, &failure) || failure.Type != ex.Error {
				t.Errorf("%s: got %+v, %v; want the error %s", ex.Name, res, err, ex.Error)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", ex.Name, err)
			continue
		}
		var want domain.FunctionResponse
		if err := json.Unmarshal(ex.Response, &want); err != nil {
			t.Fatalf("%s: %v", ex.Name, err)
		}
		if res.StatusCode != want.StatusCode || res.Body != want.Body || res.IsBase64Encoded != want.IsBase64Encoded || !maps.Equal(res.Headers, want.Headers) {
			t.Errorf("%s: got %+v, want %+v", ex.Name, *res, want)
		}
		var doc any
		_ = json.Unmarshal(ex.Response, &doc)
		if problems := validate(schema, doc, "$"); len(problems) > 0 {
			t.Errorf("%s: the response does not pass the schema of a response: %v", ex.Name, problems)
		}
	}
}

// The schema of a response has the fields of domain.FunctionResponse, and
// its limit is the default of the runtimes.
func TestTheResponseSchemaIsTheFunctionResponse(t *testing.T) {
	contract, _ := loadHostContract(t)
	inGo := jsonPaths(reflect.TypeFor[domain.FunctionResponse](), "")
	inSchema := schemaPaths(contract.Response.Schema, "")
	slices.Sort(inGo)
	slices.Sort(inSchema)
	if !slices.Equal(inGo, inSchema) {
		t.Errorf("the fields differ:\n domain.FunctionResponse: %v\n schema:                  %v", inGo, inSchema)
	}
	if contract.Response.Limits.MaxResultBytes != runtime.DefaultMaxResultBytes {
		t.Errorf("maxResultBytes is %d, the runtimes cut at %d", contract.Response.Limits.MaxResultBytes, runtime.DefaultMaxResultBytes)
	}
}

// The reference page of the wiki transcribes the contract verbatim.
func TestTheWikiTranscribesTheHostContract(t *testing.T) {
	contract, err := os.ReadFile("cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile("../wiki/Reference-Host-Contract.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(page), "```json\n"+string(contract)+"```\n") {
		t.Error("wiki/Reference-Host-Contract.md does not transcribe spec/cs.host.v1.json as it is")
	}
}
