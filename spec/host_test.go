package spec

import (
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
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

// section returns the object at the path of keys in the contract.
func section(t *testing.T, doc map[string]any, keys ...string) map[string]any {
	t.Helper()
	at := doc
	for _, k := range keys {
		next, ok := at[k].(map[string]any)
		if !ok {
			t.Fatalf("the contract has no object %s", strings.Join(keys, "."))
		}
		at = next
	}
	return at
}

// The error of an invocation in the contract has the fields of
// domain.InvocationError and of api.InvocationError, and a failure the
// function chose has those of runtime.FunctionError.
func TestTheErrorsAreTheTypesOfTheCode(t *testing.T) {
	_, doc := loadHostContract(t)
	inSchema := schemaPaths(section(t, doc, "errors", "invocation"), "")
	slices.Sort(inSchema)
	for _, typ := range []reflect.Type{reflect.TypeFor[domain.InvocationError](), reflect.TypeFor[api.InvocationError]()} {
		inGo := jsonPaths(typ, "")
		slices.Sort(inGo)
		if !slices.Equal(inGo, inSchema) {
			t.Errorf("the fields differ:\n %v: %v\n contract: %v", typ, inGo, inSchema)
		}
	}
	inGo := jsonPaths(reflect.TypeFor[runtime.FunctionError](), "")
	chosen := schemaPaths(section(t, doc, "errors", "functionError", "schema"), "")
	slices.Sort(inGo)
	slices.Sort(chosen)
	if !slices.Equal(inGo, chosen) {
		t.Errorf("the fields differ:\n runtime.FunctionError: %v\n contract: %v", inGo, chosen)
	}
}

// The schema of a failure the function chose accepts the codes that
// domain.ValidateFunctionErrorCode accepts, and refuses the others.
func TestTheCodeOfAFunctionErrorIsTheValidators(t *testing.T) {
	_, doc := loadHostContract(t)
	schema := section(t, doc, "errors", "functionError", "schema")
	for _, code := range []string{"CARD_DECLINED", "payment.declined", "E-42", "a", strings.Repeat("A", 64), strings.Repeat("A", 65), "", "_X", "9LIVES", "with space", "CS_RUNTIME_TIMEOUT", "cs_mine", "Cs_x", "CSV_ROW"} {
		schemaOK := len(validate(schema, map[string]any{"code": code, "message": "m"}, "$")) == 0
		if valid := domain.ValidateFunctionErrorCode(code) == nil; schemaOK != valid {
			t.Errorf("%q: the schema accepts it: %t; the validator: %t", code, schemaOK, valid)
		}
	}
}

// errorTypeConstant matches a constant of an error type in the runtime.
var errorTypeConstant = regexp.MustCompile(`\bErrorType\w+\s*=\s*"(\w+)"`)

// The types of failure in the contract are the error types of the runtimes:
// every ErrorType constant of package runtime, and nothing that no runtime
// reports.
func TestTheErrorTypesAreTheRuntimes(t *testing.T) {
	_, doc := loadHostContract(t)
	types := section(t, doc, "errors", "types")
	var source strings.Builder
	err := filepath.WalkDir("../internal/runtime", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		raw, err := os.ReadFile(path) //nolint:gosec // G304: a file of the repository, found by the walk
		source.Write(raw)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range errorTypeConstant.FindAllStringSubmatch(source.String(), -1) {
		if _, ok := types[m[1]]; !ok {
			t.Errorf("the runtime reports the error type %s, which the contract does not list", m[1])
		}
	}
	for name := range types {
		if !strings.Contains(source.String(), `"`+name+`"`) {
			t.Errorf("the contract lists the error type %s, which no runtime reports", name)
		}
	}
}
