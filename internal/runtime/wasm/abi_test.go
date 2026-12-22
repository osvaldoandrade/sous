package wasm

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/tetratelabs/wazero"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// cs_last_error says of each code a host call fails with what the contract
// says of it: whether making the call again may succeed.
func TestTheLastErrorSaysWhatTheContractSaysOfRetrying(t *testing.T) {
	raw, err := os.ReadFile("../../../spec/cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Errors struct {
			HostCalls struct {
				Codes map[cserrors.Code]struct {
					Retryable bool `json:"retryable"`
				} `json:"codes"`
			} `json:"hostCalls"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	codes := contract.Errors.HostCalls.Codes
	if len(codes) == 0 {
		t.Fatal("the contract lists no codes of host calls")
	}
	for code, about := range codes {
		if got := retryable(code); got != about.Retryable {
			t.Errorf("%s: retryable %t, the contract says %t", code, got, about.Retryable)
		}
	}
	for _, code := range []cserrors.Code{cserrors.CSInternal, cserrors.CSRuntimeException, ""} {
		if retryable(code) {
			t.Errorf("%q, which the contract does not list, is retryable", code)
		}
	}
}

// The host module exports the imports a module may have, and no other.
func TestTheHostModuleExportsTheImports(t *testing.T) {
	ctx := t.Context()
	runtime := wazero.NewRuntime(ctx)
	defer func() { _ = runtime.Close(ctx) }()
	if err := registerHostModule(ctx, runtime, &hostBridge{}); err != nil {
		t.Fatal(err)
	}
	var exported []string
	for name := range runtime.Module(hostName).ExportedFunctionDefinitions() {
		exported = append(exported, name)
	}
	slices.Sort(exported)
	if imports := slices.Sorted(slices.Values(Imports())); !slices.Equal(exported, imports) {
		t.Errorf("the host module exports %v, Imports are %v", exported, imports)
	}
}
