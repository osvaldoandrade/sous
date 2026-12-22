package wasm

import (
	"encoding/json"
	"errors"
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
	for _, code := range []cserrors.Code{cserrors.CSRuntimeException, ""} {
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

// The code cs_last_error gives a failure is the one it carries, which the
// host gives the failure of a service; an error nothing gave a code to is
// CS_INTERNAL, as in cs-js.
func TestTheLastErrorHasTheCodeTheFailureCarries(t *testing.T) {
	for _, tc := range []struct {
		err       error
		code      cserrors.Code
		retryable bool
	}{
		{cserrors.Wrap(cserrors.CSStorageReadFailed, "cs.kv.get", errors.New("the driver broke")), cserrors.CSStorageReadFailed, true},
		{cserrors.New(cserrors.CSRuntimeCapDenied, "kv op not allowed"), cserrors.CSRuntimeCapDenied, false},
		{untaken(errors.New("wasm: cs_alloc returned null pointer")), cserrors.CSValidationFailed, false},
		{errors.New("nobody coded this"), cserrors.CSInternal, true},
	} {
		if f := failureOf(tc.err); f.Code != tc.code || f.Retryable != tc.retryable {
			t.Errorf("%v: %+v, want %s, retryable %t", tc.err, f, tc.code, tc.retryable)
		}
	}
}
