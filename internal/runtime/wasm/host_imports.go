package wasm

import (
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// The imports that return a status and answer bytes through a buffer
// descriptor, beside the imports of the first version of the ABI, which a
// module built against it keeps.
const (
	exportKVGet2     = "cs_kv_get2"
	exportHTTPFetch2 = "cs_http_fetch2"
	exportLastError  = "cs_last_error"
	exportEnvGet     = "cs_env_get"
	exportEnvList    = "cs_env_list"
)

// statusImports are the names of the imports exportStatusImports installs.
func statusImports() []string {
	return []string{exportKVGet2, exportHTTPFetch2, exportLastError, exportEnvGet, exportEnvList}
}

// exportStatusImports installs in builder the imports of statusImports,
// served by bridge.
func exportStatusImports(builder wazero.HostModuleBuilder, bridge *hostBridge) {
	i32 := api.ValueTypeI32

	builder.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(bridge.kvGet2), []api.ValueType{i32, i32, i32}, []api.ValueType{i32}).
		WithParameterNames("key_ptr", "key_len", "out").
		WithResultNames("status").
		Export(exportKVGet2)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(bridge.httpFetch2), []api.ValueType{i32, i32, i32}, []api.ValueType{i32}).
		WithParameterNames("req_ptr", "req_len", "out").
		WithResultNames("status").
		Export(exportHTTPFetch2)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(bridge.lastError), []api.ValueType{i32}, []api.ValueType{i32}).
		WithParameterNames("out").
		WithResultNames("status").
		Export(exportLastError)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(bridge.envGet), []api.ValueType{i32, i32, i32}, []api.ValueType{i32}).
		WithParameterNames("name_ptr", "name_len", "out").
		WithResultNames("status").
		Export(exportEnvGet)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(bridge.envList), []api.ValueType{i32}, []api.ValueType{i32}).
		WithParameterNames("out").
		WithResultNames("status").
		Export(exportEnvList)
}
