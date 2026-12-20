// Package runtime runs the code of functions.
//
// Runner is the cs-js runtime: it runs a bundle's function.js in a goja
// isolate, with the cs.* surface the manifest grants it (cs.log, cs.kv,
// cs.codeq, cs.http, cs.env and cs.cadence). A manifest that names another
// runtime goes to the Executor registered for it in DefaultRegistry, such as
// those of the wasm and python packages.
//
// What every runtime shares lives here as well: the ctx a function is given
// (ContextDoc), how a failure is classified (Classify), how an outcome is
// cut to its limits (CapResult, SetResult, SetFailure), the limits of an
// invocation, and the checks of its outbound requests.
package runtime
