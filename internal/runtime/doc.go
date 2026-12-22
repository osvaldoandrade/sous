// Package runtime runs the code of functions.
//
// Runner is the cs-js runtime: it runs a bundle's function.js in a goja
// isolate, with the cs.* surface the manifest grants it (cs.log, cs.kv,
// cs.codeq, cs.http, cs.env and cs.cadence), CsError, the class a function
// fails with a code of its own with, and the helpers of base64 and UTF-8 of
// the Web and ECMAScript that goja lacks. A manifest that names another
// runtime goes to the Executor that the Runner's Registry holds for it, such
// as those of the wasm and python packages. No runtime registers itself: the
// composition root of a program builds the Registry from a Wiring (see
// Assembler) and hands it to the Runner with New.
//
// What every runtime shares lives here as well, by the host contract of
// spec/cs.host.v1.json: the host of an invocation, whose methods are the
// host calls every runtime adapts (Host), the ctx a function is given
// (ContextDoc), how what it answers becomes its response (ResponseOf), how a
// failure is classified (Classify, FunctionError), how an outcome is cut to
// its limits (CapResult, SetResult, SetFailure), the limits of an
// invocation, and the checks of its outbound requests.
package runtime
