// Package types holds the type declarations of what the runtimes give a
// function: cs.d.ts for cs-js and cs_python.pyi for cs-python. `cs fn init`
// writes them next to a new function, and the tests of this package hold
// them to the runtimes.
package types

import _ "embed"

// JavaScript is cs.d.ts.
//
//go:embed cs.d.ts
var JavaScript []byte

// Python is cs_python.pyi.
//
//go:embed cs_python.pyi
var Python []byte
