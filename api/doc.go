// Package api is the v1 wire contract of the Sous HTTP API: the body of the
// request and of every answer of each route of the control plane and the
// gateway, the codes of the errors and the envelopes that carry them. The
// SDKs and the cs CLI are built on these types, and the OpenAPI document of
// package api/openapi describes the same contract; tests keep the two equal.
//
// The package depends on the standard library alone and holds no behaviour.
// The records of the server are its own: its HTTP adapters map them to these
// types and back.
//
// Within v1 a change is additive only. A type may gain an optional field, a
// route may gain an optional parameter, and a new route may bring new types.
// No field is renamed or removed, none changes its type or its JSON name, and
// none changes whether it is left out when empty. A change that breaks any
// of this belongs to v2.
package api
