// Package openapi serves the OpenAPI document of the v1 HTTP API of the
// control plane and the gateway, the contract that package api holds in Go.
//
// The document is written by hand in openapi.yaml. openapi.json is the same
// document in JSON, with the keys in the order of the YAML, so that this
// package needs nothing but the standard library to serve both. A test fails
// when the two differ; after a change to the YAML, write the JSON with
//
//	go test ./api/openapi -run TestTheJSONIsTheYAML -update
//
// Tests here and in the roles keep the document in step with the routers,
// the handlers and the types of package api.
package openapi

import (
	"bytes"
	_ "embed"
	"net/http"
)

// The paths at which Handler serves the document.
const (
	JSONPath = "/v1/openapi.json"
	YAMLPath = "/v1/openapi.yaml"
)

var (
	//go:embed openapi.yaml
	yamlDocument []byte
	//go:embed openapi.json
	jsonDocument []byte
)

// YAML returns the document as written.
func YAML() []byte { return bytes.Clone(yamlDocument) }

// JSON returns the document in JSON, with the keys in the order of the YAML.
func JSON() []byte { return bytes.Clone(jsonDocument) }

// Handler serves the document as JSON at GET /v1/openapi.json and as YAML at
// GET /v1/openapi.yaml. The document is public: it holds nothing that the
// routes do not already tell any caller.
func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+JSONPath, func(w http.ResponseWriter, _ *http.Request) {
		write(w, "application/json", jsonDocument)
	})
	mux.HandleFunc("GET "+YAMLPath, func(w http.ResponseWriter, _ *http.Request) {
		write(w, "application/yaml", yamlDocument)
	})
	return mux
}

func write(w http.ResponseWriter, contentType string, body []byte) {
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}
