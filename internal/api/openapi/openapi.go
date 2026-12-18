// Package openapi serves the OpenAPI document of the HTTP API of the control
// plane and the gateway. The document is written by hand in openapi.yaml, and
// tests here and in the roles keep it in step with the routers and the Go
// types it describes.
package openapi

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"gopkg.in/yaml.v3"
)

// The paths at which Handler serves the document.
const (
	JSONPath = "/v1/openapi.json"
	YAMLPath = "/v1/openapi.yaml"
)

//go:embed openapi.yaml
var document []byte

// converted is the document in JSON. It is made on first use, so a process
// that never serves it does not pay for it.
var converted = sync.OnceValues(func() ([]byte, error) { return toJSON(document) })

// YAML returns the document as written.
func YAML() []byte { return bytes.Clone(document) }

// JSON returns the document in JSON, with the keys in the order of the YAML.
func JSON() ([]byte, error) {
	b, err := converted()
	return bytes.Clone(b), err
}

// Handler serves the document as JSON at GET /v1/openapi.json and as YAML at
// GET /v1/openapi.yaml. The document is public: it holds nothing that the
// routes do not already tell any caller.
func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+JSONPath, func(w http.ResponseWriter, r *http.Request) {
		body, err := converted()
		if err != nil {
			// The tests convert the same embedded bytes, so this means a
			// build whose tests were not run.
			http.Error(w, "the OpenAPI document cannot be converted to JSON: "+err.Error(), http.StatusInternalServerError)
			return
		}
		write(w, "application/json", body)
	})
	mux.HandleFunc("GET "+YAMLPath, func(w http.ResponseWriter, r *http.Request) {
		write(w, "application/yaml", document)
	})
	return mux
}

func write(w http.ResponseWriter, contentType string, body []byte) {
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// toJSON converts YAML to indented JSON. It walks the YAML nodes rather than
// decoding into maps, which keeps the order of the keys and reads keys such as
// 200 as the strings OpenAPI means them to be.
func toJSON(src []byte) ([]byte, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(src, &root); err != nil {
		return nil, err
	}
	var compact bytes.Buffer
	if err := writeNode(&compact, &root); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := json.Indent(&out, compact.Bytes(), "", "  "); err != nil {
		return nil, err
	}
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func writeNode(buf *bytes.Buffer, n *yaml.Node) error {
	switch n.Kind {
	case yaml.DocumentNode:
		if len(n.Content) != 1 {
			return fmt.Errorf("line %d: expected one document", n.Line)
		}
		return writeNode(buf, n.Content[0])
	case yaml.AliasNode:
		return writeNode(buf, n.Alias)
	case yaml.MappingNode:
		buf.WriteByte('{')
		for i := 0; i+1 < len(n.Content); i += 2 {
			key, value := n.Content[i], n.Content[i+1]
			// A merge key would come out as a literal "<<" member.
			if key.Kind != yaml.ScalarNode || key.Tag == "!!merge" {
				return fmt.Errorf("line %d: keys must be plain scalars", key.Line)
			}
			if i > 0 {
				buf.WriteByte(',')
			}
			name, _ := json.Marshal(key.Value)
			buf.Write(name)
			buf.WriteByte(':')
			if err := writeNode(buf, value); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	case yaml.SequenceNode:
		buf.WriteByte('[')
		for i, item := range n.Content {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeNode(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case yaml.ScalarNode:
		var v any
		if err := n.Decode(&v); err != nil {
			return fmt.Errorf("line %d: %w", n.Line, err)
		}
		b, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("line %d: %w", n.Line, err)
		}
		buf.Write(b)
	default:
		return fmt.Errorf("line %d: unexpected YAML node", n.Line)
	}
	return nil
}
