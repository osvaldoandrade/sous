package output

import (
	"encoding/json"
	"io"

	"gopkg.in/yaml.v3"
)

// writeYAML prints v as YAML with the names and the order of the fields of
// its JSON: v goes through encoding/json, so the YAML of a value of the API
// reads like its JSON.
func writeYAML(w io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	// JSON is YAML: decoded into a node, it keeps the order of its fields.
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return err
	}
	blockStyle(&doc)
	enc := yaml.NewEncoder(w)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return err
	}
	return enc.Close()
}

// blockStyle drops the flow style and the quotes JSON brought to n and the
// nodes below it. The tag of each scalar stays, so a string such as "true"
// or "10" stays a string, quoted.
func blockStyle(n *yaml.Node) {
	n.Style = 0
	for _, c := range n.Content {
		blockStyle(c)
	}
}
