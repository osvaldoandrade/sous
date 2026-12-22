package conformance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
)

// Load reads a suite from scenarios.json. A member the format does not have
// is an error.
func Load(path string) (Suite, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the runner names the suite it runs
	if err != nil {
		return Suite{}, err
	}
	var s Suite
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return Suite{}, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}
