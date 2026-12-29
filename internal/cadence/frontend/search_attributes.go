package frontend

import (
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// searchAttributes are search attributes on the wire, each value as the JSON
// it is; nothing when there are none, and Cadence then gives the run none.
func searchAttributes(fields map[string]json.RawMessage) *apiv1.SearchAttributes {
	if len(fields) == 0 {
		return nil
	}
	attrs := &apiv1.SearchAttributes{IndexedFields: make(map[string]*apiv1.Payload, len(fields))}
	for name, value := range fields {
		attrs.IndexedFields[name] = &apiv1.Payload{Data: value}
	}
	return attrs
}

// searchAttributesOf are the search attributes of an event, by name, each
// value the bytes Cadence keeps; nil when the event has none.
func searchAttributesOf(attrs *apiv1.SearchAttributes) map[string]json.RawMessage {
	indexed := attrs.GetIndexedFields()
	if len(indexed) == 0 {
		return nil
	}
	fields := make(map[string]json.RawMessage, len(indexed))
	for name, value := range indexed {
		fields[name] = value.GetData()
	}
	return fields
}
