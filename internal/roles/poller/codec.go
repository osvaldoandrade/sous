package poller

import (
	"encoding/base64"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// encodeActivityPayload encodes a FunctionResponse using the codec named
// by the binding. The RawBytesCodec branch needs special handling: it
// expects raw bytes, not a FunctionResponse — so when the binding selected
// raw the poller treats res.Body as the wire payload, base64-decoding it
// if the function marked it as such. Empty codec names resolve to
// JSONCodec via LookupCodec, preserving the pre-E8.02 behaviour.
func encodeActivityPayload(codecName string, res *domain.FunctionResponse) ([]byte, error) {
	c := cadence.LookupCodec(codecName)
	if _, isRaw := c.(cadence.RawBytesCodec); isRaw {
		if res == nil {
			return nil, nil
		}
		if res.IsBase64Encoded {
			return base64.StdEncoding.DecodeString(res.Body)
		}
		return []byte(res.Body), nil
	}
	return c.Encode(res)
}

// buildEventInput shapes the per-binding `event.input` payload of the
// invocation of an activity. For the default JSON path the input keeps the
// historical `{"raw_base64": "..."}` envelope so cs-js consumers stay on
// their existing string contract. For binary codecs the same envelope
// shape is used (still base64 — the wire was always base64), but a
// `codec` hint is attached so the runtime can route the decoder
// correctly. Unknown codec names defensively fall back to "json" so a
// binding that slipped past validation still produces a parseable event.
func buildEventInput(input []byte, codecName string) map[string]any {
	resolved := codecName
	if resolved == "" || !cadence.IsCodecRegistered(resolved) {
		resolved = "json"
	}
	return map[string]any{
		"raw_base64":   base64.StdEncoding.EncodeToString(input),
		"codec":        resolved,
		"content_type": cadence.LookupCodec(resolved).ContentType(),
	}
}
