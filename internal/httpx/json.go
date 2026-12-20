package httpx

import (
	"encoding/json"
	"io"
	"net/http"
)

// ReadJSON decodes the JSON body of r into dst. It reads at most 32 MiB and
// refuses fields dst does not have.
func ReadJSON(r *http.Request, dst any) error {
	defer func() { _ = r.Body.Close() }()
	dec := json.NewDecoder(io.LimitReader(r.Body, 32<<20))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

// WriteJSON answers a request with status and payload as JSON.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
