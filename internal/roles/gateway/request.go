package gateway

import (
	"errors"
	"io"
	"net/http"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// readRequest reads the body of a request within the configured limits of
// the query, the headers and the body.
func (s *server) readRequest(r *http.Request) ([]byte, error) {
	limits := s.cfg.CSHTTPGateway.Limits
	if len(r.URL.RawQuery) > applyDefaultLimit(limits.MaxQueryBytes, 16*1024) {
		return nil, cserrors.New(cserrors.CSValidationFailed, "query string too large")
	}
	if estimateHeaderBytes(r.Header) > applyDefaultLimit(limits.MaxHeaderBytes, 64*1024) {
		return nil, cserrors.New(cserrors.CSValidationFailed, "headers too large")
	}
	body, err := readBoundedBody(r, int64(limits.MaxBodyBytes))
	if errors.Is(err, errBodyTooLarge) {
		return nil, cserrors.New(cserrors.CSBodyTooLarge, "request body too large")
	}
	if err != nil {
		return nil, cserrors.New(cserrors.CSValidationFailed, err.Error())
	}
	return body, nil
}

// flattenHeaders turns the request headers into the function's event. The
// Authorization header stays behind: it is the caller's credential for Sous,
// and with it the function's author could act as the caller. It would also
// travel to the invoker with the invocation. The function gets the verified
// caller in ctx.principal.
func flattenHeaders(header http.Header) map[string]string {
	out := make(map[string]string, len(header))
	for k, values := range header {
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		if len(values) > 0 {
			out[strings.ToLower(k)] = strings.Join(values, ",")
		}
	}
	return out
}

// errBodyTooLarge is returned by readBoundedBody when the incoming request body
// exceeds the configured max. Callers map it to CS_BODY_TOO_LARGE / HTTP 413.
var errBodyTooLarge = errors.New("request body too large")

func readBoundedBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 6 * 1024 * 1024
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, errBodyTooLarge
	}
	return body, nil
}

func applyDefaultLimit(v, defaultValue int) int {
	if v <= 0 {
		return defaultValue
	}
	return v
}

func estimateHeaderBytes(header http.Header) int {
	size := 0
	for key, values := range header {
		size += len(key) + 2
		for idx, value := range values {
			size += len(value)
			if idx < len(values)-1 {
				size++
			}
		}
		size += 2
	}
	return size
}
