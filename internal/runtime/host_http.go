package runtime

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/url"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// FetchRequest is a request of http.fetch: its URL and options. A missing
// method is GET.
type FetchRequest struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
	// IsBase64Encoded says Body is base64, to be decoded before it is
	// sent.
	IsBase64Encoded bool `json:"isBase64Encoded,omitempty"`
	// TimeoutMS shortens the timeout of the manifest for this request.
	// Zero asks for nothing.
	TimeoutMS int `json:"timeoutMs,omitempty"`
}

// FetchResponse is what http.fetch answers: the status, the headers by
// their names in lower case, and the body, always in base64.
type FetchResponse struct {
	Status          int               `json:"status"`
	Headers         map[string]string `json:"headers"`
	Body            string            `json:"body"`
	IsBase64Encoded bool              `json:"isBase64Encoded"`
}

// Value is r as a function in a runtime of values gets it.
func (r FetchResponse) Value() map[string]any {
	return map[string]any{"status": r.Status, "headers": r.Headers, "body": r.Body, "isBase64Encoded": r.IsBase64Encoded}
}

// Fetch makes the request req of the function and returns the response.
//
// The host is checked before anything is sent, and again at every redirect:
// the tenant's egress policy on ctx, the manifest's http.allowHosts and the
// block of private addresses (see HostCheck); the connection is checked once
// more when it is dialed. Only http and https are allowed. The request takes
// at most the timeout of the manifest, less when req asks for less, and
// never outlives ctx. A request that cannot be completed fails with
// CS_HTTP_FETCH_FAILED.
func (h *Host) Fetch(ctx context.Context, req FetchRequest) (FetchResponse, error) {
	u, err := url.Parse(req.URL)
	if err != nil {
		return FetchResponse{}, cserrors.Wrap(cserrors.CSValidationFailed, "the url of the request cannot be read", err)
	}
	checkHost := HostCheck(ctx, h.caps.HTTP.AllowHosts, h.services.DenyPrivate)
	if err := checkHost(u.Hostname()); err != nil {
		return FetchResponse{}, fetchFailure(err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return FetchResponse{}, cserrors.New(cserrors.CSRuntimeCapDenied, "http scheme not allowed")
	}
	method := strings.ToUpper(req.Method)
	if method == "" {
		method = http.MethodGet
	}
	body := req.Body
	if req.IsBase64Encoded {
		decoded, err := base64.StdEncoding.DecodeString(body)
		if err != nil {
			return FetchResponse{}, cserrors.Wrap(cserrors.CSValidationFailed, "the body of the request is not base64", err)
		}
		body = string(decoded)
	}
	reqCtx, cancel := context.WithTimeout(ctx, FetchTimeout(h.caps.HTTP.TimeoutMS, req.TimeoutMS))
	defer cancel()
	httpReq, err := http.NewRequestWithContext(reqCtx, method, req.URL, strings.NewReader(body))
	if err != nil {
		return FetchResponse{}, cserrors.Wrap(cserrors.CSValidationFailed, "the request cannot be made", err)
	}
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	// X-CS-Parent-Activation lets the installation's gateway link the
	// activation a call starts to this one. It goes to the gateway's hosts
	// only (cs_invoker_pool.parent_activation_hosts, stamped on ctx with the
	// activation by the invoker), redirects included, and never to another
	// host, whoever set it. See wiki/Operators-Observability.md.
	observability.InjectParentHeader(ctx, httpReq)
	resp, err := FetchClient(h.services.HTTP, checkHost).Do(httpReq)
	if err != nil {
		return FetchResponse{}, fetchFailure(err)
	}
	defer func() { _ = resp.Body.Close() }()
	return ReadFetchResponse(resp)
}

// fetchFailure is the error of a request that failed with err. A refusal of
// the platform keeps its code, also when it comes from a redirect; an
// address refused at dial time is a capability denial, as one refused
// before; anything else could not be completed.
func fetchFailure(err error) error {
	var coded *cserrors.CSError
	switch {
	case errors.As(err, &coded):
		return err
	case errors.Is(err, egress.ErrBlockedAddress):
		return cserrors.Wrap(cserrors.CSRuntimeCapDenied, "private ip denied", err)
	default:
		return cserrors.Wrap(cserrors.CSHTTPFetchFailed, "the request could not be completed", err)
	}
}
