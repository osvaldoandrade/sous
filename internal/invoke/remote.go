package invoke

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/observability"
)

const (
	// Path is where an invoker takes invocations from the other processes of
	// its installation.
	Path = "/internal/v1/invoke"
	// maxRequestBytes bounds an invocation on the wire: the largest body the
	// gateway accepts, encoded, with room for the rest of the request.
	maxRequestBytes = 32 << 20
	maxAnswerBytes  = 8 << 20
	// deadlineGrace is how long after the function's deadline the caller
	// still waits for the invoker to answer. The invoker stops the function
	// at its deadline and then records the outcome, which may take up to
	// 10 seconds, before it answers.
	deadlineGrace = 15 * time.Second
)

// Remote runs invocations on an invoker in another process. It is what the
// roles with a caller waiting use when their process has no invoker.
type Remote struct {
	// URL is the base URL of the invoker, or of what balances several.
	URL    string
	Client *http.Client
	// Token returns the credential that shows this process belongs to the
	// installation.
	Token func(ctx context.Context) (string, error)
	// Tracing carries the trace context of the invocation to the invoker.
	// Nil carries none.
	Tracing *observability.Tracing
}

// Invoke sends the invocation and returns the invoker's answer. When ctx
// ends the request is abandoned, and the invoker interrupts the function.
func (r *Remote) Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
	var result domain.InvocationResult
	body, err := json.Marshal(req)
	if err != nil {
		return result, cserrors.Wrap(cserrors.CSValidationFailed, "encode the invocation", err)
	}
	token, err := r.Token(ctx)
	if err != nil {
		return result, err
	}
	if req.DeadlineMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(req.DeadlineMS).Add(deadlineGrace))
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(r.URL, "/")+Path, bytes.NewReader(body)) //nolint:gosec // G704: the address comes from the operator's configuration, not from a request
	if err != nil {
		return result, cserrors.Wrap(cserrors.CSInvokerUnavailable, "the address of the invoker is not valid", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpReq.Header.Set("Content-Type", "application/json")
	r.Tracing.InjectHTTP(ctx, httpReq.Header)
	resp, err := r.Client.Do(httpReq) //nolint:gosec // G704: the address comes from the operator's configuration, not from a request
	if err != nil {
		return result, cserrors.Wrap(cserrors.CSInvokerUnavailable, "the invoker did not answer", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	if err != nil {
		return result, cserrors.Wrap(cserrors.CSInvokerUnavailable, "the answer of the invoker was cut short", err)
	}
	if resp.StatusCode != http.StatusOK {
		return result, refusal(resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return result, cserrors.Wrap(cserrors.CSInvokerUnavailable, "the answer of the invoker is not a result", err)
	}
	return result, nil
}

// refusal turns the invoker's error answer back into the error it stands
// for, so that the caller answers as if the invoker were in its process.
func refusal(status int, raw []byte) error {
	var envelope httpx.ErrorEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Error.Code == "" {
		return cserrors.New(cserrors.CSInvokerUnavailable, "the invoker answered "+http.StatusText(status))
	}
	// A credential the invoker refuses is a fault of the installation, not of
	// whoever called this process.
	if strings.HasPrefix(string(envelope.Error.Code), "CS_AUTHN_") || strings.HasPrefix(string(envelope.Error.Code), "CS_AUTHZ_") {
		return cserrors.New(cserrors.CSInvokerUnavailable, "the invoker refused this process: "+envelope.Error.Message)
	}
	return cserrors.New(envelope.Error.Code, envelope.Error.Message)
}

// Handler serves Path: it runs the invocations that other processes of the
// installation send. verify decides whether a bearer token shows that its
// sender is one of them.
func Handler(inv Invoker, verify func(ctx context.Context, bearer string) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || strings.TrimSpace(bearer) == "" {
			httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnMissingToken, "missing bearer token"), "")
			return
		}
		if err := verify(r.Context(), strings.TrimSpace(bearer)); err != nil {
			httpx.WriteHTTP(w, err, "")
			return
		}
		var req domain.InvocationRequest
		body := http.MaxBytesReader(w, r.Body, maxRequestBytes)
		if err := json.NewDecoder(body).Decode(&req); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				httpx.WriteHTTP(w, cserrors.New(cserrors.CSBodyTooLarge, "the invocation is too large"), "")
				return
			}
			httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "the invocation is not valid JSON", err), "")
			return
		}
		result, err := inv.Invoke(r.Context(), req)
		if err != nil {
			httpx.WriteHTTP(w, err, req.RequestID)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, result)
	})
}
