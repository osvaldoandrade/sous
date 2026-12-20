package invoke

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

const installationToken = "token-of-the-installation"

func onlyTheInstallation(_ context.Context, bearer string) error {
	if bearer != installationToken {
		return cserrors.New(cserrors.CSAuthnInvalidToken, "token signature is not valid")
	}
	return nil
}

// link is a Remote and the invoker it reaches, over real HTTP.
func link(t *testing.T, inv Invoker) *Remote {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(Path, Handler(inv, onlyTheInstallation))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return &Remote{URL: server.URL + "/", Client: server.Client(), Token: func(context.Context) (string, error) { return installationToken, nil }}
}

func request() domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: "act-1", RequestID: "req-1", Tenant: "acme-dev", Namespace: "default",
		Ref:        domain.Ref{Function: "pay", Alias: "prod", Version: 3},
		Trigger:    domain.Trigger{Type: "http", Source: map[string]any{"path": "/v1/web/x"}},
		Principal:  domain.Principal{Sub: "ana", Roles: []string{"payer"}},
		DeadlineMS: time.Now().Add(5 * time.Second).UnixMilli(),
		Event:      map[string]any{"body": "e30="},
	}
}

func code(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

// What the caller gets through a remote invoker is what it would get from
// one in its own process: the same invocation goes in, the same result or
// the same error comes out.
func TestARemoteInvokerAnswersLikeALocalOne(t *testing.T) {
	var got domain.InvocationRequest
	want := domain.InvocationResult{
		ActivationID: "act-1", RequestID: "req-1", Status: "success", DurationMS: 7,
		Result: &domain.FunctionResponse{StatusCode: 201, Headers: map[string]string{"x-a": "b"}, Body: "paid"},
	}
	remote := link(t, Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		got = req
		return want, nil
	}))
	sent := request()
	result, err := remote.Invoke(t.Context(), sent)
	if err != nil || result.Status != want.Status || result.DurationMS != 7 || result.Result.StatusCode != http.StatusCreated || result.Result.Body != "paid" || result.Result.Headers["x-a"] != "b" {
		t.Fatalf("Invoke = %+v, %v", result, err)
	}
	if got.ActivationID != sent.ActivationID || got.Tenant != sent.Tenant || got.Ref != sent.Ref || got.Trigger.Type != "http" ||
		got.Principal.Sub != "ana" || got.DeadlineMS != sent.DeadlineMS || got.Event.(map[string]any)["body"] != "e30=" || !got.CallerWaits() {
		t.Fatalf("the invoker received %+v", got)
	}

	// A function that failed is a result, not an error.
	failed := link(t, Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		return domain.InvocationResult{Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "boom"}}, nil
	}))
	if result, err := failed.Invoke(t.Context(), request()); err != nil || result.Status != "error" || result.Error.Message != "boom" {
		t.Fatalf("a failed function = %+v, %v", result, err)
	}
}

func TestARefusalKeepsItsCodeAcrossTheLink(t *testing.T) {
	for _, refusal := range []cserrors.Code{cserrors.CSConcurrencyLimit, cserrors.CSTenantInflightLim, cserrors.CSStorageUnavailable, cserrors.CSValidationFailed, cserrors.CSSecretNotFound} {
		remote := link(t, Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
			return domain.InvocationResult{}, cserrors.New(refusal, "why it was refused")
		}))
		_, err := remote.Invoke(t.Context(), request())
		if code(err) != refusal || !strings.Contains(err.Error(), "why it was refused") {
			t.Errorf("%s arrived as %v", refusal, err)
		}
	}
}

// Only processes of the installation may send invocations. A caller that is
// refused learns that its installation is set up wrongly, not that its own
// caller did something wrong.
func TestTheInvokerTakesInvocationsOnlyFromItsInstallation(t *testing.T) {
	ran := false
	remote := link(t, Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		ran = true
		return domain.InvocationResult{Status: "success"}, nil
	}))
	remote.Token = func(context.Context) (string, error) { return "token-of-somebody-else", nil }
	if _, err := remote.Invoke(t.Context(), request()); code(err) != cserrors.CSInvokerUnavailable || ran {
		t.Fatalf("Invoke with a foreign token = %v, ran %v", err, ran)
	}

	post := func(authorization, body string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, strings.TrimRight(remote.URL, "/")+Path, strings.NewReader(body))
		if authorization != "" {
			req.Header.Set("Authorization", authorization)
		}
		resp, err := remote.Client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}
	for name, authorization := range map[string]string{"no token": "", "another scheme": "Basic " + installationToken, "an empty token": "Bearer  ", "a foreign token": "Bearer nope"} {
		if status, body := post(authorization, `{}`); status != http.StatusUnauthorized || !strings.Contains(body, "CS_AUTHN_") || ran {
			t.Errorf("%s: %d %s, ran %v", name, status, body, ran)
		}
	}
	if status, body := post("Bearer "+installationToken, `{not json`); status != http.StatusBadRequest || !strings.Contains(body, "CS_VALIDATION_FAILED") || ran {
		t.Errorf("a body that is not JSON: %d %s", status, body)
	}
	resp, err := remote.Client.Get(strings.TrimRight(remote.URL, "/") + Path)
	if err != nil || resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET = %v, %v", resp, err)
	}
	resp.Body.Close()
}

// When the caller stops waiting, the invoker's side of the invocation ends
// too, which is what interrupts the function there.
func TestCancelingReachesTheInvoker(t *testing.T) {
	started, ended := make(chan struct{}), make(chan error, 1)
	remote := link(t, Func(func(ctx context.Context, _ domain.InvocationRequest) (domain.InvocationResult, error) {
		close(started)
		select {
		case <-ctx.Done():
			ended <- ctx.Err()
		case <-time.After(10 * time.Second):
			ended <- nil
		}
		return domain.InvocationResult{}, ctx.Err()
	}))
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()
	begun := time.Now()
	if _, err := remote.Invoke(ctx, request()); code(err) != cserrors.CSInvokerUnavailable || !errors.Is(err, context.Canceled) {
		t.Fatalf("Invoke after a cancellation = %v", err)
	}
	select {
	case err := <-ended:
		if err == nil || time.Since(begun) > 2*time.Second {
			t.Fatalf("the invoker's side ended with %v after %v", err, time.Since(begun))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the invoker's side went on after its caller canceled")
	}
}

// The caller does not wait for ever on an invoker that hangs: a little past
// the deadline of the invocation it gives up.
func TestTheCallerGivesUpALittleAfterTheDeadline(t *testing.T) {
	remote := link(t, Func(func(ctx context.Context, _ domain.InvocationRequest) (domain.InvocationResult, error) {
		<-ctx.Done()
		return domain.InvocationResult{}, ctx.Err()
	}))
	req := request()
	req.DeadlineMS = time.Now().Add(-deadlineGrace + 150*time.Millisecond).UnixMilli()
	begun := time.Now()
	_, err := remote.Invoke(t.Context(), req)
	if code(err) != cserrors.CSInvokerUnavailable || time.Since(begun) > 2*time.Second {
		t.Fatalf("Invoke past the deadline = %v after %v", err, time.Since(begun))
	}
}

func TestAnInvokerOutOfReachIsUnavailable(t *testing.T) {
	remote := &Remote{URL: "http://127.0.0.1:1", Client: http.DefaultClient, Token: func(context.Context) (string, error) { return installationToken, nil }}
	if _, err := remote.Invoke(t.Context(), request()); code(err) != cserrors.CSInvokerUnavailable || httpx.StatusCode(code(err)) != http.StatusServiceUnavailable {
		t.Fatalf("Invoke without an invoker = %v", err)
	}
	// Without a token nothing is sent.
	noToken := &Remote{URL: "http://127.0.0.1:1", Client: http.DefaultClient, Token: func(context.Context) (string, error) {
		return "", cserrors.New(cserrors.CSIdentityUnavailable, "Tikti does not answer")
	}}
	if _, err := noToken.Invoke(t.Context(), request()); code(err) != cserrors.CSIdentityUnavailable {
		t.Fatalf("Invoke without a token = %v", err)
	}
	// Something that is not an invoker answers at the address.
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer other.Close()
	wrong := &Remote{URL: other.URL, Client: other.Client(), Token: func(context.Context) (string, error) { return installationToken, nil }}
	if _, err := wrong.Invoke(t.Context(), request()); code(err) != cserrors.CSInvokerUnavailable {
		t.Fatalf("Invoke at a wrong address = %v", err)
	}
}

func TestAnInvocationTooLargeForTheLinkIsRefused(t *testing.T) {
	ran := false
	remote := link(t, Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		ran = true
		return domain.InvocationResult{}, nil
	}))
	req := request()
	req.Event = strings.Repeat("x", maxRequestBytes)
	if _, err := remote.Invoke(t.Context(), req); code(err) != cserrors.CSBodyTooLarge || ran {
		t.Fatalf("an oversized invocation = %v, ran %v", err, ran)
	}
}
