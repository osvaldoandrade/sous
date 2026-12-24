package gateway

import (
	"context"
	"net/http"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
)

// lookalike is a body a function may answer with: the error envelope of Sous.
const lookalike = `{"error":{"code":"CS_RATE_LIMITED","message":"from the function"}}`

// answering makes the functions of g end with result.
func (g *gateways) answering(result domain.InvocationResult) {
	for _, s := range g.servers {
		s.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
			g.mu.Lock()
			g.runs = append(g.runs, req)
			g.mu.Unlock()
			return result, nil
		})
	}
}

func answered(status int, headers map[string]string) domain.InvocationResult {
	return domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: status, Headers: headers, Body: lookalike}}
}

// The answer of a function says that it is one, whatever the function put in
// the header itself, and so does its replay at another replica.
func TestTheAnswerOfAFunctionIsMarked(t *testing.T) {
	g := startGateways(t, nil)
	g.answering(answered(http.StatusTooManyRequests, map[string]string{"x-cs-answer-from": "gateway"}))
	for _, c := range []call{{}, {key: "order-0001"}, {replica: 1, key: "order-0001"}} {
		w := g.send(c)
		if got := w.Header().Values(api.HeaderAnswerFrom); w.Code != 429 || w.Body.String() != lookalike || len(got) != 1 || got[0] != api.AnswerFromFunction {
			t.Errorf("%+v: %d %s, %s %q", c, w.Code, w.Body, api.HeaderAnswerFrom, got)
		}
	}
	if g.runCount() != 2 {
		t.Errorf("%d runs, want 2: the last answer is a replay", g.runCount())
	}
}

// The gateway's own errors do not carry the mark, also those that report the
// failure of a function that ran.
func TestTheErrorsOfTheGatewayAreNotMarked(t *testing.T) {
	g := startGateways(t, nil)
	g.answering(domain.InvocationResult{Status: "error", Error: &domain.InvocationError{Type: "Error", Message: "boom"}})
	for what, c := range map[string]call{
		"a function that threw": {},
		"a refused token":       {caller: "nonsense"},
		"no such alias":         {path: "/v1/web/acme/shop/pay/nowhere"},
		"no such route":         {path: "/v1/nothing"},
		"a malformed key":       {key: "short"},
	} {
		w := g.send(c)
		if got := w.Header().Values(api.HeaderAnswerFrom); w.Code < 400 || len(got) != 0 {
			t.Errorf("%s: %d %s, %s %q", what, w.Code, w.Body, api.HeaderAnswerFrom, got)
		}
		if decodeError(t, w.Body.Bytes()).Error.Code == "" {
			t.Errorf("%s: %s is not the error envelope", what, w.Body)
		}
	}
}

// The Go SDK and the gateway agree end to end: the lookalike of a function is
// its answer, and is not repeated, and an error of the gateway is an error.
func TestTheClientTellsALookalikeFromAnErrorOfTheGateway(t *testing.T) {
	g := startGateways(t, nil)
	g.answering(answered(http.StatusTooManyRequests, nil))
	c, err := client.New(client.Options{BaseURL: g.replicas[0].URL, Tenant: "acme", Namespace: "shop", TokenSource: client.StaticToken(payer)})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Invocations.HTTP(context.Background(), client.WebRequest{Function: "pay", Ref: "prod"})
	if err != nil || resp.StatusCode != http.StatusTooManyRequests || string(resp.Body) != lookalike {
		t.Errorf("the function's answer: %+v, %v", resp, err)
	}
	if g.runCount() != 1 {
		t.Errorf("the function ran %d times, want 1", g.runCount())
	}
	if _, err := c.Invocations.HTTP(context.Background(), client.WebRequest{Function: "pay", Ref: "nowhere"}); !client.IsNotFound(err) {
		t.Errorf("an alias that is not there: %v", err)
	}
}
