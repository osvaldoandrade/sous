package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestParentContextRoundTrip(t *testing.T) {
	if got := ParentFrom(context.Background()); got != "" {
		t.Fatalf("expected empty parent on bare ctx, got %q", got)
	}
	if got := ParentFrom(nil); got != "" { //nolint:staticcheck // intentional nil to exercise guard
		t.Fatalf("expected empty parent on nil ctx, got %q", got)
	}
	ctx := WithParent(context.Background(), "act-parent-1")
	if got := ParentFrom(ctx); got != "act-parent-1" {
		t.Fatalf("round-trip mismatch, got %q", got)
	}
	// Empty activation IDs should not create a stray key on the context.
	bare := WithParent(context.Background(), "")
	if got := ParentFrom(bare); got != "" {
		t.Fatalf("empty parent unexpectedly stored, got %q", got)
	}
}

// The header goes to the gateway's hosts only, with the parent activation of
// the context; from any other request it is removed.
func TestInjectParentHeader(t *testing.T) {
	gatewayHosts := []string{"Gateway.Example.com"}
	withParent := WithParent(context.Background(), "act-42")
	cases := []struct {
		name string
		ctx  context.Context
		url  string
		// preset is what the request carried before, as a function may set it.
		preset string
		want   string
	}{
		{name: "to the gateway", ctx: WithParentHosts(withParent, gatewayHosts), url: "https://gateway.example.com/v1/web/t/ns/fn/prod", want: "act-42"},
		{name: "to the gateway, set otherwise before", ctx: WithParentHosts(withParent, gatewayHosts), url: "https://gateway.example.com/x", preset: "act-forged", want: "act-42"},
		{name: "to another host", ctx: WithParentHosts(withParent, gatewayHosts), url: "https://api.example.com/x"},
		{name: "to another host, set before", ctx: WithParentHosts(withParent, gatewayHosts), url: "https://api.example.com/x", preset: "act-forged"},
		{name: "to another port of the gateway's host", ctx: WithParentHosts(withParent, gatewayHosts), url: "https://gateway.example.com:8443/x", want: "act-42"},
		{name: "no gateway hosts", ctx: withParent, url: "https://gateway.example.com/x"},
		{name: "no parent", ctx: WithParentHosts(context.Background(), gatewayHosts), url: "https://gateway.example.com/x", preset: "act-forged"},
		{name: "nil context", ctx: nil, url: "https://gateway.example.com/x", preset: "act-forged"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.url, nil)
			if tc.preset != "" {
				req.Header.Set(ParentActivationHeader, tc.preset)
			}
			InjectParentHeader(req, tc.ctx)
			if got := req.Header.Get(ParentActivationHeader); got != tc.want {
				t.Fatalf("%s = %q, want %q", ParentActivationHeader, got, tc.want)
			}
		})
	}
	// A nil request is safe.
	InjectParentHeader(nil, withParent)
}
