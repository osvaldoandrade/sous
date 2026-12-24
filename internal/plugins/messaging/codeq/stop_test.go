package codeq

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// transport is an http.RoundTripper made of a function.
type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// onClaims has during run with each claim of p that codeQ answered, before
// the answer reaches p. As with a real connection, the answer to a request
// that was given up meanwhile is lost.
func onClaims(p *Provider, during func()) {
	next := p.client.http.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	p.client.http.Transport = transport(func(r *http.Request) (*http.Response, error) {
		resp, err := next.RoundTrip(r)
		if err != nil || !strings.HasSuffix(r.URL.Path, "/tasks/claim") {
			return resp, err
		}
		during()
		if r.Context().Err() != nil {
			_ = resp.Body.Close()
			return nil, r.Context().Err()
		}
		return resp, nil
	})
}

// A consumer that is stopped after codeQ leased it a task, and before the
// answer arrived, handles that task: nobody else gets it until its lease runs
// out. It claims no other.
func TestATaskLeasedWhileTheConsumerStopsIsHandled(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(claimRoute, claimed("t1", messaging.EnvelopeSchema, `1`), claimed("t2", messaging.EnvelopeSchema, `2`))
	peer.on(settle("t1", "result"), answer{200, `{}`})
	ctx, stop := context.WithCancel(t.Context())
	onClaims(p, stop)
	var handled []string
	err := p.ConsumePlatform(ctx, "cs.x", func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		handled = append(handled, d.ID)
		return messaging.Outcome{}, nil
	})
	if err != nil || len(handled) != 1 || len(peer.seen(settle("t1", "result"))) != 1 {
		t.Fatalf("handled %q, answered %d: %v", handled, len(peer.seen(settle("t1", "result"))), err)
	}
	if n := len(peer.seen(claimRoute)); n != 1 {
		t.Fatalf("%d claims, want 1", n)
	}
}

// A consumer that is stopped gives up a claim that codeQ does not answer.
func TestAConsumerStopsWhenCodeQDoesNotAnswer(t *testing.T) {
	_, p := newPeer(t)
	p.claimWait = 0
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	p.client.http.Transport = transport(func(r *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(r.URL.Path, "/tasks/claim") {
			return http.DefaultTransport.RoundTrip(r)
		}
		stop()
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	began := time.Now()
	if err := p.ConsumePlatform(ctx, "cs.x", nil); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took < claimMargin || took > claimMargin+5*time.Second {
		t.Fatalf("the consumer stopped after %v, want about %v", took, claimMargin)
	}
}
