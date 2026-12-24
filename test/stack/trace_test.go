//go:build stack

package stack

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

// receivedSpan is a span an installation exported: its trace, its name, the
// roles of the process that made it, and the traces it links to.
type receivedSpan struct {
	trace, name, roles string
	links              []string
}

// spanReceiver is an OTLP/gRPC receiver, as an OpenTelemetry Collector is,
// that keeps the spans it is sent.
type spanReceiver struct {
	collector.UnimplementedTraceServiceServer
	mu    sync.Mutex
	spans []receivedSpan
}

func (r *spanReceiver) Export(_ context.Context, req *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		roles := ""
		for _, attr := range rs.GetResource().GetAttributes() {
			if attr.GetKey() == "cs.roles" {
				var names []string
				for _, v := range attr.GetValue().GetArrayValue().GetValues() {
					names = append(names, v.GetStringValue())
				}
				roles = strings.Join(names, ",")
			}
		}
		for _, ss := range rs.GetScopeSpans() {
			for _, span := range ss.GetSpans() {
				var links []string
				for _, link := range span.GetLinks() {
					links = append(links, hex.EncodeToString(link.GetTraceId()))
				}
				r.spans = append(r.spans, receivedSpan{trace: hex.EncodeToString(span.GetTraceId()), name: span.GetName(), roles: roles, links: links})
			}
		}
	}
	return &collector.ExportTraceServiceResponse{}, nil
}

// linkedTo returns the traces of the spans named name that link to trace.
func (r *spanReceiver) linkedTo(trace, name string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var traces []string
	for _, span := range r.spans {
		if span.name == name && slices.Contains(span.links, trace) {
			traces = append(traces, span.trace)
		}
	}
	return traces
}

// of returns the spans of trace, by name, with the roles of each.
func (r *spanReceiver) of(trace string) map[string][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	spans := map[string][]string{}
	for _, span := range r.spans {
		if span.trace == trace {
			spans[span.name] = append(spans[span.name], span.roles)
		}
	}
	return spans
}

// receiveSpans starts a receiver of spans and returns its address.
func receiveSpans(t *testing.T) (string, *spanReceiver) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	receiver := &spanReceiver{}
	collector.RegisterTraceServiceServer(server, receiver)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String(), receiver
}

// tracedTo has every process of the installation trace, and send its spans
// to addr.
func tracedTo(addr string) setup {
	return func(in *installation, config string) string {
		const off = "  tracing:\n    endpoint: \"\"\n"
		if !strings.Contains(config, off) {
			in.t.Fatal("the configuration has no server.tracing")
		}
		return strings.Replace(config, off, "  tracing:\n    endpoint: "+addr+"\n    insecure: true\n", 1)
	}
}

// wantSpans waits until trace has at least the spans want names, each made
// by a process with the roles it names, as many times as it is listed.
func (in *installation) wantSpans(receiver *spanReceiver, trace string, want map[string][]string) {
	in.t.Helper()
	in.eventually("the spans of trace "+trace, func() error {
		got := receiver.of(trace)
		for name, roles := range want {
			if len(got[name]) < len(roles) {
				return fmt.Errorf("%d spans %s, want %d; the trace has %v", len(got[name]), name, len(roles), got)
			}
			for i, role := range roles {
				if got[name][i] != role {
					return fmt.Errorf("the span %s was made by the roles %q, want %q", name, got[name][i], role)
				}
			}
		}
		return nil
	})
}

// A trace that begins with a caller crosses the processes of the
// installation: from the gateway to an invoker in another process, into
// the process of the function; and, for a call queued through the API, from
// the control plane over codeQ to the invoker, through every retry.
func TestATraceCrossesTheGatewayTheInvokerAndAQueuedRetry(t *testing.T) {
	addr, receiver := receiveSpans(t)
	in := install(t, apart, retrying, tracedTo(addr))
	const callers, invokers = "control,gateway", "invoker"

	steady := fmt.Sprintf("traced_%d", time.Now().UnixNano())
	in.create(steady, `export default async function(){ return { statusCode: 200, body: "ok" }; }`)
	const webTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	if status, _, body := in.web(steady, "prod", map[string]any{}, map[string]string{"traceparent": "00-" + webTrace + "-00f067aa0ba902b7-01"}); status != http.StatusOK {
		t.Fatalf("the web call: %d %s", status, body)
	}
	in.wantSpans(receiver, webTrace, map[string][]string{
		"POST /v1/web/{tenant}/{namespace}/{function}/{ref}": {callers},
		"POST /internal/v1/invoke":                           {invokers},
		"cs.invocation":                                      {invokers},
		"cs.handover":                                        {invokers},
		"cs.execute":                                         {invokers},
		"cs.record":                                          {invokers},
	})

	flaky := fmt.Sprintf("traced_flaky_%d", time.Now().UnixNano())
	counter := "e2e:" + flaky
	in.create(flaky, fmt.Sprintf(`export default async function(){
  const n = (cs.kv.get(%q) || 0) + 1;
  cs.kv.set(%q, n);
  if (n === 1) throw new Error("the first run fails");
  return { statusCode: 200, body: "attempt " + n };
}`, counter, counter))
	const asyncTrace = "5bf92f3577b34da6a3ce929d0e0e4737"
	status, _, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(flaky)+":invoke",
		map[string]any{"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{}},
		map[string]string{"traceparent": "00-" + asyncTrace + "-00f067aa0ba902b8-01"})
	if status != http.StatusAccepted {
		t.Fatalf("the queued call: %d %s", status, body)
	}
	// Two attempts, the one that failed and its retry, in the trace of the
	// call that queued them.
	in.wantSpans(receiver, asyncTrace, map[string][]string{
		"POST /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke": {callers},
		"cs.invocation": {invokers, invokers},
	})
}

// linkingTopics has the installation link the invocations of subscriptions
// to what published their messages. It goes after tracedTo.
func linkingTopics(in *installation, config string) string {
	const traced = "\n    insecure: true\n"
	if !strings.Contains(config, traced) {
		in.t.Fatal("the configuration does not trace")
	}
	return strings.Replace(config, traced, traced+"    tenant_topics: true\n", 1)
}

// With server.tracing.tenant_topics, the invocation a subscription runs for
// a message links, from a trace of its own, to the trace of the function
// that published the message to the topic of the tenant.
func TestASubscriptionLinksToWhatPublishedItsMessage(t *testing.T) {
	addr, receiver := receiveSpans(t)
	in := install(t, refreshingSubscriptions, tracedTo(addr), linkingTopics)
	suffix := fmt.Sprint(time.Now().UnixNano())
	topic, producer, consumer := "e2e.linked"+suffix, "linking_"+suffix, "linked_"+suffix
	in.create(producer, publishing(topic))
	in.create(consumer, recording("e2e:linked:"+suffix+":", "linked"))
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/subscriptions", map[string]any{
		"name": "sub_" + suffix, "topic": topic, "ref": map[string]any{"function": consumer, "alias": "prod"},
	}, nil)

	const published = "6bf92f3577b34da6a3ce929d0e0e4738"
	if status, _, body := in.web(producer, "prod", map[string]any{"id": "m1"}, map[string]string{"traceparent": "00-" + published + "-00f067aa0ba902b9-01"}); status != http.StatusOK {
		t.Fatalf("the web call: %d %s", status, body)
	}
	in.eventually("an invocation linked to the trace of the publisher", func() error {
		traces := receiver.linkedTo(published, "cs.invocation")
		if len(traces) == 0 {
			return fmt.Errorf("no invocation links to %s", published)
		}
		if slices.Contains(traces, published) {
			t.Fatal("the invocation of the subscription continues the trace of the publisher")
		}
		return nil
	})
}

// After a call, the metrics of the process show the stages of the
// invocation and the lookups of its caches.
func TestTheStagesOfACallShowOnTheMetrics(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("staged_%d", time.Now().UnixNano())
	in.create(name, `export default async function(){ return { statusCode: 200, body: "ok" }; }`)
	in.wantAnswer(name, "ok")
	in.wantAnswer(name, "ok")
	resp, err := http.Get(in.invoker + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	for _, series := range []string{
		`cs_invocation_stage_seconds_count{stage="admission"}`,
		`cs_invocation_stage_seconds_count{stage="handover"}`,
		`cs_invocation_stage_seconds_count{stage="compile"}`,
		`cs_invocation_stage_seconds_count{stage="execute"}`,
		`cs_invocation_stage_seconds_count{stage="record"}`,
		`cs_cache_hits_total{cache="code"}`,
		`cs_cache_hits_total{cache="version"}`,
		`cs_invocation_duration_seconds_bucket{tenant="` + in.tenant + `",trigger="http",le="0.00025"}`,
	} {
		if !strings.Contains(string(raw), series+" ") {
			t.Errorf("the metrics have no series %s", series)
		}
	}
}
