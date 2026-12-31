package config

import (
	"fmt"
	"math"
	"net"
	"strings"
)

// Metrics is where the processes serve their metrics, and what they carry
// (server.metrics).
type Metrics struct {
	// Addr is a listener of its own for /metrics, such as :9090. The
	// listeners of the roles then do not serve it. Empty, the default, has
	// every one of them serve it.
	Addr string `yaml:"addr"`
	// FunctionLabels has cs_invocations_total and
	// cs_invocation_duration_seconds carry the namespace and the function of
	// each invocation. Their series then grow with the functions of the
	// installation, without bound; by default they are by tenant, trigger,
	// runtime and outcome.
	FunctionLabels bool `yaml:"function_labels"`
}

// MetricsAddr returns the address of the listener that serves only /metrics
// (server.metrics.addr), or an empty string when the listeners of the roles
// serve it.
func (c Config) MetricsAddr() string { return strings.TrimSpace(c.Server.Metrics.Addr) }

// validate checks server.metrics.
func (m Metrics) validate() error {
	addr := strings.TrimSpace(m.Addr)
	if addr == "" {
		return nil
	}
	if _, port, err := net.SplitHostPort(addr); err != nil || port == "" {
		return fmt.Errorf("server.metrics.addr must be host:port or :port (got %q)", m.Addr)
	}
	return nil
}

// Tracing is how the processes trace invocations with OpenTelemetry and
// export their spans over OTLP/gRPC (server.tracing). Without an endpoint
// they trace nothing, and neither read nor send the W3C trace context.
type Tracing struct {
	// Endpoint is the host:port of the OTLP/gRPC receiver, an OpenTelemetry
	// Collector as a rule.
	Endpoint string `yaml:"endpoint"`
	// Insecure sends the spans without TLS, as to a collector beside the
	// process.
	Insecure bool `yaml:"insecure"`
	// SampleRatio is the share of the traces that begin in the process
	// that are kept, from 0 to 1. A trace that began with a caller is kept
	// when the caller kept it. Nil means 1: every trace.
	SampleRatio *float64 `yaml:"sample_ratio"`
	// TenantTopics has the messages that functions publish to the topics of
	// their tenant carry the traceparent of the invocation that published
	// them, and the invocations of subscriptions link to the one their
	// message carries. Whoever reads such a topic then sees the traceparent,
	// so it is off unless the operator asks for it.
	TenantTopics bool `yaml:"tenant_topics"`
}

// TracingSettings is server.tracing with its defaults in place.
type TracingSettings struct {
	Endpoint     string
	Insecure     bool
	SampleRatio  float64
	TenantTopics bool
}

// Enabled reports whether the process traces.
func (t TracingSettings) Enabled() bool { return t.Endpoint != "" }

// Tracing returns how the process traces: the zero TracingSettings when it
// does not.
func (c Config) Tracing() TracingSettings {
	tracing := c.Server.Tracing
	endpoint := strings.TrimSpace(tracing.Endpoint)
	if endpoint == "" {
		return TracingSettings{}
	}
	ratio := 1.0
	if tracing.SampleRatio != nil {
		ratio = *tracing.SampleRatio
	}
	return TracingSettings{Endpoint: endpoint, Insecure: tracing.Insecure, SampleRatio: ratio, TenantTopics: tracing.TenantTopics}
}

// validate checks server.tracing.
func (t Tracing) validate() error {
	const name = "server.tracing."
	endpoint := strings.TrimSpace(t.Endpoint)
	if endpoint != "" {
		if _, _, err := net.SplitHostPort(endpoint); err != nil {
			return fmt.Errorf("%sendpoint must be host:port, with no scheme (got %q): %w", name, t.Endpoint, err)
		}
	}
	if r := t.SampleRatio; r != nil && (*r < 0 || *r > 1 || math.IsNaN(*r)) {
		return fmt.Errorf("%ssample_ratio must be between 0 and 1 (got %v)", name, *r)
	}
	return nil
}
