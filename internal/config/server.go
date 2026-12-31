package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Server holds what every role of the process shares (server).
type Server struct {
	// ShutdownGraceMS is how long requests in flight get to finish when
	// the process is told to stop. Zero, or left out, is 10 s.
	ShutdownGraceMS int `yaml:"shutdown_grace_ms"`
	// InvocationReads is how the roles read what an invocation names.
	InvocationReads InvocationReads `yaml:"invocation_reads"`
	// Metrics is where the metrics of the process are served, and what they
	// carry.
	Metrics Metrics `yaml:"metrics"`
	// Tracing is how the process traces invocations.
	Tracing Tracing `yaml:"tracing"`
}

// HTTPServer is the HTTP listener of a role. A timeout left out, or zero,
// takes the role's default.
type HTTPServer struct {
	Addr string `yaml:"addr"`
	// ReadTimeoutMS bounds reading a request, its body included.
	ReadTimeoutMS int `yaml:"read_timeout_ms"`
	// WriteTimeoutMS bounds the time from the end of a request's headers to
	// the end of its answer. A request that waits for a function counts it
	// from the function's deadline instead, so that the function may use
	// its whole timeout.
	WriteTimeoutMS int `yaml:"write_timeout_ms"`
	// IdleTimeoutMS bounds how long a kept-alive connection waits for its
	// next request.
	IdleTimeoutMS int `yaml:"idle_timeout_ms"`
}

// ServerTimeouts are the timeouts of an HTTP listener.
type ServerTimeouts struct {
	Read, Write, Idle time.Duration
}

// ControlTimeouts returns the timeouts of the control plane's listener
// (cs_control.http). The defaults are 10 s to read a request, 30 s to write
// its answer and 60 s for an idle connection.
func (c Config) ControlTimeouts() ServerTimeouts {
	return c.CSControl.HTTP.timeouts(ServerTimeouts{Read: 10 * time.Second, Write: 30 * time.Second, Idle: 60 * time.Second})
}

// GatewayTimeouts returns the timeouts of the HTTP gateway's listener
// (cs_http_gateway.http). The defaults are 15 s to read a request, 60 s to
// write its answer and 60 s for an idle connection.
func (c Config) GatewayTimeouts() ServerTimeouts {
	return c.CSHTTPGateway.HTTP.timeouts(ServerTimeouts{Read: 15 * time.Second, Write: 60 * time.Second, Idle: 60 * time.Second})
}

// DefaultShutdownGrace is how long requests in flight get to finish when the
// process stops and server.shutdown_grace_ms is not set.
const DefaultShutdownGrace = 10 * time.Second

// ShutdownGrace returns how long requests in flight get to finish when the
// process is told to stop (server.shutdown_grace_ms).
func (c Config) ShutdownGrace() time.Duration {
	return millisOr(c.Server.ShutdownGraceMS, DefaultShutdownGrace)
}

func (h HTTPServer) timeouts(defaults ServerTimeouts) ServerTimeouts {
	return ServerTimeouts{
		Read:  millisOr(h.ReadTimeoutMS, defaults.Read),
		Write: millisOr(h.WriteTimeoutMS, defaults.Write),
		Idle:  millisOr(h.IdleTimeoutMS, defaults.Idle),
	}
}

// validate checks the listener's settings; name is where they are.
func (h HTTPServer) validate(name string) error {
	if h.Addr == "" {
		return fmt.Errorf("%s.addr is required", name)
	}
	for _, timeout := range []struct {
		field string
		ms    int
	}{{"read_timeout_ms", h.ReadTimeoutMS}, {"write_timeout_ms", h.WriteTimeoutMS}, {"idle_timeout_ms", h.IdleTimeoutMS}} {
		if timeout.ms < 0 {
			return fmt.Errorf("%s.%s must not be negative (got %d)", name, timeout.field, timeout.ms)
		}
	}
	return nil
}

func millisOr(ms int, fallback time.Duration) time.Duration {
	if ms <= 0 {
		return fallback
	}
	return time.Duration(ms) * time.Millisecond
}

// validateIdentity checks that the installation is named.
func (c Config) validateIdentity() error {
	if strings.TrimSpace(c.ClusterName) == "" {
		return errors.New("cluster_name is required")
	}
	if strings.TrimSpace(c.Environment) == "" {
		return errors.New("environment is required")
	}
	return nil
}

// validateListeners checks what the roles listen on, and how long they give
// requests in flight to finish.
func (c Config) validateListeners() error {
	if c.Server.ShutdownGraceMS < 0 {
		return fmt.Errorf("server.shutdown_grace_ms must not be negative (got %d)", c.Server.ShutdownGraceMS)
	}
	if err := c.Server.InvocationReads.validate(); err != nil {
		return err
	}
	if err := c.Server.Metrics.validate(); err != nil {
		return err
	}
	if err := c.Server.Tracing.validate(); err != nil {
		return err
	}
	if err := c.CSControl.HTTP.validate("cs_control.http"); err != nil {
		return err
	}
	if err := c.CSHTTPGateway.HTTP.validate("cs_http_gateway.http"); err != nil {
		return err
	}
	if c.CSInvokerPool.HTTP.Addr == "" {
		return errors.New("cs_invoker_pool.http.addr is required")
	}
	// Load gives a file that names none the default, so only a Config built
	// in code can lack it.
	if c.CSCadencePoller.HTTP.Addr == "" {
		return errors.New("cs_cadence_poller.http.addr is required")
	}
	return nil
}
