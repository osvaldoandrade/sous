package config

import (
	"fmt"
	"net"
	"net/url"
	goruntime "runtime"
	"strings"
)

// InvokerPool configures the invoker role (cs_invoker_pool).
type InvokerPool struct {
	HTTP struct {
		Addr string `yaml:"addr"`
	} `yaml:"http"`
	// URL is where the processes without the invoker role reach the
	// ones that have it: http://host:port of their http.addr, or of what
	// balances several of them.
	URL string `yaml:"url"`
	// ParentActivationHosts are the host names under which functions reach
	// this installation's HTTP gateway. A cs.http.fetch to one of them
	// carries X-CS-Parent-Activation, which links the activation it starts
	// to the calling one; a fetch to any other host never does. Empty, the
	// default, sends the header nowhere.
	ParentActivationHosts []string `yaml:"parent_activation_hosts"`
	Workers               struct {
		Threads     int `yaml:"threads"`
		MaxInflight int `yaml:"max_inflight"`
	} `yaml:"workers"`
	// Isolation says where the code of functions runs.
	Isolation struct {
		// Mode is IsolationProcess, the default of a configuration
		// file, or IsolationNone.
		Mode string `yaml:"mode"`
		// Spare is how many fresh processes are kept ready at the most.
		// The invoker keeps as many as invocations took fresh processes
		// in the busiest second of the last minute, from SpareMin to
		// Spare. Below 1 means DefaultIsolationSpare.
		Spare int `yaml:"spare"`
		// SpareMin is how many fresh processes are kept ready however
		// few were taken lately, from 0 to Spare. Nil means
		// DefaultIsolationSpareMin, or Spare when that is less.
		SpareMin *int `yaml:"spare_min"`
		// Keep is how many processes that ran a function are kept for
		// the next invocation of the same version of it. Nil means
		// DefaultIsolationKeep; zero keeps none, so that every
		// invocation runs in a process nothing ran in before.
		Keep *int `yaml:"keep"`
		// Python is how each cs-python interpreter is closed off:
		// PythonIsolationNamespaces, the default of a configuration
		// file, or PythonIsolationNone.
		Python string `yaml:"python"`
	} `yaml:"isolation"`
	Cache struct {
		BundlesMax int `yaml:"bundles_max"`
		BytesMax   int `yaml:"bytes_max"`
		// CodeBytesMax is how much memory the compiled code of functions may
		// take in a process that runs them (runtime.CodeCache). Zero means
		// runtime.DefaultCodeCacheBytes.
		CodeBytesMax int64 `yaml:"code_bytes_max"`
	} `yaml:"cache"`
	Limits struct {
		MaxResultBytes int `yaml:"max_result_bytes"`
		MaxErrorBytes  int `yaml:"max_error_bytes"`
		MaxLogBytes    int `yaml:"max_log_bytes"`
		// InvokeDepth is how many calls of cs.invoke deep a chain of
		// functions may go from its first function. Zero means
		// DefaultInvokeDepth.
		InvokeDepth int `yaml:"invoke_depth"`
		// PythonScratchMB is how many megabytes the scratch directory of a
		// cs-python interpreter, which is its working directory and its
		// /tmp, may hold besides the files of its bundle. Zero means
		// runtime.DefaultPythonScratchMB.
		PythonScratchMB int `yaml:"python_scratch_mb"`
	} `yaml:"limits"`
	// Retry holds the operator-wide default RetryPolicy applied to
	// async invocations whose trigger envelope does not embed an
	// explicit policy. See wiki/Managing-Functions-Retries.md "Retry & DLQ".
	Retry struct {
		MaxAttempts     int      `yaml:"max_attempts"`
		BaseMs          int64    `yaml:"base_ms"`
		MaxMs           int64    `yaml:"max_ms"`
		JitterPct       int      `yaml:"jitter_pct"`
		RetryableErrors []string `yaml:"retryable_errors"`
		DLQTopic        string   `yaml:"dlq_topic"`
	} `yaml:"retry"`
}

// Where the code of functions runs (cs_invoker_pool.isolation.mode).
const (
	// IsolationProcess runs every invocation in a process of its own, held
	// to the function's memory and processor time. A function that breaks
	// its process, or fills it, takes nothing else with it.
	IsolationProcess = "process"
	// IsolationNone runs functions inside the invoker. It is faster by the
	// hand-over to a process and has no memory limit for cs-js: for
	// installations that run only code they trust.
	IsolationNone = "none"
)

// How each cs-python interpreter is closed off
// (cs_invoker_pool.isolation.python).
const (
	// PythonIsolationNamespaces runs each interpreter, on Linux, in
	// namespaces of its own: it sees its scratch directory, its own
	// processes and no network, and runs as an unprivileged user. Where the
	// system cannot create them the function fails rather than run
	// unisolated. Other systems have no such namespaces.
	PythonIsolationNamespaces = "namespaces"
	// PythonIsolationNone runs each interpreter as the user of the server,
	// with its view of the files, processes and network of the host: for
	// installations that run only code they trust.
	PythonIsolationNone = "none"
)

// DefaultIsolationSpare is how many processes an invoker keeps ready when
// the configuration does not say.
const DefaultIsolationSpare = 4

// DefaultIsolationSpareMin is how many processes an invoker keeps ready
// however few were taken lately, when the configuration does not say.
const DefaultIsolationSpareMin = 1

// DefaultIsolationKeep is how many processes an invoker keeps for functions
// that ran, when the configuration does not say.
const DefaultIsolationKeep = 32

// MaxIsolationSpare bounds cs_invoker_pool.isolation.spare, and
// MaxIsolationKeep bounds cs_invoker_pool.isolation.keep: every process
// holds memory while it waits.
const (
	MaxIsolationSpare = 256
	MaxIsolationKeep  = 4096
)

// MaxRetryAttempts is how often, at most, work that nobody waits for runs.
const MaxRetryAttempts = 10

// DefaultInvokeDepth is how many calls of cs.invoke deep a chain of functions
// may go when the configuration does not say, and MaxInvokeDepth the most it
// may say: deeper than the tree of activations is shown, a chain is more
// likely functions that call each other without end.
const (
	DefaultInvokeDepth = 8
	MaxInvokeDepth     = 32
)

// MaxPythonScratchMB bounds cs_invoker_pool.limits.python_scratch_mb. The
// setting is in megabytes: a value in bytes, as its neighbours are, is past
// the bound and fails the load.
const MaxPythonScratchMB = 65536

// InvokeDepth is how many calls of cs.invoke deep a chain of functions may go
// from its first function.
func (p InvokerPool) InvokeDepth() int {
	if p.Limits.InvokeDepth <= 0 {
		return DefaultInvokeDepth
	}
	return p.Limits.InvokeDepth
}

// defaultIsolation is the isolation of a configuration file that names none:
// a process for each function, wherever the system can do that.
func defaultIsolation() string {
	if goruntime.GOOS == "windows" {
		return IsolationNone
	}
	return IsolationProcess
}

// validate checks the retries, the isolation and the addresses of the
// invoker.
func (p InvokerPool) validate() error {
	// Every attempt but the last uses up a delivery of its message, and the
	// queue dead-letters a message that was delivered too often.
	if attempts := p.Retry.MaxAttempts; attempts < 0 || attempts > MaxRetryAttempts {
		return fmt.Errorf("cs_invoker_pool.retry.max_attempts must be between 0 and %d (got %d)", MaxRetryAttempts, attempts)
	}
	switch mode := p.Isolation.Mode; mode {
	case "", IsolationProcess, IsolationNone:
	default:
		return fmt.Errorf("cs_invoker_pool.isolation.mode must be %q or %q (got %q)", IsolationProcess, IsolationNone, mode)
	}
	switch python := p.Isolation.Python; python {
	case "", PythonIsolationNamespaces, PythonIsolationNone:
	default:
		return fmt.Errorf("cs_invoker_pool.isolation.python must be %q or %q (got %q)", PythonIsolationNamespaces, PythonIsolationNone, python)
	}
	if spare := p.Isolation.Spare; spare > MaxIsolationSpare {
		return fmt.Errorf("cs_invoker_pool.isolation.spare must be at most %d (got %d)", MaxIsolationSpare, spare)
	}
	if least, most := p.Spares(); p.Isolation.SpareMin != nil && (least < 0 || least > most) {
		return fmt.Errorf("cs_invoker_pool.isolation.spare_min must be between 0 and spare, %d (got %d)", most, least)
	}
	if keep := p.Isolation.Keep; keep != nil && (*keep < 0 || *keep > MaxIsolationKeep) {
		return fmt.Errorf("cs_invoker_pool.isolation.keep must be between 0 and %d (got %d)", MaxIsolationKeep, *keep)
	}
	if depth := p.Limits.InvokeDepth; depth < 0 || depth > MaxInvokeDepth {
		return fmt.Errorf("cs_invoker_pool.limits.invoke_depth must be between 1 and %d, or 0 for %d (got %d)", MaxInvokeDepth, DefaultInvokeDepth, depth)
	}
	if scratch := p.Limits.PythonScratchMB; scratch < 0 || scratch > MaxPythonScratchMB {
		return fmt.Errorf("cs_invoker_pool.limits.python_scratch_mb must be between 0 and %d megabytes (got %d)", MaxPythonScratchMB, scratch)
	}
	if size := p.Cache.CodeBytesMax; size < 0 {
		return fmt.Errorf("cs_invoker_pool.cache.code_bytes_max must not be negative (got %d)", size)
	}
	if raw := strings.TrimSpace(p.URL); raw != "" {
		if u, err := url.Parse(raw); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("cs_invoker_pool.url must be an http or https URL (got %q)", raw)
		}
	}
	for _, host := range p.ParentActivationHosts {
		if !isHostName(host) {
			return fmt.Errorf("cs_invoker_pool.parent_activation_hosts must hold host names, without scheme, port or path (got %q)", host)
		}
	}
	return nil
}

// Spares returns how many fresh processes the invoker keeps ready at the
// least and at the most (cs_invoker_pool.isolation.spare_min and spare), with
// the defaults of what the configuration leaves out.
func (p InvokerPool) Spares() (least, most int) {
	most = p.Isolation.Spare
	if most < 1 {
		most = DefaultIsolationSpare
	}
	least = min(DefaultIsolationSpareMin, most)
	if p.Isolation.SpareMin != nil {
		least = *p.Isolation.SpareMin
	}
	return least, most
}

// isHostName reports whether s is a bare host name or IP address: what a URL
// has between its scheme and its port.
func isHostName(s string) bool {
	if s == "" || strings.ContainsAny(s, "/?#@ \t\n") {
		return false
	}
	if _, _, err := net.SplitHostPort(s); err == nil {
		return false // it has a port
	}
	return true
}
