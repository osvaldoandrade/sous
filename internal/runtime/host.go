package runtime

import (
	"context"
	"net/http"
	"slices"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Services are what the hosts of a runtime serve the calls of functions
// from. A runtime builds them from its Wiring (see Wiring.Services).
type Services struct {
	// KV keeps the keys of functions.
	KV KVProvider
	// CodeQ publishes the messages of functions.
	CodeQ CodeQProvider
	// Cadence records the heartbeats of activities. Nil makes a heartbeat
	// fail.
	Cadence CadenceProvider
	// Workflows starts and talks to the workflows of the Cadence domains of
	// the tenant (cs.cadence.startWorkflow and the calls beside it). Nil
	// makes such a call fail with CS_CADENCE_UNAVAILABLE.
	Workflows CadenceWorkflows
	// HTTP sends the requests of functions. It checks the addresses it
	// dials itself (see egress.NewHTTPClient).
	HTTP *http.Client
	// DenyPrivate refuses requests to private addresses before they are
	// made.
	DenyPrivate bool
	// MaxLogBytes is how much a function may log.
	MaxLogBytes int
	// Invoker runs the functions that functions call (cs.invoke). Nil makes
	// such a call fail.
	Invoker FunctionInvoker
}

// Host is the platform as one invocation of a function sees it: each host
// call of the contract (spec/cs.host.v1.json) is a method, which checks the
// call against the capabilities of the manifest, confines it to the tenant
// of the invocation and fails with a typed error, a *cserrors.CSError whose
// code the contract lists. What the function logs goes through the host,
// in one format for every runtime, with the secrets of the version taken
// out.
//
// Every runtime adapts a Host to the surface of its language: cs-js binds
// its methods to the global cs, cs-wasm to the cs_* imports. A Host serves
// one invocation and is safe for concurrent use.
type Host struct {
	services Services
	caps     domain.ManifestCapabilities
	request  domain.InvocationRequest
	kv       TenantKV
	checkKV  func(op, key string) error
	secrets  map[string]string
	logs     *logCollector
}

// NewHost returns the host of request, an invocation of a function whose
// manifest grants caps. ctx is what the invocation runs under: the secrets
// on it (WithEnv) are what cs.env reads and what the host takes out of the
// log, and the sink on it (WithLogSink) gets each line as it is written.
func NewHost(ctx context.Context, s Services, caps domain.ManifestCapabilities, request domain.InvocationRequest) *Host {
	secrets := EnvFromContext(ctx)
	return &Host{
		services: s,
		caps:     caps,
		request:  request,
		kv:       ScopeKV(s.KV, request.Tenant),
		checkKV:  KVCheck(caps.KV),
		secrets:  secrets,
		logs:     &logCollector{maxBytes: s.MaxLogBytes, sink: LogSink(ctx), secrets: secrets},
	}
}

// The levels of a log line.
const (
	LogInfo  = "info"
	LogWarn  = "warn"
	LogError = "error"
)

// Log writes a line of the function's log at level, one of LogInfo,
// LogWarn and LogError; any other level is LogInfo. The line is
// "[level] message", where the message is value itself when it is a string
// and value as JSON otherwise.
func (h *Host) Log(level string, value any) {
	switch level {
	case LogInfo, LogWarn, LogError:
	default:
		level = LogInfo
	}
	h.logs.Append(level, value)
}

// Logs returns the lines the function logged, and whether a line was cut or
// left out at the limit.
func (h *Host) Logs() ([]string, bool) {
	return h.logs.Logs(), h.logs.Truncated()
}

// Redact takes the secrets of the version out of text, as the host does of
// every line the function logs. A runtime passes the message of a failure
// through it before it is cut.
func (h *Host) Redact(text string) string {
	return Redact(text, h.secrets)
}

// EnvGet returns the secret the version's configuration names name, and
// whether there is one. An empty name has none.
func (h *Host) EnvGet(name string) (string, bool) {
	if name == "" {
		return "", false
	}
	v, ok := h.secrets[name]
	return v, ok
}

// EnvList returns the names of the secrets, sorted. Their values stay out of
// it, so that listing them leaks nothing into a result.
func (h *Host) EnvList() []string {
	names := make([]string, 0, len(h.secrets))
	for name := range h.secrets {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
