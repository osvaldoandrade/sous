package control

import (
	"net/http"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/publish"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/version"
)

// info serves GET /v1/info, without a token: the server, the version of the
// API, the limits and the features a client negotiates with.
func (s *server) info(w http.ResponseWriter, _ *http.Request) {
	l := limits.FromConfig(&s.cfg)
	runtimes := s.runtimes
	if len(runtimes) == 0 {
		runtimes = wiredRuntimes(nil)
	}
	httpx.WriteJSON(w, http.StatusOK, api.Info{
		Version:    version.Get().Version,
		APIVersion: api.APIVersion,
		Limits: api.InfoLimits{
			MaxBundleBytes:      l.MaxBundleBytes,
			MaxRequestBodyBytes: httpx.MaxJSONBytes,
			MaxWebBodyBytes:     l.MaxBodyBytes,
			MaxTimeoutMS:        publish.MaxTimeoutMS,
			MaxMemoryMB:         publish.MaxMemoryMB,
			MaxConcurrency:      publish.MaxConcurrency,
			DraftTTLSeconds:     l.DraftTTLSeconds,
		},
		Features: api.InfoFeatures{
			Runtimes:        runtimes,
			Cadence:         s.cfg.CSCadencePoller.Cadence.Addr != "",
			SigningRequired: s.cfg.Plugins.Signing.Required,
		},
	})
}

// wiredRuntimes are the runtimes that the runtimes of the program run
// functions on: cs-js, which the invoker runs itself, and each one whose
// adapter the program wires, in the order of their names.
func wiredRuntimes(runtimes runtime.Assembler) []string {
	registry := runtimes.Build(runtime.Wiring{})
	out := []string{domain.RuntimeCSJS}
	for _, name := range registry.Names() {
		if _, ok := registry.Executor(name); ok && name != domain.RuntimeCSJS {
			out = append(out, name)
		}
	}
	return out
}
