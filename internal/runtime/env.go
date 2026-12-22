package runtime

import (
	"context"
	"strings"
)

// envContextKey is the unexported key used to propagate per-activation
// secret material into the runtime through the standard context chain.
// cs-invoker-pool stamps the resolved env map onto the context just
// before calling Runner.Execute, and the runJS host-binding setup pulls
// it out to populate cs.env.get(name). Keeping this in a side channel —
// rather than on api.InvocationRequest — means no codeQ envelope ever
// carries secret bytes over the wire, satisfying the E6.01 contract that
// secrets never serialise into bundles, results, or DLQ payloads.
type envContextKey struct{}

// WithEnv returns a derived context that carries env for the duration of
// a single activation, in place of any env ctx carried: an activation that
// runs under the context of another, as a function that another called with
// cs.invoke does inside the invoker, sees its own secrets and never the
// other's. Passing a nil or empty map to a context without secrets leaves it
// untouched, so the runtime fast-paths to "no secrets configured" without an
// extra allocation. Callers should never reuse the returned context across
// activations: the embedded map is read-only by convention but mutating the
// caller's copy after the call would still race the runtime read.
func WithEnv(ctx context.Context, env map[string]string) context.Context {
	if ctx == nil {
		return ctx
	}
	if len(env) == 0 {
		if EnvFromContext(ctx) == nil {
			return ctx
		}
		return context.WithValue(ctx, envContextKey{}, map[string]string(nil))
	}
	// Shallow-copy so a misbehaving caller cannot mutate the env after
	// the runtime started reading from it.
	frozen := make(map[string]string, len(env))
	for k, v := range env {
		frozen[k] = v
	}
	return context.WithValue(ctx, envContextKey{}, frozen)
}

// EnvFromContext returns the per-activation env map stamped by WithEnv,
// or nil when no secrets were injected. The returned map is read-only —
// the runtime treats it as such and so should any other consumer.
func EnvFromContext(ctx context.Context) map[string]string {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(envContextKey{}).(map[string]string)
	return v
}

// Redacted stands where a secret was.
const Redacted = "[redacted]"

// minRedacted is the shortest secret that is looked for. Replacing a value of
// a few characters would blank out ordinary words wherever they happen to
// hold it.
const minRedacted = 4

// Redact replaces every occurrence of a secret in text with Redacted. Secrets
// that overlap in the text are taken out together, so that no part of either
// is left. A secret is also found as it reads inside a JSON string, escaped.
func Redact(text string, secrets map[string]string) string {
	if text == "" || len(secrets) == 0 {
		return text
	}
	var values []string
	for _, value := range secrets {
		if len(value) < minRedacted {
			continue
		}
		values = append(values, value)
		if quoted := strings.Trim(JSONString(value), `"`); quoted != value {
			values = append(values, quoted)
		}
	}
	// Mark every byte that belongs to an occurrence of a secret.
	var covered []bool
	for _, value := range values {
		for from := 0; ; {
			i := strings.Index(text[from:], value)
			if i < 0 {
				break
			}
			if covered == nil {
				covered = make([]bool, len(text))
			}
			start := from + i
			for j := start; j < start+len(value); j++ {
				covered[j] = true
			}
			from = start + 1
		}
	}
	if covered == nil {
		return text
	}
	var out strings.Builder
	for i := 0; i < len(text); {
		if !covered[i] {
			out.WriteByte(text[i])
			i++
			continue
		}
		out.WriteString(Redacted)
		for i < len(text) && covered[i] {
			i++
		}
	}
	return out.String()
}
