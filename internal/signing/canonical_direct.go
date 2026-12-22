package signing

import (
	"math"
	"slices"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// appendConfigDirect appends the canonical form of cfg, the one
// canonicalConfigOfJSON makes by sending the configuration through JSON,
// without sending it through JSON. It does so only for a configuration whose
// every value JSON would give back as it is: strings of valid UTF-8, finite
// numbers, booleans, nulls, and lists and objects of them. ok is false for
// any other, which the caller sends through JSON. An invocation checks the
// signature of its version every time it runs, and so canonicalizes its
// configuration every time.
func appendConfigDirect(dst []byte, cfg domain.VersionConfig) (_ []byte, ok bool) {
	dst = append(dst, `{"authz":{"invoke_cadence_roles":`...)
	if dst, ok = appendStrings(dst, cfg.Authz.InvokeCadenceRoles); !ok {
		return nil, false
	}
	dst = append(dst, `,"invoke_http_roles":`...)
	if dst, ok = appendStrings(dst, cfg.Authz.InvokeHTTPRoles); !ok {
		return nil, false
	}
	dst = append(dst, `,"invoke_schedule_roles":`...)
	if dst, ok = appendStrings(dst, cfg.Authz.InvokeScheduleRoles); !ok {
		return nil, false
	}
	// Capabilities that are nil are the empty object.
	dst = append(dst, `},"capabilities":`...)
	if dst, ok = appendObject(dst, cfg.Capabilities); !ok {
		return nil, false
	}
	if durability := canonicalDurability(cfg.Durability); durability != "" {
		dst = append(dst, `,"durability":`...)
		if dst, ok = appendString(dst, durability); !ok {
			return nil, false
		}
	}
	dst = append(dst, `,"env":`...)
	if dst, ok = appendEnv(dst, cfg.Env); !ok {
		return nil, false
	}
	if logs := canonicalLogs(cfg.Logs); logs != "" {
		dst = append(dst, `,"logs":`...)
		if dst, ok = appendString(dst, logs); !ok {
			return nil, false
		}
	}
	dst = append(dst, `,"max_concurrency":`...)
	dst = appendCanonicalNumber(dst, float64(cfg.MaxConcurrency))
	dst = append(dst, `,"memory_mb":`...)
	dst = appendCanonicalNumber(dst, float64(cfg.MemoryMB))
	if p := cfg.Sampling; p != nil {
		if dst, ok = appendSampling(dst, p); !ok {
			return nil, false
		}
	}
	dst = append(dst, `,"secrets":`...)
	if dst, ok = appendStrings(dst, cfg.Secrets); !ok {
		return nil, false
	}
	dst = append(dst, `,"timeout_ms":`...)
	dst = appendCanonicalNumber(dst, float64(cfg.TimeoutMS))
	return append(dst, '}'), true
}

// appendSampling appends the member sampling, with every member of the
// policy, as canonicalSamplingOf has it.
func appendSampling(dst []byte, p *domain.SamplingPolicy) (_ []byte, ok bool) {
	if math.IsInf(p.Probability, 0) || math.IsNaN(p.Probability) {
		return nil, false
	}
	dst = append(dst, `,"sampling":{"head_per_minute":`...)
	dst = appendCanonicalNumber(dst, float64(p.HeadPerMinute))
	dst = append(dst, `,"mode":`...)
	if dst, ok = appendString(dst, p.Mode); !ok {
		return nil, false
	}
	dst = append(dst, `,"probability":`...)
	dst = appendCanonicalNumber(dst, p.Probability)
	if p.TailOnError {
		dst = append(dst, `,"tail_on_error":true`...)
	} else {
		dst = append(dst, `,"tail_on_error":false`...)
	}
	dst = append(dst, `,"tail_on_slow_ms":`...)
	dst = appendCanonicalNumber(dst, float64(p.TailOnSlowMs))
	return append(dst, '}'), true
}

// appendString appends s, which JSON gives back as it is only when it is
// valid UTF-8.
func appendString(dst []byte, s string) ([]byte, bool) {
	if !utf8.ValidString(s) {
		return nil, false
	}
	out, err := appendCanonicalString(dst, s)
	return out, err == nil
}

// appendStrings appends a list of strings; nil is the empty list.
func appendStrings(dst []byte, list []string) (_ []byte, ok bool) {
	dst = append(dst, '[')
	for i, s := range list {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendString(dst, s); !ok {
			return nil, false
		}
	}
	return append(dst, ']'), true
}

// appendEnv appends the variables of a version as an object; nil is the
// empty object.
func appendEnv(dst []byte, env map[string]string) (_ []byte, ok bool) {
	names := make([]string, 0, len(env))
	for name := range env {
		names = append(names, name)
	}
	slices.SortFunc(names, compareUTF16)
	dst = append(dst, '{')
	for i, name := range names {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendString(dst, name); !ok {
			return nil, false
		}
		dst = append(dst, ':')
		if dst, ok = appendString(dst, env[name]); !ok {
			return nil, false
		}
	}
	return append(dst, '}'), true
}

// appendValue appends v, a value of the capabilities of a version, when JSON
// gives it back as it is. A nil list or object in them is null, as JSON
// writes it.
func appendValue(dst []byte, v any) (_ []byte, ok bool) {
	switch v := v.(type) {
	case nil:
		return append(dst, "null"...), true
	case bool:
		if v {
			return append(dst, "true"...), true
		}
		return append(dst, "false"...), true
	case string:
		return appendString(dst, v)
	case float64:
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return nil, false
		}
		return appendCanonicalNumber(dst, v), true
	case int:
		return appendCanonicalNumber(dst, float64(v)), true
	case int64:
		return appendCanonicalNumber(dst, float64(v)), true
	case []any:
		if v == nil {
			return append(dst, "null"...), true
		}
		dst = append(dst, '[')
		for i, elem := range v {
			if i > 0 {
				dst = append(dst, ',')
			}
			if dst, ok = appendValue(dst, elem); !ok {
				return nil, false
			}
		}
		return append(dst, ']'), true
	case map[string]any:
		if v == nil {
			return append(dst, "null"...), true
		}
		return appendObject(dst, v)
	default:
		return nil, false
	}
}

// appendObject appends an object, its members sorted by their names.
func appendObject(dst []byte, object map[string]any) (_ []byte, ok bool) {
	names := make([]string, 0, len(object))
	for name := range object {
		names = append(names, name)
	}
	slices.SortFunc(names, compareUTF16)
	dst = append(dst, '{')
	for i, name := range names {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendString(dst, name); !ok {
			return nil, false
		}
		dst = append(dst, ':')
		if dst, ok = appendValue(dst, object[name]); !ok {
			return nil, false
		}
	}
	return append(dst, '}'), true
}
