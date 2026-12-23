package signing

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// ErrNotCanonicalizable is the cause of the error of a configuration that has
// no canonical form, such as one with a number JSON cannot hold.
var ErrNotCanonicalizable = errors.New("signing: the configuration has no canonical form")

// canonicalConfig is the configuration a signature covers. Every member but
// durability, logs and sampling is always present: a list or an object the
// configuration leaves out is empty. Durability is present when it is async,
// and logs when they are live; a default, sync or end, has no member, so that
// a configuration of the defaults has the form it had before versions had
// either, and the signatures made then verify. Sampling is present when the
// configuration has a policy, with every member of the policy, for the same
// reason.
// TestConfigDigestCoversEveryField fails when api.VersionConfig gains a field
// this type does not have.
type canonicalConfig struct {
	Authz          canonicalAuthz     `json:"authz"`
	Capabilities   map[string]any     `json:"capabilities"`
	Durability     string             `json:"durability,omitempty"`
	Env            map[string]string  `json:"env"`
	Logs           string             `json:"logs,omitempty"`
	MaxConcurrency int                `json:"max_concurrency"`
	MemoryMB       int                `json:"memory_mb"`
	Sampling       *canonicalSampling `json:"sampling,omitempty"`
	Secrets        []string           `json:"secrets"`
	TimeoutMS      int                `json:"timeout_ms"`
}

// canonicalSampling is a sampling policy as a signature covers it: every
// member present, as the policy was published.
type canonicalSampling struct {
	HeadPerMinute int     `json:"head_per_minute"`
	Mode          string  `json:"mode"`
	Probability   float64 `json:"probability"`
	TailOnError   bool    `json:"tail_on_error"`
	TailOnSlowMs  int     `json:"tail_on_slow_ms"`
}

type canonicalAuthz struct {
	InvokeCadenceRoles  []string `json:"invoke_cadence_roles"`
	InvokeHTTPRoles     []string `json:"invoke_http_roles"`
	InvokeScheduleRoles []string `json:"invoke_schedule_roles"`
}

// ConfigDigest returns the SHA-256 of the canonical form of cfg, the
// configuration a version runs with. The canonical form is the JSON object
//
//	{"authz": {"invoke_cadence_roles": [...], "invoke_http_roles": [...],
//	           "invoke_schedule_roles": [...]},
//	 "capabilities": {...}, "durability": "async", "env": {...},
//	 "logs": "live", "max_concurrency": n, "memory_mb": n,
//	 "sampling": {"head_per_minute": n, "mode": "...", "probability": n,
//	              "tail_on_error": b, "tail_on_slow_ms": n},
//	 "secrets": [...], "timeout_ms": n}
//
// with every member present (a list or object that cfg leaves out, or sets to
// null, is empty) but durability, which is there when it is async only, logs,
// which are there when they are live only, and sampling, which is there when
// cfg has a policy, with all its members, serialized with the JSON
// Canonicalization Scheme of RFC
// 8785: no whitespace, members sorted by their names in UTF-16 code units,
// strings escaped as ECMAScript's JSON.stringify does and numbers written as
// ECMAScript writes a double. Capabilities are taken as they are, nulls
// inside them included.
func ConfigDigest(cfg domain.VersionConfig) ([32]byte, error) {
	canonical, err := CanonicalConfigJSON(cfg)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(canonical), nil
}

// CanonicalConfigJSON returns the canonical form of cfg that ConfigDigest
// hashes.
func CanonicalConfigJSON(cfg domain.VersionConfig) ([]byte, error) {
	if canonical, ok := appendConfigDirect(make([]byte, 0, 512), cfg); ok {
		return canonical, nil
	}
	return canonicalConfigOfJSON(cfg)
}

// canonicalConfigOfJSON is the canonical form of cfg, made from what JSON
// makes of cfg.
func canonicalConfigOfJSON(cfg domain.VersionConfig) ([]byte, error) {
	normalized := canonicalConfig{
		Authz: canonicalAuthz{
			InvokeCadenceRoles:  nonNil(cfg.Authz.InvokeCadenceRoles),
			InvokeHTTPRoles:     nonNil(cfg.Authz.InvokeHTTPRoles),
			InvokeScheduleRoles: nonNil(cfg.Authz.InvokeScheduleRoles),
		},
		Capabilities:   cfg.Capabilities,
		Durability:     canonicalDurability(cfg.Durability),
		Env:            cfg.Env,
		Logs:           canonicalLogs(cfg.Logs),
		MaxConcurrency: cfg.MaxConcurrency,
		MemoryMB:       cfg.MemoryMB,
		Sampling:       canonicalSamplingOf(cfg.Sampling),
		Secrets:        nonNil(cfg.Secrets),
		TimeoutMS:      cfg.TimeoutMS,
	}
	if normalized.Capabilities == nil {
		normalized.Capabilities = map[string]any{}
	}
	if normalized.Env == nil {
		normalized.Env = map[string]string{}
	}
	// The configuration goes through JSON first, so that a configuration read
	// back from storage, whose numbers are float64, has the form of the one
	// that was published, whose numbers may be int.
	raw, err := json.Marshal(normalized)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonicalizable, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonicalizable, err)
	}
	return appendCanonicalJSON(nil, tree)
}

// canonicalDurability is the durability as the canonical form has it: async,
// or nothing for the default, named or not.
func canonicalDurability(durability string) string {
	if durability == domain.DurabilitySync {
		return ""
	}
	return durability
}

// canonicalSamplingOf is the sampling policy as the canonical form has it:
// nothing for none, every member otherwise.
func canonicalSamplingOf(p *domain.SamplingPolicy) *canonicalSampling {
	if p == nil {
		return nil
	}
	return &canonicalSampling{
		HeadPerMinute: p.HeadPerMinute, Mode: p.Mode, Probability: p.Probability,
		TailOnError: p.TailOnError, TailOnSlowMs: p.TailOnSlowMs,
	}
}

// canonicalLogs are the logs as the canonical form has them: live, or
// nothing for the default, named or not.
func canonicalLogs(logs string) string {
	if logs == domain.LogsEnd {
		return ""
	}
	return logs
}

func nonNil(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}

// appendCanonicalJSON appends the RFC 8785 serialization of v, a value
// decoded by encoding/json with UseNumber.
func appendCanonicalJSON(dst []byte, v any) ([]byte, error) {
	switch v := v.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		return strconv.AppendBool(dst, v), nil
	case string:
		return appendCanonicalString(dst, v)
	case json.Number:
		f, err := strconv.ParseFloat(string(v), 64)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return nil, fmt.Errorf("%w: the number %s is not a finite double", ErrNotCanonicalizable, v)
		}
		return appendCanonicalNumber(dst, f), nil
	case []any:
		dst = append(dst, '[')
		for i, elem := range v {
			if i > 0 {
				dst = append(dst, ',')
			}
			var err error
			if dst, err = appendCanonicalJSON(dst, elem); err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case map[string]any:
		names := make([]string, 0, len(v))
		for name := range v {
			names = append(names, name)
		}
		slices.SortFunc(names, compareUTF16)
		dst = append(dst, '{')
		for i, name := range names {
			if i > 0 {
				dst = append(dst, ',')
			}
			var err error
			if dst, err = appendCanonicalString(dst, name); err != nil {
				return nil, err
			}
			dst = append(dst, ':')
			if dst, err = appendCanonicalJSON(dst, v[name]); err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	default:
		return nil, fmt.Errorf("%w: unexpected %T", ErrNotCanonicalizable, v)
	}
}

// compareUTF16 orders strings by their UTF-16 code units, as RFC 8785 sorts
// the names of members. Strings of characters below U+E000 are in that order
// byte by byte: each of their characters is one code unit of its own value,
// and UTF-8 keeps the order of values.
func compareUTF16(a, b string) int {
	if belowU0E000(a) && belowU0E000(b) {
		return strings.Compare(a, b)
	}
	return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
}

// belowU0E000 reports whether every character of s, valid UTF-8, is below
// U+E000: whether no byte of s leads a character from U+E000 on.
func belowU0E000(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0xee {
			return false
		}
	}
	return true
}

// appendCanonicalString writes s as ECMAScript's JSON.stringify does: only
// the quotation mark, the reverse solidus and the control characters are
// escaped, the latter as \b, \t, \n, \f, \r or \u00xx.
func appendCanonicalString(dst []byte, s string) ([]byte, error) {
	if !utf8.ValidString(s) {
		return nil, fmt.Errorf("%w: a string is not valid UTF-8", ErrNotCanonicalizable)
	}
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			dst = append(dst, '\\', c)
		case c == '\b':
			dst = append(dst, '\\', 'b')
		case c == '\t':
			dst = append(dst, '\\', 't')
		case c == '\n':
			dst = append(dst, '\\', 'n')
		case c == '\f':
			dst = append(dst, '\\', 'f')
		case c == '\r':
			dst = append(dst, '\\', 'r')
		case c < 0x20:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		default:
			dst = append(dst, c)
		}
	}
	return append(dst, '"'), nil
}

// appendCanonicalNumber writes f as ECMAScript's Number.prototype.toString
// does: the shortest digits that read back as f, in plain notation for
// magnitudes from 1e-6 up to 1e21 and in exponent notation otherwise.
func appendCanonicalNumber(dst []byte, f float64) []byte {
	if f == 0 {
		return append(dst, '0') // -0 as well
	}
	// An integer a double holds exactly is its digits.
	if math.Abs(f) <= 1<<53 && f == math.Trunc(f) {
		return strconv.AppendInt(dst, int64(f), 10)
	}
	if f < 0 {
		dst = append(dst, '-')
		f = -f
	}
	// d.ddde±x: the shortest digits and the exponent of the first one.
	mantissa, exponent, _ := strings.Cut(strconv.FormatFloat(f, 'e', -1, 64), "e")
	digits := strings.Replace(mantissa, ".", "", 1)
	e, _ := strconv.Atoi(exponent)
	k, n := len(digits), e+1 // f = 0.digits × 10^n
	switch {
	case k <= n && n <= 21:
		dst = append(dst, digits...)
		return append(dst, strings.Repeat("0", n-k)...)
	case 0 < n && n <= 21:
		dst = append(dst, digits[:n]...)
		dst = append(dst, '.')
		return append(dst, digits[n:]...)
	case -6 < n && n <= 0:
		dst = append(dst, "0."...)
		dst = append(dst, strings.Repeat("0", -n)...)
		return append(dst, digits...)
	}
	dst = append(dst, digits[0])
	if k > 1 {
		dst = append(dst, '.')
		dst = append(dst, digits[1:]...)
	}
	dst = append(dst, 'e')
	if n-1 >= 0 {
		dst = append(dst, '+')
	}
	return strconv.AppendInt(dst, int64(n-1), 10)
}
