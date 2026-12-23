package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/api"
)

// payloadMagic opens every signed payload: the layout of
// wiki/Managing-Functions-Signing-and-SBOM.md, version 2.
const payloadMagic = "cs.bundle.signature.v2\x00"

// ErrNotSignable is the cause of the error of a publish that cannot be
// signed: a malformed key id or bundle digest, a configuration with no
// canonical form, or a key of the wrong size.
var ErrNotSignable = errors.New("sous: the publish cannot be signed")

// SigningPayload returns the bytes that the signature of a publish signs with
// the key kid, as wiki/Managing-Functions-Signing-and-SBOM.md lays them out:
// a magic, then the key id, the bundle sha256, the tenant, the namespace, the
// function and the SHA-256 of the canonical form of the configuration, each
// after its length as a big-endian uint32.
//
// req.Config must be the configuration the version is stored with: the one
// of the publish with the manifest's limits and capabilities filled in, as
// Deploy sends it. req.Draft.SHA256 must be the sha256 of the bundle the
// version gets, which is the draft's only when the manifest declares no
// imports: the publish adds them to the bundle.
func SigningPayload(kid string, req SignRequest) ([]byte, error) {
	if !validKID(kid) {
		return nil, fmt.Errorf("%w: the key id %q does not match ^[A-Za-z0-9_-]{1,64}$", ErrNotSignable, kid)
	}
	sha, err := hex.DecodeString(req.Draft.SHA256)
	if err != nil || len(sha) != sha256.Size {
		return nil, fmt.Errorf("%w: the bundle sha256 %q is not 64 hex digits", ErrNotSignable, req.Draft.SHA256)
	}
	canonical, err := canonicalConfig(req.Config)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(canonical)
	out := []byte(payloadMagic)
	for _, field := range [][]byte{[]byte(kid), sha, []byte(req.Tenant), []byte(req.Namespace), []byte(req.Function), digest[:]} {
		// Each field is an id, a name or a digest: far below 4 GiB.
		out = binary.BigEndian.AppendUint32(out, uint32(len(field))) //nolint:gosec // G115: see above
		out = append(out, field...)
	}
	return out, nil
}

// validKID reports whether kid has the form of the id of a signing key,
// ^[A-Za-z0-9_-]{1,64}$.
func validKID(kid string) bool {
	if kid == "" || len(kid) > 64 {
		return false
	}
	for _, c := range []byte(kid) {
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// Ed25519Signer returns a signing callback for DeployOptions.Sign that signs
// with key, whose id is kid, and returns the X-CS-Signature header:
// <kid>:<signature in standard base64>. key is the 64-byte private key that
// SigningKeys.Rotate returns in api.RotatedSigningKey.PrivateKey, or its
// 32-byte seed.
func Ed25519Signer(kid string, key ed25519.PrivateKey) func(context.Context, SignRequest) (string, error) {
	return func(_ context.Context, req SignRequest) (string, error) {
		var private ed25519.PrivateKey
		switch len(key) {
		case ed25519.PrivateKeySize:
			private = key
		case ed25519.SeedSize:
			private = ed25519.NewKeyFromSeed(key)
		default:
			return "", fmt.Errorf("%w: an Ed25519 key has %d or %d bytes, not %d", ErrNotSignable, ed25519.PrivateKeySize, ed25519.SeedSize, len(key))
		}
		payload, err := SigningPayload(kid, req)
		if err != nil {
			return "", err
		}
		return kid + ":" + base64.StdEncoding.EncodeToString(ed25519.Sign(private, payload)), nil
	}
}

// canonicalAuthz and canonicalVersionConfig are the configuration a signature
// covers, with every member always present but durability and logs, which
// are there when they are not the defaults, sync and end, and sampling, which
// is there, with every member of the policy, when the configuration has one.
type canonicalAuthz struct {
	InvokeCadenceRoles  []string `json:"invoke_cadence_roles"`
	InvokeHTTPRoles     []string `json:"invoke_http_roles"`
	InvokeScheduleRoles []string `json:"invoke_schedule_roles"`
}

type canonicalVersionConfig struct {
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

type canonicalSampling struct {
	HeadPerMinute int     `json:"head_per_minute"`
	Mode          string  `json:"mode"`
	Probability   float64 `json:"probability"`
	TailOnError   bool    `json:"tail_on_error"`
	TailOnSlowMs  int     `json:"tail_on_slow_ms"`
}

// canonicalConfig returns the canonical form of cfg: every member present, a
// list or an object it leaves out empty, the durability only when it is not
// sync, the logs only when they are not end, the sampling only when there is
// a policy, serialized with the JSON
// Canonicalization Scheme of RFC 8785. The capabilities are taken as they
// are, nulls inside them included.
func canonicalConfig(cfg api.VersionConfig) ([]byte, error) {
	normalized := canonicalVersionConfig{
		Authz: canonicalAuthz{
			InvokeCadenceRoles:  orEmpty(cfg.Authz.InvokeCadenceRoles),
			InvokeHTTPRoles:     orEmpty(cfg.Authz.InvokeHTTPRoles),
			InvokeScheduleRoles: orEmpty(cfg.Authz.InvokeScheduleRoles),
		},
		Capabilities:   cfg.Capabilities,
		Durability:     cfg.Durability,
		Env:            cfg.Env,
		Logs:           cfg.Logs,
		MaxConcurrency: cfg.MaxConcurrency,
		MemoryMB:       cfg.MemoryMB,
		Sampling:       canonicalSamplingOf(cfg.Sampling),
		Secrets:        orEmpty(cfg.Secrets),
		TimeoutMS:      cfg.TimeoutMS,
	}
	if normalized.Capabilities == nil {
		normalized.Capabilities = map[string]any{}
	}
	if normalized.Env == nil {
		normalized.Env = map[string]string{}
	}
	if normalized.Durability == api.DurabilitySync {
		normalized.Durability = ""
	}
	if normalized.Logs == api.LogsEnd {
		normalized.Logs = ""
	}
	// Through JSON first, so that the capabilities of any Go type have the
	// form the server reads them in.
	raw, err := json.Marshal(normalized)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotSignable, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotSignable, err)
	}
	return appendCanonical(nil, tree)
}

// canonicalSamplingOf is the sampling policy as the canonical form has it:
// nothing for none, every member otherwise.
func canonicalSamplingOf(p *api.SamplingPolicy) *canonicalSampling {
	if p == nil {
		return nil
	}
	return &canonicalSampling{
		HeadPerMinute: p.HeadPerMinute, Mode: p.Mode, Probability: p.Probability,
		TailOnError: p.TailOnError, TailOnSlowMs: p.TailOnSlowMs,
	}
}

func orEmpty(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}

// appendCanonical appends the RFC 8785 form of v, a value decoded by
// encoding/json with UseNumber.
func appendCanonical(dst []byte, v any) ([]byte, error) {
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
			return nil, fmt.Errorf("%w: the number %s is not a finite double", ErrNotSignable, v)
		}
		return appendCanonicalNumber(dst, f), nil
	case []any:
		dst = append(dst, '[')
		for i, elem := range v {
			if i > 0 {
				dst = append(dst, ',')
			}
			var err error
			if dst, err = appendCanonical(dst, elem); err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case map[string]any:
		names := make([]string, 0, len(v))
		for name := range v {
			names = append(names, name)
		}
		// RFC 8785 sorts the members by their names in UTF-16 code units.
		slices.SortFunc(names, func(a, b string) int {
			return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
		})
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
			if dst, err = appendCanonical(dst, v[name]); err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	}
	return nil, fmt.Errorf("%w: unexpected %T", ErrNotSignable, v)
}

// appendCanonicalString writes s as ECMAScript's JSON.stringify does: only
// the quotation mark, the reverse solidus and the control characters are
// escaped, the control characters as \b, \t, \n, \f, \r or \u00xx.
func appendCanonicalString(dst []byte, s string) ([]byte, error) {
	if !utf8.ValidString(s) {
		return nil, fmt.Errorf("%w: a string is not valid UTF-8", ErrNotSignable)
	}
	const digits = "0123456789abcdef"
	dst = append(dst, '"')
	for i := range len(s) {
		switch c := s[i]; {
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
			dst = append(dst, '\\', 'u', '0', '0', digits[c>>4], digits[c&0xf])
		default:
			dst = append(dst, c)
		}
	}
	return append(dst, '"'), nil
}

// appendCanonicalNumber writes f as ECMAScript's Number.prototype.toString
// does: the shortest digits that read back as f, in plain notation from 1e-6
// up to 1e21 and in exponent notation otherwise.
func appendCanonicalNumber(dst []byte, f float64) []byte {
	if f == 0 {
		return append(dst, '0') // and -0
	}
	if f < 0 {
		dst = append(dst, '-')
		f = -f
	}
	// d.ddde±x: the shortest digits, and the exponent of the first.
	mantissa, exponent, _ := strings.Cut(strconv.FormatFloat(f, 'e', -1, 64), "e")
	shortest := strings.Replace(mantissa, ".", "", 1)
	e, _ := strconv.Atoi(exponent)
	k, n := len(shortest), e+1 // f = 0.shortest × 10^n
	switch {
	case k <= n && n <= 21:
		dst = append(dst, shortest...)
		return append(dst, strings.Repeat("0", n-k)...)
	case 0 < n && n <= 21:
		dst = append(dst, shortest[:n]...)
		dst = append(dst, '.')
		return append(dst, shortest[n:]...)
	case -6 < n && n <= 0:
		dst = append(dst, "0."...)
		dst = append(dst, strings.Repeat("0", -n)...)
		return append(dst, shortest...)
	}
	dst = append(dst, shortest[0])
	if k > 1 {
		dst = append(dst, '.')
		dst = append(dst, shortest[1:]...)
	}
	dst = append(dst, 'e')
	if n-1 >= 0 {
		dst = append(dst, '+')
	}
	return strconv.AppendInt(dst, int64(n-1), 10)
}
