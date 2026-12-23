package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// wikiRequest is the example of wiki/Managing-Functions-Signing-and-SBOM.md,
// section "The configuration digest".
func wikiRequest(t *testing.T) SignRequest {
	t.Helper()
	var cfg api.VersionConfig
	err := json.Unmarshal([]byte(`{"timeout_ms": 5000, "memory_mb": 128, "max_concurrency": 4,
 "env": {"MODE": "prod", "GREETING": "olá <world>"},
 "capabilities": {"kv": {"prefixes": ["ctr:"], "ops": ["get", "set"]},
                  "codeq": {"publish_topics": ["jobs.*"]},
                  "http": {"allow_hosts": ["api.example.com"], "timeout_ms": 2500}},
 "authz": {"invoke_http_roles": ["cs:function:invoke:http"]},
 "secrets": ["DB_URL=vault/payments#url"]}`), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	return SignRequest{
		Tenant: "acme-dev", Namespace: "payments", Function: "reconcile",
		Draft:  api.DraftUploaded{SHA256: "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec"},
		Config: cfg,
	}
}

const (
	wikiKID       = "kid_0123456789ab"
	wikiCanonical = `{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},"capabilities":{"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},"env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}`
	wikiDigest    = "acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177"
	wikiPayload   = "2a6f7b9fdd68d36b5f5d4c4b8430022197b16d77c5880be17266cce55f603d16"
	wikiHeader    = "kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg=="
)

// wikiSeed is the seed of the key of the example: 32 bytes of 0x01.
func wikiSeed() []byte { return bytes.Repeat([]byte{1}, ed25519.SeedSize) }

func TestTheExampleOfTheWiki(t *testing.T) {
	req := wikiRequest(t)
	canonical, err := canonicalConfig(req.Config)
	if err != nil {
		t.Fatal(err)
	}
	if string(canonical) != wikiCanonical {
		t.Errorf("canonical form\n%s\nwant\n%s", canonical, wikiCanonical)
	}
	if digest := sha256.Sum256(canonical); hex.EncodeToString(digest[:]) != wikiDigest {
		t.Errorf("digest %x", digest)
	}
	payload, err := SigningPayload(wikiKID, req)
	if err != nil {
		t.Fatal(err)
	}
	if sum := sha256.Sum256(payload); hex.EncodeToString(sum[:]) != wikiPayload {
		t.Errorf("payload sha256 %x", sum)
	}
	// The seed and the 64-byte key that SigningKeys.Rotate returns sign alike.
	for name, key := range map[string]ed25519.PrivateKey{
		"the seed":        wikiSeed(),
		"the 64-byte key": ed25519.NewKeyFromSeed(wikiSeed()),
	} {
		header, err := Ed25519Signer(wikiKID, key)(context.Background(), req)
		if err != nil || header != wikiHeader {
			t.Errorf("with %s: header %q, %v", name, header, err)
		}
	}
}

// The key of a rotation, as the answer of SigningKeys.Rotate carries it,
// signs what the server verifies.
func TestTheKeyOfARotationSigns(t *testing.T) {
	pair := signing.Generate()
	raw, err := json.Marshal(api.RotatedSigningKey{KID: "kid_a", Algorithm: "ed25519", PublicKey: pair.Public, PrivateKey: pair.Private})
	if err != nil {
		t.Fatal(err)
	}
	var rotated api.RotatedSigningKey
	if err := json.Unmarshal(raw, &rotated); err != nil {
		t.Fatal(err)
	}
	if len(rotated.PrivateKey) != ed25519.PrivateKeySize {
		t.Fatalf("the rotation answers a private key of %d bytes", len(rotated.PrivateKey))
	}
	req := wikiRequest(t)
	header, err := Ed25519Signer(rotated.KID, rotated.PrivateKey)(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	kid, sig, err := signing.ParseHeader(header)
	if err != nil || kid != "kid_a" {
		t.Fatalf("header %q: %v", header, err)
	}
	payload, err := signing.VersionPayload(kid, req.Draft.SHA256, req.Tenant, req.Namespace, req.Function, domainConfig(req.Config))
	if err != nil {
		t.Fatal(err)
	}
	if !signing.Verify(payload, sig, rotated.PublicKey) {
		t.Fatal("the server does not verify the signature")
	}
}

func TestWhatCannotBeSigned(t *testing.T) {
	good := wikiRequest(t)
	badSHA := good
	badSHA.Draft.SHA256 = "abc"
	notANumber := good
	notANumber.Config.Capabilities = map[string]any{"http": map[string]any{"timeout_ms": math.NaN()}}
	for _, tc := range []struct {
		name string
		kid  string
		key  ed25519.PrivateKey
		req  SignRequest
	}{
		{"an empty key id", "", wikiSeed(), good},
		{"a key id with a colon", "kid:1", wikiSeed(), good},
		{"a key id too long", strings.Repeat("k", 65), wikiSeed(), good},
		{"a bundle digest that is not sha256", wikiKID, wikiSeed(), badSHA},
		{"a number that is not one", wikiKID, wikiSeed(), notANumber},
		{"a key of 31 bytes", wikiKID, wikiSeed()[:31], good},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Ed25519Signer(tc.kid, tc.key)(context.Background(), tc.req); !errors.Is(err, ErrNotSignable) {
				t.Errorf("error %v", err)
			}
		})
	}
}

// ECMAScript writes these numbers so, and so must the canonical form.
func TestCanonicalNumbers(t *testing.T) {
	for f, want := range map[float64]string{
		0: "0", math.Copysign(0, -1): "0", 1: "1", -1: "-1", 4.5: "4.5", 0.1: "0.1", 2500: "2500",
		1e20: "100000000000000000000", 1e21: "1e+21", 1.5e300: "1.5e+300",
		0.000001: "0.000001", 1e-7: "1e-7", 123.456: "123.456", 5e-324: "5e-324",
		math.MaxFloat64: "1.7976931348623157e+308", 9007199254740993: "9007199254740992",
	} {
		if got := string(appendCanonicalNumber(nil, f)); got != want {
			t.Errorf("%v: %s, want %s", f, got, want)
		}
	}
}

// The canonical form names every field of api.VersionConfig: a field added to
// the configuration must be added to what a signature covers.
func TestTheCanonicalFormCoversEveryField(t *testing.T) {
	names := func(typ reflect.Type) []string {
		var out []string
		for i := range typ.NumField() {
			name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			out = append(out, name)
		}
		slices.Sort(out)
		return out
	}
	if a, c := names(reflect.TypeFor[api.VersionConfig]()), names(reflect.TypeFor[canonicalVersionConfig]()); !slices.Equal(a, c) {
		t.Errorf("api.VersionConfig has %v, the canonical form %v", a, c)
	}
	if a, c := names(reflect.TypeFor[api.VersionAuthz]()), names(reflect.TypeFor[canonicalAuthz]()); !slices.Equal(a, c) {
		t.Errorf("api.VersionAuthz has %v, the canonical form %v", a, c)
	}
}

// A configuration with a sampling policy has, in every SDK, the digest that
// internal/signing pins for it; one without has the digest it had before
// versions had a sampling policy.
func TestTheCanonicalFormNamesTheSamplingWhenThereIsOne(t *testing.T) {
	cfg := wikiRequest(t).Config
	cfg.Sampling = &api.SamplingPolicy{Mode: api.SamplingTail, TailOnError: true, TailOnSlowMs: 250}
	canonical, err := canonicalConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const want = "62a6123ad62829dd4d6d45ff5b7ea8cfd3fe72a94f7e9e711c64662523235220"
	if got := sha256.Sum256(canonical); hex.EncodeToString(got[:]) != want {
		t.Fatalf("digest %x of %s, want %s", got, canonical, want)
	}
}

// domainConfig is cfg as the server holds it.
func domainConfig(cfg api.VersionConfig) domain.VersionConfig {
	return domain.VersionConfig{
		TimeoutMS: cfg.TimeoutMS, MemoryMB: cfg.MemoryMB, MaxConcurrency: cfg.MaxConcurrency,
		Env: cfg.Env, Capabilities: cfg.Capabilities, Secrets: cfg.Secrets, Durability: cfg.Durability, Logs: cfg.Logs,
		Sampling: domainSampling(cfg.Sampling),
		Authz: domain.VersionAuthz{
			InvokeHTTPRoles: cfg.Authz.InvokeHTTPRoles, InvokeScheduleRoles: cfg.Authz.InvokeScheduleRoles,
			InvokeCadenceRoles: cfg.Authz.InvokeCadenceRoles,
		},
	}
}

func domainSampling(p *api.SamplingPolicy) *domain.SamplingPolicy {
	if p == nil {
		return nil
	}
	return &domain.SamplingPolicy{
		Mode: p.Mode, HeadPerMinute: p.HeadPerMinute, TailOnError: p.TailOnError,
		TailOnSlowMs: p.TailOnSlowMs, Probability: p.Probability,
	}
}

// The client writes the payload the server writes, for any configuration:
// the server's own code is the reference.
func FuzzThePayloadIsTheServers(f *testing.F) {
	f.Add("MODE", "olá <world>", "ctr:", "jobs.*", 2500.0, 5000, "role:app", "DB=vault/x#y", "acme")
	f.Add("", "", "", "", 0.0, 0, "", "", "t")
	f.Add(" ", "\x01\"\\", "é", "\U0001F600", 1e21, -1, "a\u0000b", "", "x")
	f.Add("b", "a", "דּ", "\U0001d11e", 1e-7, 1<<31, "r", "s", "n")
	f.Fuzz(func(t *testing.T, envKey, envValue, prefix, topic string, number float64, limit int, role, secret, tenant string) {
		cfg := api.VersionConfig{
			TimeoutMS: limit, MemoryMB: limit / 2,
			Env: map[string]string{envKey: envValue, "Z" + envKey: prefix},
			Capabilities: map[string]any{
				"kv":                 map[string]any{"prefixes": []string{prefix}, "ops": nil},
				"codeq":              map[string]any{"publish_topics": []any{topic, number, true, nil}},
				prefix:               map[string]any{topic: number},
				"http":               map[string]any{"allow_hosts": []string{}, "timeout_ms": number},
				"\U0001F600" + topic: envValue,
			},
			Authz:   api.VersionAuthz{InvokeHTTPRoles: []string{role}},
			Secrets: []string{secret},
			// The durabilities there are, and one there is not.
			Durability: [...]string{"", api.DurabilitySync, api.DurabilityAsync, topic}[uint(limit)%4],
			// The ways of writing logs there are, and one there is not.
			Logs: [...]string{"", api.LogsEnd, api.LogsLive, topic, prefix}[uint(limit/4)%5],
		}
		// No sampling, or one with what the fuzzer gives.
		if limit%3 != 0 {
			cfg.Sampling = &api.SamplingPolicy{
				Mode: topic, HeadPerMinute: limit, TailOnError: limit%2 == 0, TailOnSlowMs: -limit, Probability: number,
			}
		}
		ours, ourErr := canonicalConfig(cfg)
		theirs, theirErr := signing.CanonicalConfigJSON(domainConfig(cfg))
		if (ourErr == nil) != (theirErr == nil) {
			t.Fatalf("errors differ: %v and %v", ourErr, theirErr)
		}
		if ourErr != nil {
			return
		}
		if !bytes.Equal(ours, theirs) {
			t.Fatalf("canonical forms differ:\n%s\n%s", ours, theirs)
		}
		req := SignRequest{Tenant: tenant, Namespace: "payments", Function: envKey, Draft: wikiRequest(t).Draft, Config: cfg}
		payload, err := SigningPayload(wikiKID, req)
		if err != nil {
			t.Fatal(err)
		}
		reference, err := signing.VersionPayload(wikiKID, req.Draft.SHA256, req.Tenant, req.Namespace, req.Function, domainConfig(cfg))
		if err != nil || !bytes.Equal(payload, reference) {
			t.Fatalf("payloads differ: %v", err)
		}
	})
}
