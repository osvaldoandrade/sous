package signing

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestPayloadLayout(t *testing.T) {
	got := Payload("k1", []byte{0xaa, 0xbb}, "t", "ns", "fn", []byte{0xcc})
	want := []byte("cs.bundle.signature.v2\x00")
	for _, field := range [][]byte{[]byte("k1"), {0xaa, 0xbb}, []byte("t"), []byte("ns"), []byte("fn"), {0xcc}} {
		want = append(want, 0, 0, 0, byte(len(field)))
		want = append(want, field...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got  %x\nwant %x", got, want)
	}
}

// Every field takes part in the payload, and the length prefixes keep a byte
// from moving from one field to the next.
func TestPayloadFieldSeparation(t *testing.T) {
	sha, digest := []byte{0xaa, 0xbb}, []byte{0xcc}
	baseline := Payload("k1", sha, "t_abc", "ns", "fn", digest)
	variants := []struct {
		name    string
		payload []byte
	}{
		{"key", Payload("k2", sha, "t_abc", "ns", "fn", digest)},
		{"bundle", Payload("k1", []byte{0xff}, "t_abc", "ns", "fn", digest)},
		{"tenant", Payload("k1", sha, "t_xyz", "ns", "fn", digest)},
		{"namespace", Payload("k1", sha, "t_abc", "ns2", "fn", digest)},
		{"function", Payload("k1", sha, "t_abc", "ns", "fn2", digest)},
		{"configuration", Payload("k1", sha, "t_abc", "ns", "fn", []byte{0xcd})},
		{"a byte moved between fields", Payload("k1", sha, "t_ab", "cns", "fn", digest)},
	}
	for _, v := range variants {
		if bytes.Equal(baseline, v.payload) {
			t.Errorf("another %s gives the same payload", v.name)
		}
	}
}

func TestVersionPayload(t *testing.T) {
	sha := sha256.Sum256([]byte("bundle"))
	digest := mustDigest(t, goldenConfig())
	got, err := VersionPayload("kid_1", hex.EncodeToString(sha[:]), "t", "n", "f", goldenConfig())
	if err != nil {
		t.Fatal(err)
	}
	if want := Payload("kid_1", sha[:], "t", "n", "f", digest[:]); !bytes.Equal(got, want) {
		t.Fatalf("got %x, want %x", got, want)
	}
	for _, bad := range []string{"not-hex", "abcd", strings.Repeat("0", 66)} {
		if _, err := VersionPayload("kid_1", bad, "t", "n", "f", goldenConfig()); !errors.Is(err, ErrInvalidBundleSHA) {
			t.Errorf("sha %q: %v, want %v", bad, err, ErrInvalidBundleSHA)
		}
	}
}

// The signature of the example of wiki/Managing-Functions-Signing-and-SBOM.md:
// Ed25519 signatures are deterministic, so a signer in any language can check
// its payload against this one.
func TestSignatureGolden(t *testing.T) {
	seed := bytes.Repeat([]byte{0x01}, ed25519.SeedSize)
	private := ed25519.NewKeyFromSeed(seed)
	sha := sha256.Sum256([]byte("example bundle"))
	payload, err := VersionPayload("kid_0123456789ab", hex.EncodeToString(sha[:]), "acme-dev", "payments", "reconcile", goldenConfig())
	if err != nil {
		t.Fatal(err)
	}
	const wantPayloadSHA = "2a6f7b9fdd68d36b5f5d4c4b8430022197b16d77c5880be17266cce55f603d16"
	const wantHeader = "kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg=="
	if got := sha256.Sum256(payload); hex.EncodeToString(got[:]) != wantPayloadSHA {
		t.Errorf("sha256 of the payload %x, want %s", got, wantPayloadSHA)
	}
	if got := Header("kid_0123456789ab", Sign(payload, private)); got != wantHeader {
		t.Errorf("header %s, want %s", got, wantHeader)
	}
}

func TestSignVerifyOverPayload(t *testing.T) {
	pair := Generate()
	sha := sha256.Sum256([]byte("bundle"))
	payload, err := VersionPayload("kid_1", hex.EncodeToString(sha[:]), "t_abc123", "ns1", "fn1", goldenConfig())
	if err != nil {
		t.Fatal(err)
	}
	sig := Sign(payload, pair.Private)
	if !Verify(payload, sig, pair.Public) {
		t.Fatal("Verify failed on the payload it signed")
	}
	other := goldenConfig()
	other.TimeoutMS++
	otherPayload, err := VersionPayload("kid_1", hex.EncodeToString(sha[:]), "t_abc123", "ns1", "fn1", other)
	if err != nil {
		t.Fatal(err)
	}
	if Verify(otherPayload, sig, pair.Public) {
		t.Fatal("Verify accepted the signature for another configuration")
	}
}

func TestParseHeader(t *testing.T) {
	sig := []byte{0xfb, 0xff, 0x01, 0x02, 0x03}
	valid := map[string]string{
		"standard":          "kid_1:" + base64.StdEncoding.EncodeToString(sig),
		"standard unpadded": "kid_1:" + base64.RawStdEncoding.EncodeToString(sig),
		"URL-safe":          "kid_1:" + base64.URLEncoding.EncodeToString(sig),
		"URL-safe unpadded": "kid_1:" + base64.RawURLEncoding.EncodeToString(sig),
		"spaces around":     "  kid_1:" + base64.StdEncoding.EncodeToString(sig) + " ",
		"Header":            Header("kid_1", sig),
	}
	for name, value := range valid {
		kid, got, err := ParseHeader(value)
		if err != nil || kid != "kid_1" || !bytes.Equal(got, sig) {
			t.Errorf("%s %q: kid %q, sig %x, err %v", name, value, kid, got, err)
		}
	}
	invalid := map[string]string{
		"no key id":         base64.StdEncoding.EncodeToString(sig),
		"empty key id":      ":" + base64.StdEncoding.EncodeToString(sig),
		"key id with slash": "kid/1:" + base64.StdEncoding.EncodeToString(sig),
		"long key id":       strings.Repeat("k", 65) + ":" + base64.StdEncoding.EncodeToString(sig),
		"not base64":        "kid_1:not!base64@@",
		"empty":             "",
	}
	for name, value := range invalid {
		if _, _, err := ParseHeader(value); !errors.Is(err, ErrMalformedHeader) {
			t.Errorf("%s %q: %v, want %v", name, value, err, ErrMalformedHeader)
		}
	}
}
