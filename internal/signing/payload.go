package signing

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// payloadMagic opens every signed payload. A new layout gets a new magic, so
// a signature made for one layout never verifies under another.
const payloadMagic = "cs.bundle.signature.v2\x00"

// ErrInvalidBundleSHA is the cause of the error of a bundle sha256 that is
// not 64 hex digits.
var ErrInvalidBundleSHA = errors.New("signing: the bundle sha256 is not 64 hex digits")

// Payload returns the bytes a publish signature signs. The layout is a
// concatenation, without separators, of
//
//	"cs.bundle.signature.v2\x00"                       (23 bytes)
//	uint32_be(len(kid))          | kid                  (utf-8)
//	uint32_be(len(bundleSHA))    | bundleSHA            (32 raw bytes)
//	uint32_be(len(tenant))       | tenant               (utf-8)
//	uint32_be(len(namespace))    | namespace            (utf-8)
//	uint32_be(len(function))     | function             (utf-8)
//	uint32_be(len(configDigest)) | configDigest         (32 raw bytes)
//
// kid is the id of the key that signs; configDigest is ConfigDigest of the
// configuration the version runs with. The length prefixes keep fields from
// running into each other, so no two different tuples share a payload.
func Payload(kid string, bundleSHA []byte, tenant, namespace, function string, configDigest []byte) []byte {
	size := len(payloadMagic) + 6*4 + len(kid) + len(bundleSHA) + len(tenant) + len(namespace) + len(function) + len(configDigest)
	out := make([]byte, 0, size)
	out = append(out, payloadMagic...)
	out = appendLenPrefixed(out, []byte(kid))
	out = appendLenPrefixed(out, bundleSHA)
	out = appendLenPrefixed(out, []byte(tenant))
	out = appendLenPrefixed(out, []byte(namespace))
	out = appendLenPrefixed(out, []byte(function))
	out = appendLenPrefixed(out, configDigest)
	return out
}

// VersionPayload returns the Payload of a version of tenant/namespace/function
// whose bundle has the hex sha256 bundleSHAHex and whose configuration is cfg,
// signed with the key kid.
func VersionPayload(kid, bundleSHAHex, tenant, namespace, function string, cfg domain.VersionConfig) ([]byte, error) {
	sha, err := hex.DecodeString(bundleSHAHex)
	if err != nil || len(sha) != sha256.Size {
		return nil, fmt.Errorf("%w: %q", ErrInvalidBundleSHA, bundleSHAHex)
	}
	digest, err := ConfigDigest(cfg)
	if err != nil {
		return nil, err
	}
	return Payload(kid, sha, tenant, namespace, function, digest[:]), nil
}

// appendLenPrefixed appends src to dst after its length as 4 big-endian
// bytes.
func appendLenPrefixed(dst, src []byte) []byte {
	var hdr [4]byte
	// Each field is a key id, a name or a digest, a few hundred bytes at
	// most, so its length fits 32 bits.
	binary.BigEndian.PutUint32(hdr[:], uint32(len(src))) //nolint:gosec // G115: the fields are names and digests, far below 4 GiB.
	dst = append(dst, hdr[:]...)
	return append(dst, src...)
}

// ErrMalformedHeader is the cause of the error of an X-CS-Signature header
// that is not <kid>:<base64 signature>.
var ErrMalformedHeader = errors.New("signing: X-CS-Signature must be <kid>:<base64 signature>")

// Header returns the value of the X-CS-Signature header of a publish: the id
// of the key, a colon, and the signature in standard base64.
func Header(kid string, sig []byte) string {
	return kid + ":" + base64.StdEncoding.EncodeToString(sig)
}

// ParseHeader reads the value of an X-CS-Signature header. The signature may
// be in standard or URL-safe base64, with or without padding.
func ParseHeader(value string) (kid string, sig []byte, err error) {
	kid, encoded, found := strings.Cut(strings.TrimSpace(value), ":")
	if !found || !validKID(kid) {
		return "", nil, ErrMalformedHeader
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if sig, err := enc.DecodeString(encoded); err == nil {
			return kid, sig, nil
		}
	}
	return "", nil, fmt.Errorf("%w: the signature is not base64", ErrMalformedHeader)
}

// validKID reports whether kid could be a key id: 1 to 64 letters, digits,
// '_' or '-'. The control plane makes ids of the form kid_<12 hex digits>.
func validKID(kid string) bool {
	if kid == "" || len(kid) > 64 {
		return false
	}
	for _, c := range kid {
		if !kidRune(c) {
			return false
		}
	}
	return true
}

// kidRune reports whether c may appear in a key id: an ASCII letter or digit,
// '_' or '-'.
func kidRune(c rune) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}
