package runtime

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// The decoders of the helpers of cs-js (bind_encoding.go), each as its
// standard defines it, so that a function that uses them behaves as it
// would in other JavaScript runtimes.

// errBase64Syntax is what fromBase64 fails with: text that is not base64 as
// the call takes it. Uint8Array.fromBase64 throws a SyntaxError for it.
var errBase64Syntax = errors.New("the string is not base64")

// errNotUTF8 is what a fatal TextDecoder fails with.
var errNotUTF8 = errors.New("the encoded data was not valid for encoding utf-8")

// lastChunkHandling is what Uint8Array.fromBase64 does with the last chunk
// of its text, when that chunk has fewer than four characters.
type lastChunkHandling int

const (
	// chunkLoose decodes a last chunk of two or three characters with or
	// without its padding, whatever its spare bits hold.
	chunkLoose lastChunkHandling = iota
	// chunkStrict takes a last chunk only with its padding, and with spare
	// bits that are zero.
	chunkStrict
	// chunkStopBeforePartial leaves out a last chunk without its padding.
	chunkStopBeforePartial
)

// isASCIISpace reports whether r is ASCII whitespace as the Infra standard
// of WHATWG defines it, which both base64 decoders skip.
func isASCIISpace(r rune) bool {
	return r == '\t' || r == '\n' || r == '\f' || r == '\r' || r == ' '
}

// base64Value is the value of c in the alphabet of base64, or of base64url
// when url is set.
func base64Value(c byte, url bool) (byte, bool) {
	switch {
	case c >= 'A' && c <= 'Z':
		return c - 'A', true
	case c >= 'a' && c <= 'z':
		return c - 'a' + 26, true
	case c >= '0' && c <= '9':
		return c - '0' + 52, true
	case c == '+' && !url, c == '-' && url:
		return 62, true
	case c == '/' && !url, c == '_' && url:
		return 63, true
	}
	return 0, false
}

// base64Failure is errBase64Syntax, saying what is wrong.
func base64Failure(what string) error {
	return fmt.Errorf("%w: %s", errBase64Syntax, what)
}

// fromBase64 decodes s as Uint8Array.fromBase64 does (ECMAScript, the
// FromBase64 operation of the arraybuffer-base64 proposal): ASCII whitespace
// is skipped anywhere, the alphabet is base64, or base64url when url is set,
// and last says what to do with a last chunk of fewer than four
// characters.
func fromBase64(s string, url bool, last lastChunkHandling) ([]byte, error) {
	out := make([]byte, 0, len(s)*3/4)
	var chunk [4]byte
	n := 0
	for i := 0; ; {
		i = skipASCIISpace(s, i)
		if i == len(s) {
			if n == 0 || last == chunkStopBeforePartial {
				return out, nil
			}
			if last == chunkStrict {
				return nil, base64Failure("the last chunk has no padding")
			}
			if n == 1 {
				return nil, base64Failure("a lone character ends the string")
			}
			return decodeChunk(out, chunk[:n], false)
		}
		c := s[i]
		i++
		if c == '=' {
			return paddedChunk(s, i, out, chunk[:n], last)
		}
		v, ok := base64Value(c, url)
		if !ok {
			return nil, base64Failure(fmt.Sprintf("%q is not a character of the alphabet", c))
		}
		chunk[n] = v
		n++
		if n == 4 {
			out = append(out, chunk[0]<<2|chunk[1]>>4, chunk[1]<<4|chunk[2]>>2, chunk[2]<<6|chunk[3])
			n = 0
		}
	}
}

// paddedChunk ends fromBase64 at the padding of chunk, which starts before
// s[i].
func paddedChunk(s string, i int, out, chunk []byte, last lastChunkHandling) ([]byte, error) {
	if len(chunk) < 2 {
		return nil, base64Failure("padding where a chunk has fewer than two characters")
	}
	i = skipASCIISpace(s, i)
	if len(chunk) == 2 {
		if i == len(s) {
			if last == chunkStopBeforePartial {
				return out, nil
			}
			return nil, base64Failure("the padding is cut short")
		}
		if s[i] == '=' {
			i = skipASCIISpace(s, i+1)
		}
	}
	if i < len(s) {
		return nil, base64Failure("characters after the padding")
	}
	return decodeChunk(out, chunk, last == chunkStrict)
}

// decodeChunk appends the bytes of a chunk of two or three characters to
// out. strictBits refuses spare bits that are not zero.
func decodeChunk(out, chunk []byte, strictBits bool) ([]byte, error) {
	var spare byte
	if len(chunk) == 2 {
		out = append(out, chunk[0]<<2|chunk[1]>>4)
		spare = chunk[1] & 0x0F
	} else {
		out = append(out, chunk[0]<<2|chunk[1]>>4, chunk[1]<<4|chunk[2]>>2)
		spare = chunk[2] & 0x03
	}
	if strictBits && spare != 0 {
		return nil, base64Failure("the spare bits of the last chunk are not zero")
	}
	return out, nil
}

// skipASCIISpace returns the index of the first byte of s from i on that is
// not ASCII whitespace, or len(s).
func skipASCIISpace(s string, i int) int {
	for i < len(s) && isASCIISpace(rune(s[i])) {
		i++
	}
	return i
}

// forgivingBase64 decodes s as atob does (the forgiving-base64 decode of the
// Infra standard of WHATWG): ASCII whitespace is skipped, the padding may be
// left out, and spare bits are ignored. It reports whether s is base64.
func forgivingBase64(s string) ([]byte, bool) {
	data := make([]byte, 0, len(s))
	for i := range len(s) {
		if !isASCIISpace(rune(s[i])) {
			data = append(data, s[i])
		}
	}
	if len(data)%4 == 0 {
		for range 2 {
			if len(data) > 0 && data[len(data)-1] == '=' {
				data = data[:len(data)-1]
			}
		}
	}
	if len(data)%4 == 1 {
		return nil, false
	}
	for _, c := range data {
		if _, ok := base64Value(c, false); !ok {
			return nil, false
		}
	}
	out, err := base64.RawStdEncoding.DecodeString(string(data))
	return out, err == nil
}

// latin1Text is data as a string of bytes, each a character from U+0000 to
// U+00FF, as atob answers.
func latin1Text(data []byte) string {
	var b strings.Builder
	b.Grow(len(data))
	for _, c := range data {
		b.WriteRune(rune(c))
	}
	return b.String()
}

// latin1Bytes is the bytes of s, a string of bytes, as btoa takes it, and
// whether every character of s is one.
func latin1Bytes(s string) ([]byte, bool) {
	out := make([]byte, 0, len(s))
	for _, r := range s {
		if r < 0 || r > 0xFF {
			return nil, false
		}
		out = append(out, byte(r&0xFF))
	}
	return out, true
}

// utf8Decoder decodes UTF-8 as the decoder of the Encoding standard of
// WHATWG does for TextDecoder: each maximal part of a sequence that is not
// UTF-8 becomes U+FFFD, or fails the decoding when it is fatal; a byte order
// mark at the start of a stream is left out unless ignoreBOM is set; and a
// stream may be decoded in parts, a sequence cut between them kept for the
// next.
type utf8Decoder struct {
	fatal, ignoreBOM bool
	// streaming is set while a stream goes on: the last call asked for
	// more to come.
	streaming bool
	// bomSeen is set once the start of the stream was decoded.
	bomSeen bool
	// The sequence being decoded: its code point so far, how many bytes it
	// needs and has, and the range of its next byte.
	codePoint    rune
	needed, seen int
	lower, upper byte
}

// newUTF8Decoder returns a decoder that fails on what is not UTF-8 when
// fatal, and keeps a byte order mark when ignoreBOM.
func newUTF8Decoder(fatal, ignoreBOM bool) *utf8Decoder {
	d := &utf8Decoder{fatal: fatal, ignoreBOM: ignoreBOM}
	d.reset()
	return d
}

// reset starts a stream again.
func (d *utf8Decoder) reset() {
	d.streaming, d.bomSeen = false, false
	d.resetSequence()
}

func (d *utf8Decoder) resetSequence() {
	d.codePoint, d.needed, d.seen = 0, 0, 0
	d.lower, d.upper = 0x80, 0xBF
}

// decode decodes in, the next part of the stream when the call before asked
// for more, and the start of one otherwise. stream asks for more: a
// sequence that in cuts short waits for the next call instead of being
// decoded as an error.
func (d *utf8Decoder) decode(in []byte, stream bool) (string, error) {
	if !d.streaming {
		d.reset()
	}
	d.streaming = stream
	var b strings.Builder
	b.Grow(len(in))
	emit := func(r rune) {
		if !d.ignoreBOM && !d.bomSeen {
			d.bomSeen = true
			if r == 0xFEFF {
				return
			}
		}
		b.WriteRune(r)
	}
	failed := func() error {
		if d.fatal {
			d.reset()
			return errNotUTF8
		}
		emit(0xFFFD)
		return nil
	}
	for i := 0; i < len(in); i++ {
		c := in[i]
		if d.needed == 0 {
			if !d.start(c, emit) {
				if err := failed(); err != nil {
					return "", err
				}
			}
			continue
		}
		if c < d.lower || c > d.upper {
			d.resetSequence()
			i-- // the byte may start a sequence of its own
			if err := failed(); err != nil {
				return "", err
			}
			continue
		}
		d.lower, d.upper = 0x80, 0xBF
		d.codePoint = d.codePoint<<6 | rune(c&0x3F)
		d.seen++
		if d.seen == d.needed {
			emit(d.codePoint)
			d.resetSequence()
		}
	}
	if !stream && d.needed != 0 {
		d.resetSequence()
		if err := failed(); err != nil {
			return "", err
		}
	}
	return b.String(), nil
}

// start takes c, the first byte of a sequence: it emits an ASCII character,
// starts a longer sequence, or reports that c starts none.
func (d *utf8Decoder) start(c byte, emit func(rune)) bool {
	switch {
	case c <= 0x7F:
		emit(rune(c))
	case c >= 0xC2 && c <= 0xDF:
		d.needed, d.codePoint = 1, rune(c&0x1F)
	case c >= 0xE0 && c <= 0xEF:
		if c == 0xE0 {
			d.lower = 0xA0
		}
		if c == 0xED {
			d.upper = 0x9F
		}
		d.needed, d.codePoint = 2, rune(c&0x0F)
	case c >= 0xF0 && c <= 0xF4:
		if c == 0xF0 {
			d.lower = 0x90
		}
		if c == 0xF4 {
			d.upper = 0x8F
		}
		d.needed, d.codePoint = 3, rune(c&0x07)
	default:
		return false
	}
	return true
}
