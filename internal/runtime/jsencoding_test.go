package runtime

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

// fromBase64 decodes as Uint8Array.fromBase64 of ECMAScript, the cases of
// its tests (test262, built-ins/Uint8Array/fromBase64).
func TestFromBase64(t *testing.T) {
	cases := []struct {
		in   string
		url  bool
		last lastChunkHandling
		want []byte
		err  bool
	}{
		{in: "", want: []byte{}},
		{in: "Zg==", want: []byte("f")},
		{in: "Zm8=", want: []byte("fo")},
		{in: "Zm9v", want: []byte("foo")},
		{in: "Zm9vYg==", want: []byte("foob")},
		{in: "Zg", want: []byte("f")},
		{in: "Zm8", want: []byte("fo")},
		{in: "Z", err: true},
		{in: "Zm9vY", err: true},
		{in: "Zg=", err: true},
		{in: "Z===", err: true},
		{in: "Zg==Zg==", err: true},
		{in: "Zm8==", err: true},
		{in: "Zg=a", err: true},
		{in: " Z g = = ", want: []byte("f")},
		{in: "Z\tg\n=\f=\r", want: []byte("f")},
		{in: "Zh==", want: []byte("f")},
		{in: "Zh==", last: chunkStrict, err: true},
		{in: "Zm9=", last: chunkStrict, err: true},
		{in: "Zg", last: chunkStrict, err: true},
		{in: "Zg==", last: chunkStrict, want: []byte("f")},
		{in: "Zm9vYg", last: chunkStopBeforePartial, want: []byte("foo")},
		{in: "Zm9vYg=", last: chunkStopBeforePartial, want: []byte("foo")},
		{in: "Zm9vYg==", last: chunkStopBeforePartial, want: []byte("foob")},
		{in: "Zm9vY", last: chunkStopBeforePartial, want: []byte("foo")},
		{in: "Zm9vYh==", last: chunkStopBeforePartial, want: []byte("foob")},
		{in: "-_8", url: true, want: []byte{0xfb, 0xff}},
		{in: "+/8", url: true, err: true},
		{in: "-_8", err: true},
		{in: "Zm9v\u00a0", err: true},
		{in: "Zm9v\u3000", err: true},
		{in: "Zm9v!", err: true},
	}
	for _, tc := range cases {
		got, err := fromBase64(tc.in, tc.url, tc.last)
		if tc.err {
			if !errors.Is(err, errBase64Syntax) {
				t.Errorf("%q: got %v %v, want a syntax error", tc.in, got, err)
			}
			continue
		}
		if err != nil || !bytes.Equal(got, tc.want) {
			t.Errorf("%q (url %v, %v): got %v %v, want %v", tc.in, tc.url, tc.last, got, err, tc.want)
		}
	}
}

// withoutSpace is s without its ASCII whitespace.
func withoutSpace(s string) string {
	return strings.Map(func(r rune) rune {
		if isASCIISpace(r) {
			return -1
		}
		return r
	}, s)
}

// FuzzFromBase64 holds fromBase64 to the decoders of Go: loose takes what
// StdEncoding takes with padding and RawStdEncoding without, strict what the
// strict StdEncoding takes, whatever ASCII whitespace there is.
func FuzzFromBase64(f *testing.F) {
	for _, seed := range []string{"", "Zg==", "Zm9v", "Zh==", "Zg", " Z g ", "Zg=a", "A===", "-_8", "Zm9vYg=", "é"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		bare := withoutSpace(s)
		loose, looseErr := fromBase64(s, false, chunkLoose)
		var want []byte
		var wantErr error
		if strings.Contains(bare, "=") {
			want, wantErr = base64.StdEncoding.DecodeString(bare)
		} else {
			want, wantErr = base64.RawStdEncoding.DecodeString(bare)
		}
		if (looseErr == nil) != (wantErr == nil) || looseErr == nil && !bytes.Equal(loose, want) {
			t.Fatalf("loose %q: got %v %v, Go %v %v", s, loose, looseErr, want, wantErr)
		}
		strict, err := fromBase64(s, false, chunkStrict)
		want, wantErr = base64.StdEncoding.Strict().DecodeString(bare)
		if (err == nil) != (wantErr == nil) || err == nil && !bytes.Equal(strict, want) {
			t.Fatalf("strict %q: got %v %v, Go %v %v", s, strict, err, want, wantErr)
		}
		if partial, err := fromBase64(s, false, chunkStopBeforePartial); err == nil && looseErr == nil && !bytes.HasPrefix(loose, partial) {
			t.Fatalf("stop-before-partial %q: got %v, loose %v", s, partial, loose)
		}
	})
}

// forgivingBase64 decodes as atob does (the forgiving-base64 decode of the
// WHATWG Infra standard).
func TestForgivingBase64(t *testing.T) {
	cases := []struct {
		in   string
		want []byte
		ok   bool
	}{
		{"", []byte{}, true},
		{"Zg==", []byte("f"), true},
		{"Zg=", nil, false},
		{"Zg", []byte("f"), true},
		{"Zh", []byte("f"), true},
		{" Z g = = ", []byte("f"), true},
		{"Zm9v", []byte("foo"), true},
		{"Zm9vY", nil, false},
		{"Zm9v===", nil, false},
		{"Z===", nil, false},
		{"Zg==Zg==", nil, false},
		{"-_8", nil, false},
		{"Zmé", nil, false},
		{"=Zg=", nil, false},
	}
	for _, tc := range cases {
		got, ok := forgivingBase64(tc.in)
		if ok != tc.ok || ok && !bytes.Equal(got, tc.want) {
			t.Errorf("%q: got %v %v, want %v %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// FuzzForgivingBase64 holds forgivingBase64 to the encoders of Go, padded
// or not, and never lets it fail on what they write.
func FuzzForgivingBase64(f *testing.F) {
	for _, seed := range []string{"", "f", "fo", "foo", "\x00\xff"} {
		f.Add([]byte(seed), "Zg==")
	}
	f.Fuzz(func(t *testing.T, raw []byte, s string) {
		for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding} {
			if got, ok := forgivingBase64(enc.EncodeToString(raw)); !ok || !bytes.Equal(got, raw) {
				t.Fatalf("%x: got %v %v", raw, got, ok)
			}
		}
		got, ok := forgivingBase64(s)
		bare := withoutSpace(s)
		if len(bare)%4 == 0 {
			bare = strings.TrimSuffix(bare, "=")
			bare = strings.TrimSuffix(bare, "=")
		}
		want, err := base64.RawStdEncoding.DecodeString(bare)
		if ok != (err == nil) || ok && !bytes.Equal(got, want) {
			t.Fatalf("%q: got %v %v, Go %v %v", s, got, ok, want, err)
		}
	})
}

// The UTF-8 decoder of TextDecoder replaces each maximal part of a sequence
// that is not UTF-8 by U+FFFD, or fails on it when it is fatal.
func TestUTF8Decoder(t *testing.T) {
	cases := []struct {
		in   []byte
		want string
	}{
		{[]byte("plain"), "plain"},
		{[]byte{0xC0, 0x80}, "\uFFFD\uFFFD"},
		{[]byte{0xE0, 0x80, 0x80}, "\uFFFD\uFFFD\uFFFD"},
		{[]byte{0xE2, 0x82, 0x41}, "\uFFFDA"},
		{[]byte{0xED, 0xA0, 0x80}, "\uFFFD\uFFFD\uFFFD"},
		{[]byte{0xF4, 0x90, 0x80, 0x80}, "\uFFFD\uFFFD\uFFFD\uFFFD"},
		{[]byte{0xF0, 0x9F, 0x98}, "\uFFFD"},
		{[]byte{0xF0, 0x9F, 0x98, 0x80}, "\U0001F600"},
		{[]byte{0xEF, 0xBB, 0xBF, 0xEF, 0xBB, 0xBF}, "\uFEFF"},
		{[]byte{0x80, 0xBF}, "\uFFFD\uFFFD"},
		{[]byte{0xF5}, "\uFFFD"},
	}
	for _, tc := range cases {
		got, err := newUTF8Decoder(false, false).decode(tc.in, false)
		if err != nil || got != tc.want {
			t.Errorf("% x: got %q %v, want %q", tc.in, got, err, tc.want)
		}
		if _, err := newUTF8Decoder(true, false).decode(tc.in, false); (err == nil) != utf8.Valid(tc.in) {
			t.Errorf("% x: fatal decoding: %v", tc.in, err)
		}
	}
}

// FuzzUTF8Decoder holds the decoder to the definition of UTF-8 Go has: it
// fails fatally on exactly what Go does not take as UTF-8, decodes what Go
// takes as Go does, always writes UTF-8, and decodes a stream cut anywhere
// as it decodes the whole.
func FuzzUTF8Decoder(f *testing.F) {
	for _, seed := range [][]byte{nil, []byte("héllo"), {0xE2, 0x9C, 0x93}, {0xFF}, {0xEF, 0xBB, 0xBF, 'x'}, {0xF0, 0x9F}} {
		f.Add(seed, uint8(1))
	}
	f.Fuzz(func(t *testing.T, in []byte, cut uint8) {
		whole, err := newUTF8Decoder(false, true).decode(in, false)
		if err != nil || !utf8.ValidString(whole) {
			t.Fatalf("% x: %q %v", in, whole, err)
		}
		if utf8.Valid(in) && whole != string(in) {
			t.Fatalf("% x: got %q", in, whole)
		}
		if _, err := newUTF8Decoder(true, true).decode(in, false); (err == nil) != utf8.Valid(in) {
			t.Fatalf("% x: fatal decoding: %v", in, err)
		}
		k := int(cut)
		if k > len(in) {
			k = len(in)
		}
		d := newUTF8Decoder(false, false)
		first, err1 := d.decode(in[:k], true)
		rest, err2 := d.decode(in[k:], false)
		once, _ := newUTF8Decoder(false, false).decode(in, false)
		if err1 != nil || err2 != nil || first+rest != once {
			t.Fatalf("% x cut at %d: %q + %q, want %q", in, k, first, rest, once)
		}
	})
}
