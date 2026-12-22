package python

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

// What writeFrame writes, frameReader reads back, one frame after another,
// and the bridge ends cleanly between two frames.
func TestFramesComeBackAsTheyWereWritten(t *testing.T) {
	payloads := [][]byte{[]byte(`{"type":"ready"}`), {}, bytes.Repeat([]byte("x"), 100_000), []byte(`{"type":"log"}`)}
	var wire bytes.Buffer
	for _, p := range payloads {
		if err := writeFrame(&wire, p); err != nil {
			t.Fatal(err)
		}
	}
	frames := newFrameReader(&wire, maxFrameBytes)
	for i, want := range payloads {
		got, err := frames.next()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("frame %d: %d bytes, %v; want %d bytes", i, len(got), err, len(want))
		}
	}
	if _, err := frames.next(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last frame: %v, want io.EOF", err)
	}
}

// A frame larger than the reader takes is refused from its header, before
// its bytes are read or held; a bridge that ends inside a frame says so.
func TestAFrameOutOfBoundsIsRefused(t *testing.T) {
	header := func(n uint32) []byte {
		return binary.BigEndian.AppendUint32(nil, n)
	}
	for name, tc := range map[string]struct {
		wire []byte
		want error
	}{
		"larger than the limit":           {header(1025), errFrameTooLarge},
		"the largest length there is":     {header(^uint32(0)), errFrameTooLarge},
		"cut in its header":               {[]byte{0, 0}, errFrameCut},
		"cut in its payload":              {append(header(10), "abc"...), errFrameCut},
		"announced and never sent at all": {header(3), errFrameCut},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newFrameReader(bytes.NewReader(tc.wire), 1024).next()
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

// A frame at the limit is read; the limit is what a reader is given.
func TestAFrameAtTheLimitIsRead(t *testing.T) {
	var wire bytes.Buffer
	if err := writeFrame(&wire, bytes.Repeat([]byte("a"), 1024)); err != nil {
		t.Fatal(err)
	}
	if got, err := newFrameReader(&wire, 1024).next(); err != nil || len(got) != 1024 {
		t.Fatalf("got %d bytes, %v", len(got), err)
	}
}

// What a function writes on the bridge is decoded as a message of its
// protocol, or refused as malformed.
func TestDecodeMessage(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		ok   bool
		want string
	}{
		{`{"type":"ready"}`, true, frameReady},
		{`{"type":"call","id":3,"op":"kv.get","args":{"key":"k"}}`, true, frameCall},
		{`{"type":"log","level":"info","values":["a",1]}`, true, frameLog},
		{`{"type":"result","id":1,"value":{"ok":true}}`, true, frameResult},
		{`{"type":"result","id":1}`, true, frameResult},
		{`{"type":"error","id":1,"error":{"kind":"function","code":"X","message":"m","retryable":true}}`, true, frameError},
		{`{"type":"error","id":1,"error":{"kind":"host","call":2,"message":"m"}}`, true, frameError},
		{`{"type":"error","id":0,"error":{"kind":"exception","message":"m"}}`, true, frameError},
		{`{"type":"error","id":1,"error":{"kind":"answer","message":"m"}}`, true, frameError},
		{`{"type":"error","id":1}`, false, ""},
		{`{"type":"error","id":1,"error":{"kind":"mine"}}`, false, ""},
		{`{"type":"invoke"}`, false, ""},
		{`{"type":"answer","id":1}`, false, ""},
		// The arguments of a call are the dispatcher's to read.
		{`{"type":"call","id":1,"op":"kv.get","args":[]}`, true, frameCall},
		{`{}`, false, ""},
		{`null`, false, ""},
		{`[1]`, false, ""},
		{`{"type":"ready"} {"type":"ready"}`, false, ""},
		{`not json`, false, ""},
		{``, false, ""},
	} {
		m, err := decodeMessage([]byte(tc.raw))
		if tc.ok && (err != nil || m.Type != tc.want) {
			t.Errorf("%s: %+v, %v", tc.raw, m, err)
		}
		if !tc.ok && !errors.Is(err, errMalformed) {
			t.Errorf("%s: %+v, %v; want errMalformed", tc.raw, m, err)
		}
	}
}

// The reader of frames takes any bytes: it returns frames within its limit,
// or ends with one of its own errors, and never holds more than it allows.
func FuzzFrameReader(f *testing.F) {
	var wire bytes.Buffer
	_ = writeFrame(&wire, []byte(`{"type":"ready"}`))
	_ = writeFrame(&wire, []byte(`{"type":"call","id":1,"op":"kv.get","args":{"key":"k"}}`))
	f.Add(wire.Bytes())
	f.Add([]byte{0, 0, 0, 1, '{'})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0, 0})
	f.Fuzz(func(t *testing.T, wire []byte) {
		const limit = 64
		frames := newFrameReader(bytes.NewReader(wire), limit)
		read := 0
		for {
			payload, err := frames.next()
			if err != nil {
				if !errors.Is(err, io.EOF) && !errors.Is(err, errFrameCut) && !errors.Is(err, errFrameTooLarge) {
					t.Fatalf("unexpected error %v", err)
				}
				return
			}
			if len(payload) > limit {
				t.Fatalf("a frame of %d bytes passed a limit of %d", len(payload), limit)
			}
			read += frameHeaderBytes + len(payload)
			if read > len(wire) {
				t.Fatalf("read %d bytes of %d", read, len(wire))
			}
		}
	})
}

// The decoder of messages takes any bytes: it decodes a message of the
// protocol or refuses the bytes as malformed, and what it decodes has a type
// the runner handles.
func FuzzDecodeMessage(f *testing.F) {
	for _, seed := range []string{
		`{"type":"ready"}`,
		`{"type":"call","id":7,"op":"http.fetch","args":{"url":"https://example.com","headers":{"a":"b"}}}`,
		`{"type":"log","level":"warn","values":["a",{"b":[1,2.5e3,null]}]}`,
		`{"type":"result","id":1,"value":"é\ud800"}`,
		`{"type":"error","id":1,"error":{"kind":"host","call":18446744073709551615,"message":"m"}}`,
		`{"type":"result","id":-1}`,
		strings.Repeat("[", 10000),
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		m, err := decodeMessage(raw)
		if err != nil {
			if !errors.Is(err, errMalformed) {
				t.Fatalf("an error other than errMalformed: %v", err)
			}
			return
		}
		switch m.Type {
		case frameReady, frameCall, frameLog, frameResult:
		case frameError:
			if m.Error == nil {
				t.Fatal("an error frame without its error")
			}
		default:
			t.Fatalf("decoded a message of type %q", m.Type)
		}
	})
}
