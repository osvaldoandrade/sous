package python

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// recorder keeps the frames the runner writes, and whether it closed its side.
type recorder struct {
	bytes.Buffer
	closed bool
}

func (r *recorder) Close() error {
	r.closed = true
	return nil
}

// frames are the messages a test interpreter sends, as frames.
func frames(t *testing.T, messages ...string) *frameReader {
	t.Helper()
	return newFrameReader(wire(t, messages...), maxFrameBytes)
}

// wire is the bytes of the messages a test interpreter sends.
func wire(t *testing.T, messages ...string) *bytes.Reader {
	t.Helper()
	var w bytes.Buffer
	for _, m := range messages {
		if err := writeFrame(&w, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}
	return bytes.NewReader(w.Bytes())
}

// sent decodes what the runner wrote.
func sent(t *testing.T, r *recorder) []map[string]any {
	t.Helper()
	var out []map[string]any
	reader := newFrameReader(bytes.NewReader(r.Bytes()), maxFrameBytes)
	for {
		raw, err := reader.next()
		if err != nil {
			return out
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
}

// The runner keeps to the order of the protocol: the request goes out once
// the interpreter is ready, each call is answered with its number, the
// answer of the request closes the runner's side, and a call after it gets
// no answer.
func TestTheRunnerKeepsToTheOrderOfTheBridge(t *testing.T) {
	h := newDoubles(t).host(defaultInvocation(time.Minute), nil)
	out := &recorder{}
	in := wire(t,
		`{"type":"call","id":1,"op":"kv.set","args":{"key":"ctr:a","value":1}}`,
		`{"type":"ready"}`,
		`{"type":"log","level":"warn","values":["half",1]}`,
		`{"type":"call","id":2,"op":"kv.get","args":{"key":"other"}}`,
		`{"type":"result","id":1,"value":{"ok":true}}`,
		`{"type":"call","id":3,"op":"kv.get","args":{"key":"ctr:a"}}`,
	)
	s, err := newSession(t.Context(), h, newFrameReader(in, maxFrameBytes), out, []byte(`{"event":{},"ctx":{}}`), 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.serve(); err != nil {
		t.Fatal(err)
	}
	got := sent(t, out)
	if len(got) != 3 || got[0]["type"] != "answer" || got[0]["id"] != 1.0 ||
		got[1]["type"] != "invoke" || got[1]["id"] != 1.0 ||
		got[2]["type"] != "answer" || got[2]["id"] != 2.0 || got[2]["error"] == nil {
		t.Fatalf("the runner sent %v", got)
	}
	if s.ending == nil || s.ending.Type != frameResult || string(s.ending.Value) != `{"ok":true}` || !out.closed {
		t.Fatalf("ending %+v, closed %v", s.ending, out.closed)
	}
	if _, ok := s.failed[2]; !ok || len(s.failed) != 1 {
		t.Fatalf("the failed calls are %v", s.failed)
	}
	if logs, _ := h.Logs(); len(logs) != 1 || logs[0] != "[warn] half 1" {
		t.Fatalf("logs %q", logs)
	}
}

// What the protocol does not allow where it comes breaks the bridge.
func TestWhatTheProtocolDoesNotAllowBreaksTheBridge(t *testing.T) {
	for name, messages := range map[string][]string{
		"ready twice":                 {`{"type":"ready"}`, `{"type":"ready"}`},
		"a result before the request": {`{"type":"result","id":1}`},
		"a result of another request": {`{"type":"ready"}`, `{"type":"result","id":2}`},
		"an error of no request":      {`{"type":"ready"}`, `{"type":"error","id":0,"error":{"kind":"exception","message":"m"}}`},
		"two answers":                 {`{"type":"ready"}`, `{"type":"result","id":1}`, `{"type":"result","id":1}`},
		"a message of the runner":     {`{"type":"answer","id":1}`},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDoubles(t).host(defaultInvocation(time.Minute), nil)
			s, err := newSession(t.Context(), h, frames(t, messages...), &recorder{}, []byte(`{}`), 1, false)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.serve(); !errors.Is(err, errBroken) {
				t.Fatalf("serve = %v, want errBroken", err)
			}
		})
	}
	// A failure to load function.py comes before any request.
	h := newDoubles(t).host(defaultInvocation(time.Minute), nil)
	s, _ := newSession(t.Context(), h, frames(t, `{"type":"error","id":0,"error":{"kind":"exception","message":"no handler"}}`), &recorder{}, []byte(`{}`), 1, false)
	if err := s.serve(); err != nil || s.ending == nil || s.ending.Error.Message != "no handler" {
		t.Fatalf("serve = %v, ending %+v", err, s.ending)
	}
}

// The failure a request ended with is the error it reported: a code the
// function chose, the error of the host call it let through, an answer that
// is not JSON, or what it raised.
func TestTheFailureOfARequest(t *testing.T) {
	cause := errors.New("the call failed")
	s := &session{failed: map[uint64]error{7: cause}}
	yes := true
	var chosen *rt.FunctionError
	if err := s.failure(&requestFailure{Kind: failedFunction, Code: "CARD_DECLINED", Message: "declined", Retryable: &yes}); !errors.As(err, &chosen) || chosen.Code != "CARD_DECLINED" {
		t.Errorf("a code it chose: %v", err)
	}
	if err := s.failure(&requestFailure{Kind: failedFunction, Code: "CS_MINE", Message: "declined"}); errors.As(err, &chosen) {
		t.Errorf("a code of the platform: %v", err)
	}
	if err := s.failure(&requestFailure{Kind: failedHost, Call: 7, Message: "traceback"}); !errors.Is(err, cause) || err.Error() != "traceback" {
		t.Errorf("a host call let through: %v", err)
	}
	if err := s.failure(&requestFailure{Kind: failedHost, Call: 8, Message: "traceback"}); errors.Is(err, cause) || err.Error() != "traceback" {
		t.Errorf("a call that did not fail: %v", err)
	}
	var invalid *rt.Error
	if err := s.failure(&requestFailure{Kind: failedAnswer, Message: "not JSON"}); !errors.As(err, &invalid) || invalid.Type != rt.ErrorTypeInvalidResponse {
		t.Errorf("an answer that is not JSON: %v", err)
	}
}

// A session of an interpreter the runner keeps ends at the answer of its
// request and leaves the bridge open: the next request, numbered 2, goes out
// at once to the interpreter that is ready, and what the interpreter sent
// after the first answer is the next session's.
func TestAKeptSessionEndsAtItsAnswer(t *testing.T) {
	first := newDoubles(t).host(defaultInvocation(time.Minute), nil)
	second := newDoubles(t).host(defaultInvocation(time.Minute), nil)
	out := &recorder{}
	in := frames(t,
		`{"type":"ready"}`,
		`{"type":"log","level":"info","values":["one"]}`,
		`{"type":"result","id":1,"value":1,"used":0.5,"spent":0.25}`,
		`{"type":"log","level":"info","values":["two"]}`,
		`{"type":"error","id":2,"error":{"kind":"function","code":"CARD_DECLINED","message":"declined"}}`,
	)
	s, err := newSession(t.Context(), first, in, out, []byte(`{}`), 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.serve(); err != nil || !s.answered() || out.closed || s.ending.Used != 0.5 || s.ending.Spent != 0.25 {
		t.Fatalf("the first session = %v, ending %+v, closed %v", err, s.ending, out.closed)
	}
	s, err = newSession(t.Context(), second, in, out, []byte(`{}`), 2, true)
	if err != nil {
		t.Fatal(err)
	}
	s.begin()
	if err := s.serve(); err != nil || !s.answered() || s.ending.Type != frameError || out.closed {
		t.Fatalf("the second session = %v, ending %+v, closed %v", err, s.ending, out.closed)
	}
	got := sent(t, out)
	if len(got) != 2 || got[0]["type"] != "invoke" || got[0]["id"] != 1.0 || got[1]["type"] != "invoke" || got[1]["id"] != 2.0 {
		t.Fatalf("the runner sent %v", got)
	}
	for i, h := range []*rt.Host{first, second} {
		if logs, _ := h.Logs(); len(logs) != 1 || logs[0] != []string{"[info] one", "[info] two"}[i] {
			t.Fatalf("request %d logged %q", i+1, logs)
		}
	}

	// A later request is not answered by a ready, nor by the answer of
	// another.
	for name, message := range map[string]string{
		"ready again":              `{"type":"ready"}`,
		"the answer of request 2":  `{"type":"result","id":2}`,
		"a failure to load at all": `{"type":"error","id":0,"error":{"kind":"exception","message":"m"}}`,
	} {
		s, _ := newSession(t.Context(), second, frames(t, message), &recorder{}, []byte(`{}`), 3, true)
		s.begin()
		if err := s.serve(); !errors.Is(err, errBroken) {
			t.Errorf("%s: serve = %v, want errBroken", name, err)
		}
	}
}
