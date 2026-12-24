package python

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// The descriptors of the bridge in the interpreter: it reads the runner's
// frames on the first and writes its own on the second. They are the first
// descriptors it inherits, so they keep their numbers through the sandbox
// (see sandboxPlace.confine).
const (
	bridgeReadFD  = 3
	bridgeWriteFD = 4
)

// bridge is the pair of pipes between the runner and one interpreter.
type bridge struct {
	// runnerReads and interpreterWrites are the ends of the pipe the
	// interpreter writes its frames on; interpreterReads and runnerWrites
	// those of the pipe the runner writes on.
	runnerReads, interpreterWrites *os.File
	interpreterReads, runnerWrites *os.File
}

// openBridge makes the pipes of a bridge.
func openBridge() (*bridge, error) {
	runnerReads, interpreterWrites, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	interpreterReads, runnerWrites, err := os.Pipe()
	if err != nil {
		_ = runnerReads.Close()
		_ = interpreterWrites.Close()
		return nil, err
	}
	return &bridge{runnerReads: runnerReads, interpreterWrites: interpreterWrites, interpreterReads: interpreterReads, runnerWrites: runnerWrites}, nil
}

// interpreterFiles are the ends the interpreter inherits, in the order of
// their descriptors there: bridgeReadFD, then bridgeWriteFD.
func (b *bridge) interpreterFiles() []*os.File {
	return []*os.File{b.interpreterReads, b.interpreterWrites}
}

// started lets go of the interpreter's ends once it has its own, so that the
// runner reads the end of the bridge when the interpreter ends.
func (b *bridge) started() {
	_ = b.interpreterReads.Close()
	_ = b.interpreterWrites.Close()
}

// close closes every end the runner still holds. A read of the bridge that
// waits returns.
func (b *bridge) close() {
	b.started()
	_ = b.runnerReads.Close()
	_ = b.runnerWrites.Close()
}

// errBroken is a bridge the interpreter broke: a frame that is not a message
// of the protocol, or one where the protocol does not allow it.
var errBroken = errors.New("the interpreter broke its bridge")

// session is the runner's side of the bridge of one interpreter for one
// request: it sends the request once the interpreter is ready, makes the host
// calls of the function on the host of the invocation, writes what the
// function logs, and keeps how the request ended. It runs on one goroutine;
// its fields are read once serve returned.
type session struct {
	// ctx is what host calls run under: the invocation's, until the
	// interpreter ends.
	ctx    context.Context
	host   host
	frames *frameReader
	out    io.WriteCloser
	// id numbers the request among those of its interpreter, and invoke is
	// its frame.
	id     uint64
	invoke []byte
	// keep says the runner keeps the interpreter for its next request: the
	// session ends at the answer, and leaves the bridge open.
	keep bool
	// sent says the request went out; closed that the runner's side is
	// closed, or cannot be written any more.
	sent, closed bool
	// failed holds the error of each host call that failed, by its number,
	// so that one the function lets through fails it as the error would.
	failed map[uint64]error
	// ending is the result or the error that answered the request, once the
	// interpreter sent it.
	ending *message
	// cut says the bridge ended in the middle of a frame.
	cut bool
	// measure, when set, reads the processor time the interpreter has used,
	// in seconds; without it the session goes by what the interpreter says.
	measure func() (float64, error)
	// began is what the interpreter had used when the request went out, as
	// measure read it, or why it could not.
	began    float64
	beganErr error
	// cpu is the processor time of the request, once it is answered.
	cpu cpuUse
}

// cpuUse is the processor time of a request: what its interpreter had used
// when it answered, and what of it went to the request, in seconds; and
// whether that is known, without which both are 0.
type cpuUse struct {
	used, spent float64
	known       bool
}

// newSession serves request id, a document of runtime.EncodeRequest, over the
// bridge whose frames come from frames and go to out. keep says the runner
// keeps the interpreter once it answered.
func newSession(ctx context.Context, h host, frames *frameReader, out io.WriteCloser, request []byte, id uint64, keep bool) (*session, error) {
	invoke, err := json.Marshal(invokeMessage{Type: frameInvoke, ID: id, Request: request})
	if err != nil {
		return nil, err
	}
	return &session{ctx: ctx, host: h, frames: frames, out: out, id: id, invoke: invoke, keep: keep, failed: map[uint64]error{}}, nil
}

// serve runs the bridge until the interpreter's side ends or the runner
// closes it, or, when the runner keeps the interpreter, until it answered. A
// frame the protocol does not allow ends it with an error that wraps
// errBroken; the runner then ends the interpreter.
func (s *session) serve() error {
	defer func() {
		if !s.keep {
			s.closeOut()
		}
	}()
	for {
		raw, err := s.frames.next()
		switch {
		case errors.Is(err, errFrameTooLarge):
			return fmt.Errorf("%w: %w", errBroken, err)
		case errors.Is(err, errFrameCut):
			s.cut = true
			return nil
		case err != nil:
			// The interpreter closed its side, or the runner closed the
			// bridge once the interpreter ended.
			return nil
		}
		m, err := decodeMessage(raw)
		if err != nil {
			return fmt.Errorf("%w: %w", errBroken, err)
		}
		if err := s.handle(m); err != nil {
			return err
		}
		if s.keep && s.ending != nil {
			return nil
		}
	}
}

// begin sends the request, to an interpreter that is ready.
func (s *session) begin() {
	if s.measure != nil {
		s.began, s.beganErr = s.measure()
	}
	s.sent = true
	s.send(s.invoke)
}

// use is the processor time of the request that m answers, as it is answered.
// With measure, what m says of it does not count, also when measure fails:
// then it is not known.
func (s *session) use(m message) cpuUse {
	if s.measure == nil {
		return cpuUse{used: m.Used, spent: m.Spent, known: true}
	}
	if !s.sent || s.beganErr != nil {
		return cpuUse{}
	}
	used, err := s.measure()
	if err != nil || used < s.began {
		return cpuUse{}
	}
	return cpuUse{used: used, spent: used - s.began, known: true}
}

// answered reports whether the interpreter answered the request: with what
// the handler returned, or how it failed.
func (s *session) answered() bool { return s.ending != nil && s.sent }

// handle acts on a message of the interpreter.
func (s *session) handle(m message) error {
	switch m.Type {
	case frameReady:
		if s.sent {
			return fmt.Errorf("%w: it was ready twice", errBroken)
		}
		s.begin()
	case frameCall:
		// Once the request is answered nothing serves a call: the
		// interpreter ends, or waits for its next request.
		if s.ending == nil {
			s.answer(m)
		}
	case frameLog:
		s.host.Log(m.Level, logValue(m.Values))
	case frameResult, frameError:
		// A failure to load function.py comes before the request, numbered
		// 0; anything else answers the request.
		want := uint64(0)
		if s.sent {
			want = s.id
		}
		switch {
		case s.ending != nil:
			return fmt.Errorf("%w: it answered twice", errBroken)
		case m.Type == frameResult && !s.sent:
			return fmt.Errorf("%w: it answered before it got a request", errBroken)
		case m.ID != want:
			return fmt.Errorf("%w: it answered request %d, not %d", errBroken, m.ID, want)
		}
		s.ending = &m
		s.cpu = s.use(m)
		// The request is answered: closing the runner's side ends the
		// interpreter, unless the runner keeps it for the next request.
		if !s.keep {
			s.closeOut()
		}
	}
	return nil
}

// answer makes the host call m and sends its answer.
func (s *session) answer(m message) {
	reply := answerMessage{Type: frameAnswer, ID: m.ID}
	value, err := dispatch(s.ctx, s.host, m.Op, m.Args)
	if err != nil {
		s.failed[m.ID] = err
		reply.Error = callErrorOf(err)
	} else {
		reply.Value = value
	}
	raw, err := json.Marshal(reply)
	if err != nil {
		raw, _ = json.Marshal(answerMessage{Type: frameAnswer, ID: m.ID, Error: callErrorOf(err)})
	}
	s.send(raw)
}

// send writes a frame to the interpreter. One that cannot be written closes
// the runner's side: the interpreter no longer reads, and what it still
// sends is read.
func (s *session) send(raw []byte) {
	if s.closed {
		return
	}
	if err := writeFrame(s.out, raw); err != nil {
		s.closeOut()
	}
}

// closeOut closes the runner's side of the bridge.
func (s *session) closeOut() {
	if !s.closed {
		s.closed = true
		_ = s.out.Close()
	}
}

// failure is the error a request failed with, as the interpreter reported
// it in f.
func (s *session) failure(f *requestFailure) error {
	switch f.Kind {
	case failedFunction:
		err := rt.NewFunctionError(f.Code, f.Message, f.Retryable)
		var chosen *rt.FunctionError
		if errors.As(err, &chosen) {
			return err
		}
		// A code the function may not choose.
		return fmt.Errorf("%s: %w", f.Message, err)
	case failedHost:
		if cause, ok := s.failed[f.Call]; ok {
			return &raised{text: f.Message, cause: cause}
		}
	case failedAnswer:
		return &rt.Error{Code: cserrors.CSRuntimeException, Type: rt.ErrorTypeInvalidResponse, Err: errors.New(f.Message)}
	}
	return errors.New(f.Message)
}

// raised is the error of a host call that the function let through: the
// traceback the interpreter reported, and the error of the call, which
// decides how the invocation fails (runtime.Classify).
type raised struct {
	text  string
	cause error
}

func (e *raised) Error() string { return e.text }

func (e *raised) Unwrap() error { return e.cause }

// invokeMessage is a request, as the runner sends it.
type invokeMessage struct {
	Type string `json:"type"`
	ID   uint64 `json:"id"`
	// Request is {"event", "ctx"} (runtime.EncodeRequest).
	Request json.RawMessage `json:"request"`
}

// answerMessage answers a host call: its value, or its error.
type answerMessage struct {
	Type  string     `json:"type"`
	ID    uint64     `json:"id"`
	Value any        `json:"value,omitempty"`
	Error *callError `json:"error,omitempty"`
}

// The types of the messages of the runner.
const (
	// frameInvoke: a request.
	frameInvoke = "invoke"
	// frameAnswer: the answer of a host call.
	frameAnswer = "answer"
)
