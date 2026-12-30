//go:build unix

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// served is how the conversation with a process ended.
type served struct {
	// output is the outcome the process sent; nil when it ended without.
	output *runtime.ExecutionOutput
	logs   []string
	// logBytes is what the lines in logs cost against the limit.
	logBytes int
	// truncated says the log was cut at its limit here.
	truncated bool
	err       error
}

// serve talks to the process until it sends its outcome or ends: it keeps
// what the function logs and does what the function asks of the platform.
func (p *Pool) serve(ctx context.Context, w *process, job Job) (end served) {
	defer func() {
		if rec := recover(); rec != nil {
			end.err = fmt.Errorf("worker: serving the process failed: %v", rec)
		}
	}()
	for {
		kind, payload, err := readFrame(w.reader, maxAnswerBytes)
		if err != nil {
			end.err = err
			return end
		}
		switch kind {
		case frameLog:
			if line, kept := end.log(payload, p.cfg.MaxLogBytes); kept && job.Log != nil {
				job.Log(line)
			}
		case frameCall:
			if err := p.reply(ctx, w, job, payload); err != nil {
				end.err = err
				return end
			}
		case frameDone:
			end.output, end.err = readDone(payload)
			return end
		default:
			end.err = fmt.Errorf("worker: unexpected frame %q", kind)
			return end
		}
	}
}

// log keeps a line the function logged, unless it passes limit, and returns
// it and whether it kept it. The runtime in the process keeps to the limit
// already; this side does not rely on it.
func (s *served) log(line []byte, limit int) (string, bool) {
	// An empty line costs a byte, or lines of nothing would be kept without
	// end.
	cost := max(len(line), 1)
	if limit > 0 && s.logBytes+cost > limit {
		s.truncated = true
		return "", false
	}
	s.logBytes += cost
	kept := string(line)
	s.logs = append(s.logs, kept)
	return kept, true
}

// readDone reads the outcome the process sent.
func readDone(payload []byte) (*runtime.ExecutionOutput, error) {
	var msg doneMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return nil, err
	}
	return &msg.Output, nil
}

// reply answers a call of the function with what the platform made of it.
//
// A call that failed because the invocation ended, its caller gone or its
// deadline past, gets no answer: the process is told to stop, or is ended,
// and the function sees the end of its own invocation, as it does inside the
// invoker, rather than a failure of the call that the cancellation of the
// call, such as that of a function it called, would otherwise race with.
func (p *Pool) reply(ctx context.Context, w *process, job Job, payload []byte) error {
	var call callMessage
	if err := json.Unmarshal(payload, &call); err != nil {
		return err
	}
	answer := p.answer(ctx, job, call)
	if answer.Failed && ended(ctx) {
		return nil
	}
	raw, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	return w.send(frameReply, raw)
}

// ended reports whether the invocation that ctx bounds has ended.
func ended(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

// answer does for the function what it asked of the platform, when the
// manifest of the function allows it (allowed). The tenant, and the task of
// a heartbeat, are the invocation's, whatever the process says.
func (p *Pool) answer(ctx context.Context, job Job, call callMessage) (reply replyMessage) {
	defer func() {
		if rec := recover(); rec != nil {
			p.warn(ctx, fmt.Sprintf("serving %s for a function failed: %v", call.Op, rec))
			reply = replyMessage{ID: call.ID, Failed: true, Error: "the platform failed to serve the call"}
		}
	}()
	if err := allowed(job, call); err != nil {
		return failedReply(call.ID, err)
	}
	value, err := p.do(ctx, job.Request, call)
	if err != nil {
		return failedReply(call.ID, err)
	}
	return replyMessage{ID: call.ID, Value: value}
}

// do carries out one call against the providers of the pool.
func (p *Pool) do(ctx context.Context, req domain.InvocationRequest, call callMessage) (string, error) {
	tenant := req.Tenant
	switch call.Op {
	case opKVGet:
		return p.cfg.KV.Get(ctx, tenant, call.Key)
	case opKVSet:
		return "", p.cfg.KV.Set(ctx, tenant, call.Key, call.Value, call.TTL)
	case opKVDel:
		return "", p.cfg.KV.Del(ctx, tenant, call.Key)
	case opKVIncr:
		sum, err := p.cfg.KV.Incr(ctx, tenant, call.Key, call.Delta, call.TTL)
		return strconv.FormatInt(sum, 10), err
	case opKVSetIf:
		if call.Cond == nil {
			return "", (domain.KVCondition{}).Validate()
		}
		written, err := p.cfg.KV.SetIf(ctx, tenant, call.Key, call.Value, *call.Cond, call.TTL)
		return strconv.FormatBool(written), err
	case opCodeQPublish:
		return "", p.cfg.CodeQ.Publish(ctx, tenant, call.Topic, call.Payload)
	case opCadenceHeartbeat:
		return p.heartbeat(ctx, req, call.Payload)
	case opInvoke:
		return p.invoke(ctx, req, call.Call)
	case opStartWorkflow, opSignalWorkflow, opSignalWithStartWorkflow, opQueryWorkflow, opCancelWorkflow,
		opTerminateWorkflow, opDescribeWorkflow, opResultOfWorkflow:
		return p.workflow(ctx, req, call)
	default:
		return "", fmt.Errorf("unknown call %q", call.Op)
	}
}

// heartbeat records a heartbeat of the Cadence activity req runs, by the token
// of its task, and returns cancelRequested when the workflow asked to cancel
// the activity. It records none for a local activity of a workflow, which
// has no task.
func (p *Pool) heartbeat(ctx context.Context, req domain.InvocationRequest, details []byte) (string, error) {
	if req.LocalActivity() {
		return "", nil
	}
	if p.cfg.Cadence == nil {
		return "", cserrors.New(cserrors.CSCadenceHBFailed, "cadence heartbeat: this invoker does not reach Cadence (cs_cadence_poller.cadence.addr)")
	}
	if len(details) == 0 || string(details) == "null" {
		details = nil
	}
	canceled, err := p.cfg.Cadence.RecordActivityTaskHeartbeat(ctx, req.CadenceTaskToken, details)
	if err != nil || !canceled {
		return "", err
	}
	return cancelRequested, nil
}

// invoke runs the function that the function of req calls, for req, and
// answers its outcome as JSON. ctx ends with the invocation, so the called
// function stops when its caller does.
func (p *Pool) invoke(ctx context.Context, req domain.InvocationRequest, call *domain.FunctionCall) (string, error) {
	if call == nil {
		return "", cserrors.New(cserrors.CSValidationFailed, "cs.invoke: the call names no function")
	}
	if p.cfg.Invoker == nil {
		return "", cserrors.New(cserrors.CSInvokerUnavailable, "cs.invoke: this invoker does not run the calls of functions")
	}
	result, err := p.cfg.Invoker.InvokeFunction(ctx, req, *call)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(result)
	return string(raw), err
}

// failedReply says that the call id failed with err.
func failedReply(id uint64, err error) replyMessage {
	reply := replyMessage{ID: id, Failed: true}
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		// Code and text come apart here and are joined again in the
		// process, so that the function sees the same error as it would
		// inside the invoker.
		reply.Code = string(csErr.Code)
		reply.Error = strings.TrimPrefix(csErr.Error(), string(csErr.Code)+": ")
	} else {
		reply.Error = err.Error()
	}
	return reply
}
