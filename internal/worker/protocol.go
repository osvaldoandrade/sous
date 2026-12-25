// Package worker runs functions in processes of their own.
//
// The invoker (the parent) keeps a few processes ready. An invocation takes
// one, hands it the bundle and the request, serves what the function asks of
// the platform (its keys, its queues) while it runs, and gets the outcome
// back. Because the function has the process to itself, the process can be
// held to the function's limits: when it takes more memory or processor time
// than the function may, or when it simply breaks, it is the only thing that
// ends.
//
// A process that answered may be kept for the next invocation of the same
// version of the same function, which then need not wait for one to start.
// It never serves another function, and so never another tenant. A process
// that was stopped, for any reason, serves nothing more.
//
// The two sides talk over a pair of pipes, in frames: one byte that says
// what the frame is, four bytes of length, and the payload.
package worker

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

const (
	// From the process to the invoker.
	frameReady = 'R' // the process is up and waits for its invocation
	frameCall  = 'C' // the function asks something of the platform
	frameLog   = 'L' // a line the function logged
	frameDone  = 'D' // the outcome of the invocation

	// From the invoker to the process.
	frameRun    = 'X' // the invocation, without its bundle
	frameBundle = 'B' // the bundle
	frameReply  = 'P' // the answer to a call
	frameCancel = 'K' // whoever waited for the invocation went away
)

// maxFrameBytes bounds a frame on its way to a function's process. The
// largest thing that travels is a bundle.
const maxFrameBytes = 256 << 20

// maxAnswerBytes bounds a frame on its way back. Nothing a process sends is
// large: a line of log, a value for a key, a message for a queue, an outcome
// that the runtime already cut to its limits. The invoker does not set aside
// more than this on the word of a process.
const maxAnswerBytes = 64 << 20

// EnvMarker is set in the environment of a process started to run a
// function. A program that can be such a process calls RunIfChild first
// thing.
const EnvMarker = "SOUS_FUNCTION_PROCESS"

// The descriptors the two sides talk over, as the child sees them.
const (
	childReadFD  = 3
	childWriteFD = 4
)

// How a process ends itself when its function passed a limit.
const (
	exitMemory = 70
	exitCPU    = 71
)

// runMessage is an invocation as the process gets it.
type runMessage struct {
	Request domain.InvocationRequest `json:"request"`
	// Env holds the secrets of the version, by the name the function reads
	// them under.
	Env map[string]string `json:"env,omitempty"`
	// Egress is the tenant's policy for outbound requests; nil when the
	// tenant has none.
	Egress   *egress.Policy `json:"egress,omitempty"`
	MemoryMB int            `json:"memory_mb"`
	// CPUSeconds is how much processor time the process may use.
	CPUSeconds     int `json:"cpu_seconds"`
	MaxResultBytes int `json:"max_result_bytes"`
	MaxErrorBytes  int `json:"max_error_bytes"`
	MaxLogBytes    int `json:"max_log_bytes"`
	// AllowPrivateHosts lets the function reach private addresses. Tests
	// that serve on loopback set it.
	AllowPrivateHosts bool `json:"allow_private_hosts,omitempty"`
	// IsolatePython runs each cs-python interpreter in namespaces of its
	// own.
	IsolatePython bool `json:"isolate_python,omitempty"`
	// PythonScratchMB is how many megabytes the scratch directory of each
	// cs-python interpreter may hold besides the files of its bundle. Zero
	// means runtime.DefaultPythonScratchMB.
	PythonScratchMB int `json:"python_scratch_mb,omitempty"`
	// CodeCacheBytes bounds the memory the process keeps the compiled code
	// of its function in. Zero means runtime.DefaultCodeCacheBytes.
	CodeCacheBytes int64 `json:"code_cache_bytes,omitempty"`
	// ParentHosts are the hosts that the function's requests may carry
	// X-CS-Parent-Activation to.
	ParentHosts []string `json:"parent_hosts,omitempty"`
	// BundleFollows says the bundle comes in the next frame. A process that
	// ran the function before has it already.
	BundleFollows bool `json:"bundle_follows,omitempty"`
	// Trace is the W3C trace context of the invocation, for the requests
	// of the function to the parent hosts.
	Trace map[string]string `json:"trace,omitempty"`
}

// callMessage is something the function asks of the platform. The tenant is
// not in it: the invoker knows whose invocation the process runs.
type callMessage struct {
	ID      uint64          `json:"id"`
	Op      string          `json:"op"`
	Key     string          `json:"key,omitempty"`
	Value   string          `json:"value,omitempty"`
	TTL     int             `json:"ttl,omitempty"`
	Topic   string          `json:"topic,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	// Delta is what kv.incr adds.
	Delta int64 `json:"delta,omitempty"`
	// Cond is when kv.setIf writes.
	Cond *domain.KVCondition `json:"cond,omitempty"`
	// Call is the call of another function that cs.invoke makes.
	Call *domain.FunctionCall `json:"call,omitempty"`
	// Workflow is the request of a call of the workflow API of Cadence, as
	// JSON of its type in the domain, such as domain.WorkflowStart.
	Workflow json.RawMessage `json:"workflow,omitempty"`
	// WaitMS is how long the invoker waits for a run to close, for
	// opResultOfWorkflow.
	WaitMS int64 `json:"wait_ms,omitempty"`
}

const (
	opKVGet = "kv.get"
	opKVSet = "kv.set"
	opKVDel = "kv.del"
	// opKVIncr adds Delta to the integer under Key, and answers the sum as
	// decimal text.
	opKVIncr = "kv.incr"
	// opKVSetIf stores Value under Key when Cond holds, and answers whether
	// it wrote, as "true" or "false".
	opKVSetIf      = "kv.setIf"
	opCodeQPublish = "codeq.publish"
	// opCadenceHeartbeat records a heartbeat of the Cadence activity the
	// invocation runs; Payload holds its details. The invoker takes the
	// task's token from the invocation, not from the process.
	opCadenceHeartbeat = "cadence.heartbeat"
	// opInvoke runs Call, a function that the function calls, and answers
	// its outcome, a domain.InvocationResult, as JSON. The invoker takes the
	// caller, and its tenant, from the invocation it gave the process, not
	// from the process; the called function ends with the invocation at the
	// latest, and when its caller is canceled.
	opInvoke = "invoke"
)

// The calls of the workflow API of Cadence. Workflow holds the request of
// each; the invoker makes it on the tenant of the invocation it gave the
// process, not on one the process names, and answers what Cadence answered as
// JSON: a domain.WorkflowRun for a start, a domain.WorkflowDescription, and
// {"answer": base64} for what a workflow answered.
const (
	opStartWorkflow           = "cadence.startWorkflow"
	opSignalWorkflow          = "cadence.signalWorkflow"
	opSignalWithStartWorkflow = "cadence.signalWithStartWorkflow"
	opQueryWorkflow           = "cadence.queryWorkflow"
	opCancelWorkflow          = "cadence.cancelWorkflow"
	opTerminateWorkflow       = "cadence.terminateWorkflow"
	opDescribeWorkflow        = "cadence.describeWorkflow"
	// opResultOfWorkflow waits WaitMS at the most.
	opResultOfWorkflow = "cadence.workflowResult"
)

// cancelRequested is the value of the reply to a heartbeat whose activity the
// workflow asked to cancel.
const cancelRequested = "cancel_requested"

// replyMessage answers a call.
type replyMessage struct {
	ID    uint64 `json:"id"`
	Value string `json:"value,omitempty"`
	// Failed says the call failed; Code and Error say how. Code is the
	// platform's error code when the failure has one.
	Failed bool   `json:"failed,omitempty"`
	Code   string `json:"code,omitempty"`
	Error  string `json:"error,omitempty"`
}

// doneMessage is the outcome of the invocation.
type doneMessage struct {
	Output runtime.ExecutionOutput `json:"output"`
}

func writeFrame(w io.Writer, kind byte, payload []byte) error {
	size := len(payload)
	if size > maxFrameBytes {
		return fmt.Errorf("worker: a frame of %d bytes is too large", size)
	}
	// One write for the frame, so that frames written under a lock never
	// interleave and a small frame costs one system call.
	buf := make([]byte, 5, 5+size)
	buf[0] = kind
	binary.BigEndian.PutUint32(buf[1:], uint32(size))
	_, err := w.Write(append(buf, payload...))
	return err
}

func writeJSON(w io.Writer, kind byte, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeFrame(w, kind, raw)
}

// readFrame reads one frame of at most limit bytes.
func readFrame(r *bufio.Reader, limit uint32) (kind byte, payload []byte, err error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	size := binary.BigEndian.Uint32(header[1:])
	if size > limit {
		return 0, nil, fmt.Errorf("worker: a frame of %d bytes is too large", size)
	}
	payload = make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return header[0], payload, nil
}
