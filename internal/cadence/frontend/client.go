// Package frontend is the client of the Cadence frontend over its gRPC API,
// uber.cadence.api.v1 (the code in internal/cadence/apiv1 is generated from
// the official IDL). It implements cadence.Frontend: the long polls of the
// poller, its answers, and the heartbeats of the activities functions run;
// and cadence.Workflows: the starts, signals, queries, cancellations and
// terminations of workflows that functions ask for, their descriptions and
// their results.
package frontend

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// DefaultPort is the port of the gRPC API of the Cadence frontend.
const DefaultPort = "7833"

// The time limits of the calls. The frontend holds a long poll for about a
// minute and answers it empty when no task came; it refuses one whose
// deadline is closer than a few seconds.
const (
	DefaultPollTimeout = 70 * time.Second
	DefaultCallTimeout = 10 * time.Second
)

// maxMessageBytes bounds a message from the frontend. A page of a long
// history is the largest.
const maxMessageBytes = 32 << 20

// Options are the settings of a Client.
type Options struct {
	// Addr is the host:port of the frontend's gRPC API. A host without a
	// port uses DefaultPort.
	Addr string
	// Identity names this process to Cadence in polls and answers. Empty
	// means "sous@<hostname>".
	Identity string
	// TLS secures the connection; nil connects without TLS.
	TLS *tls.Config
	// PollTimeout and CallTimeout bound a long poll and any other call.
	// Zero means DefaultPollTimeout and DefaultCallTimeout.
	PollTimeout time.Duration
	CallTimeout time.Duration
}

// Client is the client of a Cadence frontend. It is safe for concurrent use.
type Client struct {
	conn        *grpc.ClientConn
	worker      apiv1.WorkerAPIClient
	workflow    apiv1.WorkflowAPIClient
	identity    string
	pollTimeout time.Duration
	callTimeout time.Duration
}

var _ cadence.Frontend = (*Client)(nil)

// New returns the client of the frontend at opts.Addr. It connects on its
// first call, so a frontend that is down is an error of that call.
func New(opts Options) (*Client, error) {
	addr, err := withDefaultPort(opts.Addr)
	if err != nil {
		return nil, err
	}
	creds := insecure.NewCredentials()
	if opts.TLS != nil {
		creds = credentials.NewTLS(opts.TLS)
	}
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithUnaryInterceptor(rpcHeaders),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes)),
	}
	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("cadence frontend %s: %w", addr, err)
	}
	return &Client{
		conn:        conn,
		worker:      apiv1.NewWorkerAPIClient(conn),
		workflow:    apiv1.NewWorkflowAPIClient(conn),
		identity:    identityOr(opts.Identity),
		pollTimeout: durationOr(opts.PollTimeout, DefaultPollTimeout),
		callTimeout: durationOr(opts.CallTimeout, DefaultCallTimeout),
	}, nil
}

// Close closes the connection to the frontend.
func (c *Client) Close() error {
	return c.conn.Close()
}

// withDefaultPort returns addr with DefaultPort when it names no port.
func withDefaultPort(addr string) (string, error) {
	if addr == "" {
		return "", errors.New("the address of the cadence frontend is empty")
	}
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr, nil
	}
	return net.JoinHostPort(addr, DefaultPort), nil
}

func identityOr(identity string) string {
	if identity != "" {
		return identity
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return "sous@" + host
}

func durationOr(d, fallback time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return fallback
}

// rpcHeaders adds the headers the frontend's RPC layer (YARPC) requires of
// every call: the service called, the caller and the encoding.
func rpcHeaders(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx = metadata.AppendToOutgoingContext(ctx,
		"rpc-service", "cadence-frontend",
		"rpc-caller", "sous",
		"rpc-encoding", "proto",
	)
	return invoker(ctx, method, req, reply, cc, opts...)
}

// callError is the error of a call: cadence.ErrTaskNotFound when the frontend
// does not have what the call names, and the error itself, wrapped, otherwise.
func callError(call string, err error) error {
	if status.Code(err) == codes.NotFound {
		return fmt.Errorf("cadence %s: %w: %w", call, cadence.ErrTaskNotFound, err)
	}
	return fmt.Errorf("cadence %s: %w", call, err)
}

// call runs fn with the deadline of a call that is not a long poll.
func (c *Client) call(ctx context.Context, name string, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, c.callTimeout)
	defer cancel()
	if err := fn(ctx); err != nil {
		return callError(name, err)
	}
	return nil
}

func (c *Client) taskList(name string) *apiv1.TaskList {
	return &apiv1.TaskList{Name: name, Kind: apiv1.TaskListKind_TASK_LIST_KIND_NORMAL}
}

func (c *Client) pollIdentity(identity string) string {
	if identity != "" {
		return identity
	}
	return c.identity
}

func payload(data []byte) *apiv1.Payload {
	if data == nil {
		return nil
	}
	return &apiv1.Payload{Data: data}
}
