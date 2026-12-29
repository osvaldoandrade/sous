package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// cadenceAddr is the line of config.example.yaml that names the Cadence of
// the installation.
const cadenceAddr = "    addr: localhost:7833    # host:port; a host alone uses 7833. CS_CADENCE_ADDR overrides it\n"

// cadenceDomains is the example of cs_cadence_poller.tenant_domains that
// config.example.yaml leaves commented out.
const cadenceDomains = "  # tenant_domains:\n  #   acme: [orders, billing]\n"

// workflowAPI plays the workflow API of the Cadence frontend for the tests:
// it records the starts it is asked for and answers each with the run
// run-1.
type workflowAPI struct {
	apiv1.UnimplementedWorkflowAPIServer

	mu     sync.Mutex
	starts []*apiv1.StartWorkflowExecutionRequest
}

func (w *workflowAPI) StartWorkflowExecution(_ context.Context, req *apiv1.StartWorkflowExecutionRequest) (*apiv1.StartWorkflowExecutionResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.starts = append(w.starts, req)
	return &apiv1.StartWorkflowExecutionResponse{RunId: "run-1"}, nil
}

func (w *workflowAPI) started() []*apiv1.StartWorkflowExecutionRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.starts)
}

// serve serves w on a port of this machine, until the test ends, and returns
// its address.
func (w *workflowAPI) serve(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	apiv1.RegisterWorkflowAPIServer(server, w)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return lis.Addr().String()
}

// workflowClient writes a cs-js function whose handler is body, with a
// manifest that lets it use the Cadence domains orders and billing.
func workflowClient(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string]string{
		"manifest.json": `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
"limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get"]},"codeq":{"publishTopics":["*"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1000},
"cadence":{"domains":["orders","billing"]}}}`,
		"function.js": "export default async function(event, ctx) {" + body + "}",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// failedCall is the code and the message of the error of a call that a
// function caught and answered with.
type failedCall struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// With --stack, a function starts its workflows on the Cadence the file
// names, on the domains the file gives its tenant: a domain of another
// tenant is refused before Cadence is asked, though the manifest lists it.
func TestFnTestOnAStackStartsWorkflowsOnTheDomainsOfTheTenant(t *testing.T) {
	t.Setenv("CS_CADENCE_ADDR", "") // the file says where Cadence is
	cadence := &workflowAPI{}
	addr := cadence.serve(t)
	s := startStandIns(t, func(text string) string {
		text = replacing(t, cadenceAddr, "    addr: "+addr+"\n")(text)
		return replacing(t, cadenceDomains, "  tenant_domains:\n    "+tenant+": [orders]\n    "+otherTenant+": [billing]\n")(text)
	})
	fn := workflowClient(t, `
  const run = cs.cadence.startWorkflow({domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "orders",
    input: {sku: "a-1"}, executionStartToCloseTimeoutSeconds: 60, searchAttributes: {CustomKeywordField: "paid", CustomIntField: 7}});
  let refused;
  try {
    cs.cadence.startWorkflow({domain: "billing", workflowId: "bill-7", workflowType: "BillFlow", taskList: "billing", executionStartToCloseTimeoutSeconds: 60});
  } catch (e) {
    refused = {code: e.code, message: e.message};
  }
  return {statusCode: 200, body: JSON.stringify({run, refused})};`)

	res, r := invoked(t, "fn", "test", fn, "--stack", s.config, "--tenant", tenant)
	if r.code != 0 || res.Status != "success" || res.Result == nil {
		t.Fatalf("exit %d, %+v %+v\n%s", r.code, res, res.Error, r.stderr)
	}
	var saw struct {
		Run struct {
			WorkflowID string `json:"workflowId"`
			RunID      string `json:"runId"`
		} `json:"run"`
		Refused failedCall `json:"refused"`
	}
	if err := json.Unmarshal([]byte(res.Result.Body), &saw); err != nil {
		t.Fatalf("the function answered %q", res.Result.Body)
	}
	if saw.Run.WorkflowID != "order-7" || saw.Run.RunID != "run-1" {
		t.Fatalf("the start answered %+v", saw.Run)
	}
	if saw.Refused.Code != "CS_RUNTIME_CAPABILITY_DENIED" || !strings.Contains(saw.Refused.Message, `"billing"`) || !strings.Contains(saw.Refused.Message, tenant) {
		t.Fatalf("a domain of another tenant: %+v", saw.Refused)
	}
	starts := cadence.started()
	if len(starts) != 1 {
		t.Fatalf("Cadence was asked for %d starts, want 1: %v", len(starts), starts)
	}
	got := starts[0]
	if got.GetDomain() != "orders" || got.GetWorkflowId() != "order-7" || got.GetWorkflowType().GetName() != "OrderFlow" ||
		got.GetTaskList().GetName() != "orders" || string(got.GetInput().GetData()) != `{"sku":"a-1"}` {
		t.Fatalf("Cadence was asked to start %v", got)
	}
	attributes := got.GetSearchAttributes().GetIndexedFields()
	if len(attributes) != 2 || string(attributes["CustomKeywordField"].GetData()) != `"paid"` || string(attributes["CustomIntField"].GetData()) != `7` {
		t.Fatalf("Cadence was asked to start the run with the search attributes %v", attributes)
	}
}

// With --stack and a file that names no Cadence, the function runs, and its
// calls to Cadence fail as on an invoker without it, saying what the file
// lacks.
func TestFnTestOnAStackThatNamesNoCadence(t *testing.T) {
	t.Setenv("CS_CADENCE_ADDR", "") // the file says where Cadence is
	s := startStandIns(t, replacing(t, cadenceAddr, ""))
	fn := workflowClient(t, `
  try {
    cs.cadence.startWorkflow({domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "orders", executionStartToCloseTimeoutSeconds: 60});
  } catch (e) {
    return {statusCode: 200, body: JSON.stringify({code: e.code, message: e.message})};
  }
  return {statusCode: 500};`)

	res, r := invoked(t, "fn", "test", fn, "--stack", s.config, "--tenant", tenant)
	if r.code != 0 || res.Status != "success" || res.Result == nil {
		t.Fatalf("exit %d, %+v %+v\n%s", r.code, res, res.Error, r.stderr)
	}
	var failed failedCall
	if err := json.Unmarshal([]byte(res.Result.Body), &failed); err != nil {
		t.Fatalf("the function answered %q", res.Result.Body)
	}
	if failed.Code != "CS_CADENCE_UNAVAILABLE" || !strings.Contains(failed.Message, "cs_cadence_poller.cadence.addr") {
		t.Fatalf("the call failed with %+v", failed)
	}
}
