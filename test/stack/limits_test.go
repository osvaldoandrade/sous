//go:build stack

package stack

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// The limits of a function on the real stack, with the real server: every
// function runs in a process of its own, as an installation does unless it is
// told otherwise. A function that takes more memory than it may, or that
// recurses without end, fails by name and alone: another function that runs
// at the same time answers, and so does everything afterwards.
func TestAFunctionAtItsLimitsEndsAlone(t *testing.T) {
	in := install(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	hungry, steady, deep, hello := "hungry_"+suffix, "steady_"+suffix, "deep_"+suffix, "hello_"+suffix
	// The manifest of these functions allows 64 MB. The one that grows has a
	// long deadline: on a busy machine it takes seconds to reach its memory,
	// and the test is of the memory, not of the deadline.
	const deadline = 30 * time.Second
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": hungry}, nil)
	in.publishWith(hungry, `export default async function(event, ctx){
  cs.log.info("about to grow");
  const keep = [];
  for (;;) { keep.push(new Array(100000).fill(7)) }
}`, "prod", int(deadline/time.Millisecond))
	in.create(steady, busyFor(1500, "e2e:"+steady))
	in.create(deep, `export default async function(event, ctx){ function f(n){ return f(n+1) + 1 } return f(0) }`)
	in.create(hello, `export default async function(event, ctx){ return { statusCode: 200, body: "hello" }; }`)
	in.wantAnswer(hello, "hello")

	var wg sync.WaitGroup
	var steadyStatus int
	var steadyBody string
	wg.Add(1)
	go func() {
		defer wg.Done()
		steadyStatus, _, steadyBody = in.web(steady, "prod", map[string]any{}, nil)
	}()
	time.Sleep(200 * time.Millisecond)
	started := time.Now()
	status, _, body := in.web(hungry, "prod", map[string]any{}, nil)
	if status != http.StatusInternalServerError || !strings.Contains(body, "CS_RUNTIME_MEMORY_LIMIT") || !strings.Contains(body, "more memory than its limit of 64 MB") {
		t.Fatalf("a function that grows without end: %d %s", status, body)
	}
	if took := time.Since(started); took >= deadline {
		t.Fatalf("it took %v to end the function", took)
	}
	wg.Wait()
	if steadyStatus != http.StatusOK {
		t.Fatalf("the function that ran beside it: %d %s", steadyStatus, steadyBody)
	}

	// Through the control plane the outcome says the same, and the
	// activation keeps what the function logged before it was ended.
	var called struct {
		ID     string `json:"activation_id"`
		Status string `json:"status"`
		Error  struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath(hungry)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &called)
	if called.Status != "error" || called.Error.Type != "MemoryLimitExceeded" {
		t.Fatalf("the same function through the control plane = %+v", called)
	}
	var logs struct {
		Chunks []string `json:"chunks"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations/"+called.ID+"/logs", nil, &logs)
	if len(logs.Chunks) != 1 || !strings.Contains(logs.Chunks[0], "about to grow") {
		t.Fatalf("the log of the ended function = %q", logs.Chunks)
	}

	// Recursion without end is an error of the function, not the end of
	// anything.
	if status, _, body := in.web(deep, "prod", map[string]any{}, nil); status != http.StatusInternalServerError || !strings.Contains(body, "CS_RUNTIME_EXCEPTION") || !strings.Contains(body, "nested more than 10000 calls") {
		t.Fatalf("a function that recurses without end: %d %s", status, body)
	}

	// The invoker serves on, and says what happened in its metrics: two
	// functions ended for memory, and processes reused by the calls of the
	// same function.
	for range 3 {
		in.wantAnswer(hello, "hello")
	}
	_, _, metrics := in.request(http.MethodGet, in.invoker+"/metrics", nil, nil)
	exposition := string(metrics)
	if !strings.Contains(exposition, `cs_invoker_functions_stopped_total{reason="memory"} 2`) {
		t.Fatalf("the metrics do not count the two functions ended for memory:\n%s", grepLines(exposition, "cs_invoker_function"))
	}
	if !strings.Contains(exposition, `cs_invoker_function_processes_total{start="kept"}`) {
		t.Fatalf("the metrics show no process kept for a function:\n%s", grepLines(exposition, "cs_invoker_function"))
	}
}

// With functions inside the invoker the limits that need no process still
// hold: recursion is bounded, and the function's failure stays its own.
func TestLimitsWithFunctionsInsideTheInvoker(t *testing.T) {
	in := install(t, inPlace)
	suffix := fmt.Sprint(time.Now().UnixNano())
	deep, hello := "deep_"+suffix, "hello_"+suffix
	in.create(deep, `export default async function(event, ctx){ function f(n){ return f(n+1) + 1 } return f(0) }`)
	in.create(hello, `export default async function(event, ctx){ return { statusCode: 200, body: "hello" }; }`)
	if status, _, body := in.web(deep, "prod", map[string]any{}, nil); status != http.StatusInternalServerError || !strings.Contains(body, "nested more than 10000 calls") {
		t.Fatalf("a function that recurses without end: %d %s", status, body)
	}
	in.wantAnswer(hello, "hello")
	_, _, metrics := in.request(http.MethodGet, in.invoker+"/metrics", nil, nil)
	if strings.Contains(string(metrics), "cs_invoker_function_processes_total{") {
		t.Fatalf("functions ran in processes of their own with isolation off:\n%s", grepLines(string(metrics), "cs_invoker_function"))
	}
}

func grepLines(text, word string) string {
	var out []string
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, word) && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
