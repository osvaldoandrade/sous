package client

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
)

// excluded are the operations that have no method, as sdk/README.md names
// them: they are not part of the client API.
var excluded = []string{"getMetrics", "getOpenAPIJSON", "getOpenAPIYAML"}

// operation is an operation of the OpenAPI document.
type operation struct {
	method string
	path   string
}

// operations reads the operations of api/openapi/openapi.json by their IDs.
func operations(t *testing.T) map[string]operation {
	t.Helper()
	raw, err := os.ReadFile("../api/openapi/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	ops := map[string]operation{}
	for path, item := range doc.Paths {
		for method, rawOp := range item {
			var op struct {
				OperationID string `json:"operationId"`
			}
			if json.Unmarshal(rawOp, &op) != nil || op.OperationID == "" {
				continue // parameters, servers, summary
			}
			ops[op.OperationID] = operation{method: strings.ToUpper(method), path: path}
		}
	}
	if len(ops) < 50 {
		t.Fatalf("found %d operations in the OpenAPI document", len(ops))
	}
	return ops
}

// covered is a method that calls an operation.
type covered struct {
	op     string
	method string
	call   func(ctx context.Context, c *Client) error
}

func errOf[T any](_ T, err error) error { return err }

// drain reads every item of a list, and returns the first error.
func drain[T any](seq func(func(T, error) bool)) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

func web(method, path string) func(ctx context.Context, c *Client) error {
	return func(ctx context.Context, c *Client) error {
		return errOf(c.Invocations.HTTP(ctx, WebRequest{Function: "fn", Ref: "prod", Method: method, Path: path}))
	}
}

// coverage is the method of every operation of the document but the excluded
// ones, called with sample arguments.
func coverage() []covered {
	none := ListOptions{}
	return []covered{
		{"getHealth", "Health.Live", func(ctx context.Context, c *Client) error { return errOf(c.Health.Live(ctx)) }},
		{"getReadiness", "Health.Ready", func(ctx context.Context, c *Client) error { return errOf(c.Health.Ready(ctx)) }},
		{"getInfo", "Info.Get", func(ctx context.Context, c *Client) error { return errOf(c.Info.Get(ctx)) }},
		{"getLoginInfo", "Auth.Provider", func(ctx context.Context, c *Client) error { return errOf(c.Auth.Provider(ctx)) }},
		{"getWhoami", "Auth.Whoami", func(ctx context.Context, c *Client) error { return errOf(c.Auth.Whoami(ctx)) }},
		{"listNamespaces", "Namespaces.List", func(ctx context.Context, c *Client) error { return drain(c.Namespaces.List(ctx, none)) }},
		{"listNamespaces", "Namespaces.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Namespaces.ListPage(ctx, none)) }},
		{"createFunction", "Functions.Create", func(ctx context.Context, c *Client) error {
			return errOf(c.Functions.Create(ctx, api.CreateFunctionRequest{Name: "fn"}))
		}},
		{"listFunctions", "Functions.List", func(ctx context.Context, c *Client) error { return drain(c.Functions.List(ctx, none)) }},
		{"listFunctions", "Functions.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Functions.ListPage(ctx, none)) }},
		{"getFunction", "Functions.Get", func(ctx context.Context, c *Client) error { return errOf(c.Functions.Get(ctx, "fn")) }},
		{"deleteFunction", "Functions.Delete", func(ctx context.Context, c *Client) error { return c.Functions.Delete(ctx, "fn") }},
		{"uploadDraft", "Functions.UploadDraft", func(ctx context.Context, c *Client) error {
			return errOf(c.Functions.UploadDraft(ctx, "fn", Draft{TarGz: []byte{0x1f, 0x8b}}))
		}},
		{"publishVersion", "Versions.Publish", func(ctx context.Context, c *Client) error {
			return errOf(c.Versions.Publish(ctx, "fn", api.PublishVersionRequest{DraftID: "drf_1"}))
		}},
		{"listVersions", "Versions.List", func(ctx context.Context, c *Client) error { return drain(c.Versions.List(ctx, "fn", none)) }},
		{"listVersions", "Versions.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Versions.ListPage(ctx, "fn", none)) }},
		{"getVersion", "Versions.Get", func(ctx context.Context, c *Client) error { return errOf(c.Versions.Get(ctx, "fn", 1)) }},
		{"getVersionSBOM", "Versions.SBOM", func(ctx context.Context, c *Client) error { return errOf(c.Versions.SBOM(ctx, "fn", 1)) }},
		{"setAlias", "Aliases.Set", func(ctx context.Context, c *Client) error { return errOf(c.Aliases.Set(ctx, "fn", "prod", 1)) }},
		{"getAlias", "Aliases.Get", func(ctx context.Context, c *Client) error { return errOf(c.Aliases.Get(ctx, "fn", "prod")) }},
		{"listAliases", "Aliases.List", func(ctx context.Context, c *Client) error { return drain(c.Aliases.List(ctx, "fn", none)) }},
		{"listAliases", "Aliases.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Aliases.ListPage(ctx, "fn", none)) }},
		{"deleteAlias", "Aliases.Delete", func(ctx context.Context, c *Client) error { return c.Aliases.Delete(ctx, "fn", "prod") }},
		{"invokeFunction", "Invocations.Sync", func(ctx context.Context, c *Client) error {
			return errOf(c.Invocations.Sync(ctx, "fn", api.InvokeRef{Alias: "prod"}, nil))
		}},
		{"invokeFunction", "Invocations.Async", func(ctx context.Context, c *Client) error {
			return errOf(c.Invocations.Async(ctx, "fn", api.InvokeRef{Alias: "prod"}, nil))
		}},
		{"getActivation", "Invocations.Wait", func(ctx context.Context, c *Client) error { return errOf(c.Invocations.Wait(ctx, "act-1")) }},
		{"invokeWebGet", "Invocations.HTTP", web(http.MethodGet, "")},
		{"invokeWebPost", "Invocations.HTTP", web(http.MethodPost, "")},
		{"invokeWebPut", "Invocations.HTTP", web(http.MethodPut, "")},
		{"invokeWebPatch", "Invocations.HTTP", web(http.MethodPatch, "")},
		{"invokeWebDelete", "Invocations.HTTP", web(http.MethodDelete, "")},
		{"invokeWebPathGet", "Invocations.HTTP", web(http.MethodGet, "a/b")},
		{"invokeWebPathPost", "Invocations.HTTP", web(http.MethodPost, "a/b")},
		{"invokeWebPathPut", "Invocations.HTTP", web(http.MethodPut, "a/b")},
		{"invokeWebPathPatch", "Invocations.HTTP", web(http.MethodPatch, "a/b")},
		{"invokeWebPathDelete", "Invocations.HTTP", web(http.MethodDelete, "a/b")},
		{"listActivations", "Activations.List", func(ctx context.Context, c *Client) error {
			return drain(c.Activations.List(ctx, ActivationListOptions{}))
		}},
		{"listActivations", "Activations.ListPage", func(ctx context.Context, c *Client) error {
			return errOf(c.Activations.ListPage(ctx, ActivationListOptions{}))
		}},
		{"getActivation", "Activations.Get", func(ctx context.Context, c *Client) error { return errOf(c.Activations.Get(ctx, "act-1")) }},
		{"getActivationTree", "Activations.Tree", func(ctx context.Context, c *Client) error { return errOf(c.Activations.Tree(ctx, "act-1")) }},
		{"getActivationLogs", "Logs.List", func(ctx context.Context, c *Client) error { return drain(c.Logs.List(ctx, "act-1", none)) }},
		{"getActivationLogs", "Logs.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Logs.ListPage(ctx, "act-1", none)) }},
		{"getActivationLogs", "Logs.Follow", func(ctx context.Context, c *Client) error { return drain(c.Logs.Follow(ctx, "act-1", none)) }},
		{"createSchedule", "Schedules.Create", func(ctx context.Context, c *Client) error {
			return errOf(c.Schedules.Create(ctx, api.CreateScheduleRequest{Name: "nightly"}))
		}},
		{"listSchedules", "Schedules.List", func(ctx context.Context, c *Client) error { return drain(c.Schedules.List(ctx, none)) }},
		{"listSchedules", "Schedules.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Schedules.ListPage(ctx, none)) }},
		{"getSchedule", "Schedules.Get", func(ctx context.Context, c *Client) error { return errOf(c.Schedules.Get(ctx, "nightly")) }},
		{"updateSchedule", "Schedules.Update", func(ctx context.Context, c *Client) error {
			return errOf(c.Schedules.Update(ctx, "nightly", api.UpdateScheduleRequest{}))
		}},
		{"deleteSchedule", "Schedules.Delete", func(ctx context.Context, c *Client) error { return c.Schedules.Delete(ctx, "nightly") }},
		{"createWorkerBinding", "Workers.Create", func(ctx context.Context, c *Client) error {
			return errOf(c.Workers.Create(ctx, api.CreateWorkerBindingRequest{Name: "orders"}))
		}},
		{"listWorkerBindings", "Workers.List", func(ctx context.Context, c *Client) error { return drain(c.Workers.List(ctx, none)) }},
		{"listWorkerBindings", "Workers.ListPage", func(ctx context.Context, c *Client) error { return errOf(c.Workers.ListPage(ctx, none)) }},
		{"getWorkerBinding", "Workers.Get", func(ctx context.Context, c *Client) error { return errOf(c.Workers.Get(ctx, "orders")) }},
		{"updateWorkerBinding", "Workers.Update", func(ctx context.Context, c *Client) error {
			return errOf(c.Workers.Update(ctx, "orders", api.CreateWorkerBindingRequest{}))
		}},
		{"deleteWorkerBinding", "Workers.Delete", func(ctx context.Context, c *Client) error { return c.Workers.Delete(ctx, "orders") }},
		{"createSubscription", "Subscriptions.Create", func(ctx context.Context, c *Client) error {
			return errOf(c.Subscriptions.Create(ctx, api.CreateSubscriptionRequest{Name: "orders"}))
		}},
		{"listSubscriptions", "Subscriptions.List", func(ctx context.Context, c *Client) error { return drain(c.Subscriptions.List(ctx, none)) }},
		{"listSubscriptions", "Subscriptions.ListPage", func(ctx context.Context, c *Client) error {
			return errOf(c.Subscriptions.ListPage(ctx, none))
		}},
		{"getSubscription", "Subscriptions.Get", func(ctx context.Context, c *Client) error { return errOf(c.Subscriptions.Get(ctx, "orders")) }},
		{"updateSubscription", "Subscriptions.Update", func(ctx context.Context, c *Client) error {
			return errOf(c.Subscriptions.Update(ctx, "orders", api.UpdateSubscriptionRequest{}))
		}},
		{"deleteSubscription", "Subscriptions.Delete", func(ctx context.Context, c *Client) error { return c.Subscriptions.Delete(ctx, "orders") }},
		{"enableSubscription", "Subscriptions.Enable", func(ctx context.Context, c *Client) error {
			return errOf(c.Subscriptions.Enable(ctx, "orders"))
		}},
		{"disableSubscription", "Subscriptions.Disable", func(ctx context.Context, c *Client) error {
			return errOf(c.Subscriptions.Disable(ctx, "orders"))
		}},
		{"getEgressPolicy", "Egress.Get", func(ctx context.Context, c *Client) error { return errOf(c.Egress.Get(ctx)) }},
		{"putEgressPolicy", "Egress.Put", func(ctx context.Context, c *Client) error { return errOf(c.Egress.Put(ctx, api.EgressPolicy{})) }},
		{"getAuditHistory", "Audit.List", func(ctx context.Context, c *Client) error { return drain(c.Audit.List(ctx, AuditListOptions{})) }},
		{"getAuditHistory", "Audit.ListPage", func(ctx context.Context, c *Client) error {
			return errOf(c.Audit.ListPage(ctx, AuditListOptions{}))
		}},
		{"rotateSigningKey", "SigningKeys.Rotate", func(ctx context.Context, c *Client) error { return errOf(c.SigningKeys.Rotate(ctx)) }},
		{"getActiveSigningKey", "SigningKeys.Active", func(ctx context.Context, c *Client) error { return errOf(c.SigningKeys.Active(ctx)) }},
		{"revokeSigningKey", "SigningKeys.Revoke", func(ctx context.Context, c *Client) error { return errOf(c.SigningKeys.Revoke(ctx, "kid1")) }},
	}
}

// route returns the regular expression of the paths of an OpenAPI path
// template: a parameter is one segment, but {path}, the rest of a path below
// a function of the gateway.
func route(template string) *regexp.Regexp {
	param := regexp.MustCompile(`\\\{[a-z_]+\\\}`)
	pattern := param.ReplaceAllStringFunc(regexp.QuoteMeta(template), func(p string) string {
		if p == `\{path\}` {
			return `.+`
		}
		return `[^/]+`
	})
	return regexp.MustCompile("^" + pattern + "$")
}

// Every operation of the OpenAPI document but the three that sdk/README.md
// excludes has a method, and the method sends its method to its path.
func TestEveryOperationHasAMethod(t *testing.T) {
	ops := operations(t)
	for _, id := range excluded {
		if _, ok := ops[id]; !ok {
			t.Errorf("the excluded operation %s is not in the document", id)
		}
	}
	has := map[string]bool{}
	for _, cv := range coverage() {
		has[cv.op] = true
	}
	var missing []string
	for id := range ops {
		if !has[id] && !slices.Contains(excluded, id) {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("operations without a method: %s", strings.Join(missing, ", "))
	}

	for _, cv := range coverage() {
		t.Run(cv.op+"/"+cv.method, func(t *testing.T) {
			op, ok := ops[cv.op]
			if !ok {
				t.Fatalf("the document has no operation %s", cv.op)
			}
			h := newHarness(t, func(w http.ResponseWriter, r request) {
				if strings.HasSuffix(r.Path, "/logs") && r.Query.Get("format") == "ndjson" {
					_, _ = w.Write([]byte(`{"eof":true,"next_cursor":"0","truncated":false}` + "\n"))
					return
				}
				// Every answer type takes this: unknown fields are ignored.
				_, _ = w.Write([]byte(`{"status":"success","items":[]}`))
			})
			if err := cv.call(context.Background(), h.c); err != nil {
				t.Fatalf("%s: %v", cv.method, err)
			}
			re := route(op.path)
			for _, r := range h.requests() {
				// Follow and Wait also read the activation.
				if cv.method == "Logs.Follow" && r.Path == "/v1/tenants/acme/activations/act-1" {
					continue
				}
				if r.Method != op.method || !re.MatchString(r.Path) {
					t.Errorf("%s sent %s %s; %s is %s %s", cv.method, r.Method, r.Path, cv.op, op.method, op.path)
				}
			}
		})
	}
}

// readmeRow is a row of the table of services and methods of sdk/README.md.
type readmeRow struct {
	service string
	methods []string
	// op is the operation of the row, or "" for a helper.
	op string
}

// readmeTable reads the table of services and methods of sdk/README.md.
func readmeTable(t *testing.T) []readmeRow {
	t.Helper()
	f, err := os.Open("../sdk/README.md")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	code := regexp.MustCompile("`([^`]+)`")
	var rows []readmeRow
	in := false
	service := ""
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "## "):
			in = line == "## Services and methods"
			continue
		case !in || !strings.HasPrefix(line, "|") || strings.HasPrefix(line, "|---") || strings.HasPrefix(line, "| Service"):
			continue
		}
		cells := strings.Split(line, "|")
		if len(cells) < 5 {
			t.Fatalf("a row of the table has %d cells: %s", len(cells), line)
		}
		if s := code.FindStringSubmatch(cells[1]); s != nil {
			service = s[1]
		}
		row := readmeRow{service: service}
		for _, m := range code.FindAllStringSubmatch(cells[2], -1) {
			row.methods = append(row.methods, m[1])
		}
		if opCell := strings.TrimSpace(cells[3]); strings.HasPrefix(opCell, "`") {
			row.op = code.FindStringSubmatch(opCell)[1]
		}
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(rows) < 40 {
		t.Fatalf("found %d rows in the table of sdk/README.md", len(rows))
	}
	return rows
}

// The table of sdk/README.md and the client agree: every method it names
// exists on the service it names, every method of a service is in it, and
// each method calls the operation of its row.
func TestTheClientIsTheTableOfTheREADME(t *testing.T) {
	ops := operations(t)
	rows := readmeTable(t)
	client := reflect.TypeFor[Client]()

	inTable := map[string]bool{}
	callsOf := map[string][]string{} // operation -> methods, as the table says
	for _, row := range rows {
		field, ok := client.FieldByName(row.service)
		if !ok || field.Type.Kind() != reflect.Pointer {
			t.Errorf("the client has no service %s", row.service)
			continue
		}
		for _, m := range row.methods {
			name := row.service + "." + m
			inTable[name] = true
			if _, ok := field.Type.MethodByName(m); !ok {
				t.Errorf("the table names %s, which the client does not have", name)
			}
			switch {
			case row.op == "":
			case strings.HasSuffix(row.op, "*"):
				for id := range ops {
					if strings.HasPrefix(id, strings.TrimSuffix(row.op, "*")) {
						callsOf[id] = append(callsOf[id], name)
					}
				}
			default:
				callsOf[row.op] = append(callsOf[row.op], name)
			}
		}
	}
	for i := range client.NumField() {
		field := client.Field(i)
		if !field.IsExported() {
			continue
		}
		for j := range field.Type.NumMethod() {
			if name := field.Name + "." + field.Type.Method(j).Name; !inTable[name] {
				t.Errorf("%s is not in the table of sdk/README.md", name)
			}
		}
	}

	byTest := map[string][]string{}
	for _, cv := range coverage() {
		byTest[cv.op] = append(byTest[cv.op], cv.method)
	}
	for op, methods := range callsOf {
		if _, ok := ops[op]; !ok {
			t.Errorf("the table names the operation %s, which the document does not have", op)
		}
		slices.Sort(methods)
		methods = slices.Compact(methods)
		tested := slices.Compact(slices.Sorted(slices.Values(byTest[op])))
		if !slices.Equal(methods, tested) {
			t.Errorf("%s: the table says %v, the coverage test calls %v", op, methods, tested)
		}
	}
}
