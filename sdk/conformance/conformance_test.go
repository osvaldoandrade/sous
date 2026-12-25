package conformance_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/osvaldoandrade/sous/api/openapi"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/sdk/conformance"
)

var update = flag.Bool("update", false, "write scenarios.json from scenarios/*.yaml")

const (
	scenariosDir = "scenarios"
	fixturesDir  = "fixtures"
	suiteFile    = "scenarios.json"
	schemaFile   = "scenario.schema.json"
)

var (
	backticked   = regexp.MustCompile("`([^`]+)`")
	fixtureName  = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	errorCodeRow = regexp.MustCompile("^\\| `(CS_[A-Z0-9_]+)` \\| ([0-9]{3}) \\|")
)

// loadYAML reads every scenario of scenarios/, strictly: a key the format
// does not have is an error.
func loadYAML(t *testing.T) conformance.Suite {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(scenariosDir, "*.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no scenarios in %s: %v", scenariosDir, err)
	}
	suite := conformance.Suite{Format: conformance.Format}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var sc conformance.Scenario
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(&sc); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
			t.Fatalf("%s holds more than one document", path)
		}
		if stem := strings.TrimSuffix(filepath.Base(path), ".yaml"); sc.Name != stem {
			t.Errorf("%s: the scenario is named %q, want the name of its file, %q", path, sc.Name, stem)
		}
		suite.Scenarios = append(suite.Scenarios, sc)
	}
	slices.SortFunc(suite.Scenarios, func(a, b conformance.Scenario) int { return strings.Compare(a.Name, b.Name) })
	return suite
}

// canonical is the suite as scenarios.json holds it.
func canonical(t *testing.T, s conformance.Suite) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// fixture reports whether fixtures/ has a function directory of that name.
func fixture(name string) bool {
	if !fixtureName.MatchString(name) {
		return false
	}
	_, err := os.Stat(filepath.Join(fixturesDir, name, "manifest.json"))
	return err == nil
}

// scenarios.json is every scenario of scenarios/ in one JSON document, which
// the runners read without a YAML parser.
func TestTheJSONIsTheYAML(t *testing.T) {
	want := canonical(t, loadYAML(t))
	if *update {
		if err := os.WriteFile(suiteFile, want, 0o644); err != nil { //nolint:gosec // G306: a file of the repository, read by everyone
			t.Fatal(err)
		}
		return
	}
	got, err := os.ReadFile(suiteFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("scenarios.json is not scenarios/*.yaml: run go test ./sdk/conformance -run TestTheJSONIsTheYAML -update")
	}
}

// Every scenario follows the format, in YAML and in scenarios.json as the
// runners read it.
func TestTheScenariosFollowTheFormat(t *testing.T) {
	for _, problem := range loadYAML(t).Validate(fixture) {
		t.Error(problem)
	}
	suite, err := conformance.Load(suiteFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range suite.Validate(fixture) {
		t.Errorf("%s: %s", suiteFile, problem)
	}
}

// sdkMethods reads the table of services and methods of sdk/README.md: each
// method, as the scenarios name it, with the operations it calls.
func sdkMethods(t *testing.T) map[string][]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	methods := map[string][]string{}
	service := ""
	for _, row := range tableRows(t, string(raw), "## Services and methods", 3) {
		if row[0] != "" {
			service = strings.Trim(row[0], "`")
		}
		for _, m := range backticked.FindAllStringSubmatch(row[1], -1) {
			var ops []string
			for _, op := range backticked.FindAllStringSubmatch(row[2], -1) {
				ops = append(ops, op[1])
			}
			methods[conformance.LowerCamel(service)+"."+conformance.LowerCamel(m[1])] = ops
		}
	}
	if len(methods) < 40 {
		t.Fatalf("read only %d methods from sdk/README.md", len(methods))
	}
	return methods
}

// tableRows returns the cells of the rows of the first table after heading,
// without its header and its separator.
func tableRows(t *testing.T, text, heading string, columns int) [][]string {
	t.Helper()
	_, section, ok := strings.Cut(text, "\n"+heading+"\n")
	if !ok {
		t.Fatalf("no %q", heading)
	}
	section, _, _ = strings.Cut(section, "\n## ")
	var rows [][]string
	for _, line := range strings.Split(section, "\n") {
		if !strings.HasPrefix(line, "|") {
			if len(rows) > 0 {
				break
			}
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) != columns {
			t.Fatalf("%q: %d cells, want %d", line, len(cells), columns)
		}
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		rows = append(rows, cells)
	}
	if len(rows) < 3 {
		t.Fatalf("no table after %q", heading)
	}
	return rows[2:]
}

// The suite knows every method of sdk/README.md, under the same name in lower
// camel case, and no other; every method a scenario calls is one of them.
func TestEveryMethodIsAMethodOfTheSDKs(t *testing.T) {
	sdk := sdkMethods(t)
	for _, name := range conformance.MethodNames() {
		if _, ok := sdk[name]; !ok {
			t.Errorf("%s is not a method of sdk/README.md", name)
		}
	}
	for name := range sdk {
		if _, ok := conformance.Methods[name]; !ok {
			t.Errorf("%s, a method of sdk/README.md, is not in conformance.Methods", name)
		}
	}
	for _, sc := range loadYAML(t).Scenarios {
		for _, step := range slices.Concat(sc.Steps, sc.Cleanup) {
			if _, ok := sdk[step.Call]; !ok {
				t.Errorf("%s calls %s, which is not a method of sdk/README.md", sc.Name, step.Call)
			}
		}
	}
}

// The specification lists every method of the suite with its arguments, its
// query parameters and its result, as the validation knows them.
func TestTheReadmeListsEveryMethod(t *testing.T) {
	raw, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, row := range tableRows(t, string(raw), "## Methods", 4) {
		name := strings.Trim(row[0], "`")
		listed[name] = true
		m, ok := conformance.Methods[name]
		if !ok {
			t.Errorf("README.md lists %s, which is not in conformance.Methods", name)
			continue
		}
		if args := tokens(row[1]); !slices.Equal(args, m.Args) {
			t.Errorf("README.md: %s takes %q, want %q", name, args, m.Args)
		}
		if query := tokens(row[2]); !slices.Equal(query, m.Query) {
			t.Errorf("README.md: the query of %s holds %q, want %q", name, query, m.Query)
		}
		if row[3] != m.Result {
			t.Errorf("README.md: %s returns %q, want %q", name, row[3], m.Result)
		}
	}
	for _, name := range conformance.MethodNames() {
		if !listed[name] {
			t.Errorf("README.md does not list %s", name)
		}
	}
}

func tokens(cell string) []string {
	var out []string
	for _, m := range backticked.FindAllStringSubmatch(cell, -1) {
		out = append(out, m[1])
	}
	return out
}

// The JSON Schema of the format has the members of the Go types, and names
// the methods and the principals the validation knows.
func TestTheSchemaDescribesTheFormat(t *testing.T) {
	raw, err := os.ReadFile(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	defs, _ := schema["$defs"].(map[string]any)
	objects := map[string]any{
		"(root)":     conformance.Scenario{},
		"suite":      conformance.Suite{},
		"step":       conformance.Step{},
		"eventually": conformance.Eventually{},
		"expect":     conformance.Expect{},
		"list":       conformance.ListExpectation{},
		"error":      conformance.ExpectedError{},
	}
	for name, goType := range objects {
		def := schema
		if name != "(root)" {
			def, _ = defs[name].(map[string]any)
		}
		props, _ := def["properties"].(map[string]any)
		fields, required := wireFields(reflect.TypeOf(goType))
		var got []string
		for p := range props {
			got = append(got, p)
		}
		slices.Sort(got)
		if !slices.Equal(got, fields) {
			t.Errorf("the schema's %s has %q, want the members of %T, %q", name, got, goType, fields)
		}
		var req []string
		for _, r := range asList(def["required"]) {
			req = append(req, r.(string))
		}
		slices.Sort(req)
		if !slices.Equal(req, required) {
			t.Errorf("the schema's %s requires %q, want %q", name, req, required)
		}
		if def["additionalProperties"] != false {
			t.Errorf("the schema's %s allows members it does not name", name)
		}
	}
	step, _ := defs["step"].(map[string]any)
	props, _ := step["properties"].(map[string]any)
	enum := func(prop string) []string {
		p, _ := props[prop].(map[string]any)
		var out []string
		for _, v := range asList(p["enum"]) {
			out = append(out, v.(string))
		}
		return out
	}
	if got := enum("call"); !slices.Equal(got, conformance.MethodNames()) {
		t.Errorf("the schema's methods are %q, want %q", got, conformance.MethodNames())
	}
	if got := enum("as"); !slices.Equal(got, conformance.Principals) {
		t.Errorf("the schema's principals are %q, want %q", got, conformance.Principals)
	}
}

func asList(v any) []any { l, _ := v.([]any); return l }

// wireFields returns the JSON names of the fields of a struct type, sorted,
// and those of them without omitempty.
func wireFields(t reflect.Type) (fields, required []string) {
	for f := range t.Fields() {
		name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
		fields = append(fields, name)
		if opts != "omitempty" {
			required = append(required, name)
		}
	}
	slices.Sort(fields)
	slices.Sort(required)
	return fields, required
}

// Every fixture is a function that the server would publish, and some
// scenario deploys it.
func TestEveryFixtureIsAFunction(t *testing.T) {
	entries, err := os.ReadDir(fixturesDir)
	if err != nil {
		t.Fatal(err)
	}
	used := map[string]bool{}
	for _, sc := range loadYAML(t).Scenarios {
		for _, f := range sc.Fixtures() {
			used[f] = true
		}
	}
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || !fixtureName.MatchString(name) {
			t.Errorf("fixtures/%s is not a function directory with a name of lower-case words", name)
			continue
		}
		raw, err := os.ReadFile(filepath.Join(fixturesDir, name, "manifest.json"))
		if err != nil {
			t.Error(err)
			continue
		}
		manifest, err := domain.ParseManifest(raw)
		if err != nil {
			t.Errorf("fixtures/%s/manifest.json: %v", name, err)
			continue
		}
		if _, err := os.Stat(filepath.Join(fixturesDir, name, manifest.Entry)); err != nil {
			t.Errorf("fixtures/%s has no %s, the entry of its manifest", name, manifest.Entry)
		}
		if !used[name] {
			t.Errorf("no scenario uses fixtures/%s", name)
		}
	}
}

// The status a scenario expects with an error code is the one the API gives
// that code, as wiki/Reference-Error-Codes.md lists them.
func TestErrorsHaveTheStatusOfTheirCode(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "wiki", "Reference-Error-Codes.md"))
	if err != nil {
		t.Fatal(err)
	}
	status := map[string]int{}
	for _, line := range strings.Split(string(raw), "\n") {
		if m := errorCodeRow.FindStringSubmatch(line); m != nil {
			status[m[1]], _ = strconv.Atoi(m[2])
		}
	}
	if len(status) < 30 {
		t.Fatalf("read only %d codes from the reference", len(status))
	}
	for _, sc := range loadYAML(t).Scenarios {
		for i, step := range sc.Steps {
			if step.Expect == nil || step.Expect.Error == nil || step.Expect.Error.Code == "" {
				continue
			}
			e := step.Expect.Error
			want, ok := status[e.Code]
			switch {
			case !ok:
				t.Errorf("%s, step %d: %s is not an error code of the API", sc.Name, i+1, e.Code)
			case want != e.Status:
				t.Errorf("%s, step %d: %s is %d, not %d", sc.Name, i+1, e.Code, want, e.Status)
			}
		}
	}
}

// The scenarios reach every operation that the SDKs have, through the
// methods they call as sdk/README.md maps them, and call every method of the
// suite. The test reports which steps reach which operation.
func TestCoverage(t *testing.T) {
	operations := operationIDs(t)
	sdk := sdkMethods(t)
	reaches := func(method, op string) bool {
		for _, o := range sdk[method] {
			if o == op || strings.HasSuffix(o, "*") && strings.HasPrefix(op, strings.TrimSuffix(o, "*")) {
				return true
			}
		}
		return false
	}
	// by holds, for each operation, the methods whose steps reach it.
	by := map[string][]string{}
	called := map[string]bool{}
	for _, sc := range loadYAML(t).Scenarios {
		for _, step := range slices.Concat(sc.Steps, sc.Cleanup) {
			if _, ok := sdk[step.Call]; !ok {
				t.Errorf("%s calls %s, which no SDK has", sc.Name, step.Call)
			}
			called[step.Call] = true
			for _, op := range operations {
				if reaches(step.Call, op) && (step.Call != "invocations.http" || webOperation(t, step) == op) {
					if !slices.Contains(by[op], step.Call) {
						by[op] = append(by[op], step.Call)
					}
				}
			}
		}
	}
	var covered, outside []string
	for _, op := range operations {
		if !slices.ContainsFunc(conformance.MethodNames(), func(m string) bool { return reaches(m, op) }) {
			outside = append(outside, op)
			continue
		}
		if len(by[op]) == 0 {
			t.Errorf("no scenario reaches %s", op)
			continue
		}
		slices.Sort(by[op])
		covered = append(covered, fmt.Sprintf("%s (%s)", op, strings.Join(by[op], ", ")))
	}
	for _, m := range conformance.MethodNames() {
		if !called[m] {
			t.Errorf("no scenario calls %s", m)
		}
	}
	t.Logf("the scenarios reach the %d operations the SDKs have:\n  %s", len(covered), strings.Join(covered, "\n  "))
	t.Logf("operations no SDK has: %s", strings.Join(outside, ", "))
}

// operationIDs returns the operations of the OpenAPI document, sorted.
func operationIDs(t *testing.T) []string {
	t.Helper()
	var doc struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(openapi.JSON(), &doc); err != nil {
		t.Fatal(err)
	}
	var operations []string
	for _, item := range doc.Paths {
		for _, raw := range item {
			// A path item holds its parameters besides its operations.
			var op struct {
				OperationID string `json:"operationId"`
			}
			if json.Unmarshal(raw, &op) == nil && op.OperationID != "" {
				operations = append(operations, op.OperationID)
			}
		}
	}
	slices.Sort(operations)
	return operations
}

// The table of the wiki page of clients that says which scenarios hold the
// SDKs to which operations names every operation the SDKs have and every
// scenario, and nothing that is neither.
func TestTheWikiTableOfCompatibilityIsTrue(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "wiki", "Developers-Clients.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(raw), "\n## Compatibility with API v1\n")
	if !ok {
		t.Fatal("the page has no section Compatibility with API v1")
	}
	section, _, _ = strings.Cut(section, "\n## ")
	operations := operationIDs(t)
	sdk := sdkMethods(t)
	scenarios := map[string]bool{}
	for _, sc := range loadYAML(t).Scenarios {
		scenarios[sc.Name] = false
	}
	named := map[string]bool{}
	for _, line := range strings.Split(section, "\n") {
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if !strings.HasPrefix(line, "|") || len(cells) != 3 || strings.Contains(cells[0], "---") || strings.TrimSpace(cells[0]) == "Service" {
			continue
		}
		for _, op := range tokens(cells[1]) {
			if slices.Contains(operations, op) {
				named[op] = true
			} else if op != "Deploy" && op != "?wait=" {
				t.Errorf("the wiki names %s, which is no operation of the OpenAPI document", op)
			}
		}
		for _, name := range tokens(cells[2]) {
			if _, ok := scenarios[name]; !ok {
				t.Errorf("the wiki names the scenario %s, which the suite does not have", name)
			}
			scenarios[name] = true
		}
	}
	for _, op := range operations {
		inSDK := slices.ContainsFunc(conformance.MethodNames(), func(m string) bool {
			return slices.ContainsFunc(sdk[m], func(o string) bool {
				return o == op || strings.HasSuffix(o, "*") && strings.HasPrefix(op, strings.TrimSuffix(o, "*"))
			})
		})
		if inSDK && !named[op] {
			t.Errorf("the wiki does not name %s, an operation the SDKs have", op)
		}
	}
	for name, seen := range scenarios {
		if !seen {
			t.Errorf("the wiki does not name the scenario %s", name)
		}
	}
}

// webOperation is the operation of the gateway that a step of
// invocations.http reaches: invokeWeb, Path when it has a subpath, and its
// method.
func webOperation(t *testing.T, step conformance.Step) string {
	t.Helper()
	method, _ := step.Args["method"].(string)
	if method == "" || strings.Contains(method, "${") {
		t.Errorf("a step of invocations.http names no method of its own: %v", step.Args)
		return ""
	}
	op := "invokeWeb"
	if _, ok := step.Args["subpath"]; ok {
		op += "Path"
	}
	lower := strings.ToLower(method)
	return op + strings.ToUpper(lower[:1]) + lower[1:]
}

func TestLowerCamel(t *testing.T) {
	for in, want := range map[string]string{
		"Functions": "functions", "ListPage": "listPage", "SigningKeys": "signingKeys",
		"SBOM": "sbom", "HTTP": "http", "HTTPClient": "httpClient", "UploadDraft": "uploadDraft", "get": "get",
	} {
		if got := conformance.LowerCamel(in); got != want {
			t.Errorf("LowerCamel(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestReferences(t *testing.T) {
	got, err := conformance.References("conf-${run}-${fn}.${env.tenant}")
	if err != nil || !slices.Equal(got, []string{"run", "fn", "env.tenant"}) {
		t.Fatalf("References = %q, %v", got, err)
	}
	for _, bad := range []string{"${}", "${Fn}", "${a-b}", "x ${fn", "${env.}"} {
		if _, err := conformance.References(bad); err == nil {
			t.Errorf("References(%q) found no problem", bad)
		}
	}
	if name, ok := conformance.WholeReference("${max}"); !ok || name != "max" {
		t.Errorf("WholeReference(${max}) = %q, %v", name, ok)
	}
	for _, s := range []string{"x${max}", "${max}x", "${a}${b}", "max"} {
		if _, ok := conformance.WholeReference(s); ok {
			t.Errorf("WholeReference(%q) took it for one reference", s)
		}
	}
}

// The validation refuses what the format does not allow.
func TestTheValidationRefusesWhatTheFormatDoesNotAllow(t *testing.T) {
	valid := func() conformance.Scenario {
		return conformance.Scenario{
			Name: "valid", Description: "a scenario the validation accepts",
			Vars: map[string]string{"fn": "conf-${run}-fn"},
			Steps: []conformance.Step{
				{Call: "functions.deploy", Args: map[string]any{"fixture": "hello", "function": "${fn}", "alias": "live"}},
				{
					Call: "invocations.sync", Args: map[string]any{"function": "${fn}", "body": map[string]any{"ref": map[string]any{"alias": "live"}}},
					Expect: &conformance.Expect{Result: map[string]any{"status": "success", "duration_ms": map[string]any{"$gte": 0}}},
					Save:   map[string]string{"act": "activation_id"},
				},
				{Call: "logs.list", Args: map[string]any{"activation_id": "${act}"}, Expect: &conformance.Expect{List: &conformance.ListExpectation{Contains: []any{map[string]any{"$contains": "x"}}}}},
			},
			Cleanup: []conformance.Step{{Call: "functions.delete", Args: map[string]any{"function": "${fn}"}}},
		}
	}
	if problems := valid().Validate(fixture); len(problems) > 0 {
		t.Fatalf("the valid scenario has problems: %q", problems)
	}
	for _, tc := range []struct {
		want   string
		change func(s *conformance.Scenario)
	}{
		{"not lower-case words", func(s *conformance.Scenario) { s.Name = "Valid_one" }},
		{"no description", func(s *conformance.Scenario) { s.Description = " " }},
		{"no steps", func(s *conformance.Scenario) { s.Steps = nil; s.Cleanup = nil }},
		{"is not a method of the suite", func(s *conformance.Scenario) { s.Steps[0].Call = "functions.publish" }},
		{"the argument fixture is missing", func(s *conformance.Scenario) { delete(s.Steps[0].Args, "fixture") }},
		{"the argument function is missing", func(s *conformance.Scenario) { delete(s.Steps[1].Args, "function") }},
		{"colour is not an argument", func(s *conformance.Scenario) { s.Steps[0].Args["colour"] = "red" }},
		{"there is no fixture", func(s *conformance.Scenario) { s.Steps[0].Args["fixture"] = "nothing" }},
		{"${act} is not set before it is used", func(s *conformance.Scenario) { s.Steps[1].Args["function"] = "${act}" }},
		{"is not one of the values a runner gives", func(s *conformance.Scenario) { s.Vars["fn"] = "${env.password}" }},
		{"${fn} is not set before it is used", func(s *conformance.Scenario) { s.Vars["other"] = "${fn}" }},
		{"as \"root\" is not one of", func(s *conformance.Scenario) { s.Steps[0].As = "root" }},
		{"mode is the method's to set", func(s *conformance.Scenario) {
			s.Steps[1].Args["body"] = map[string]any{"mode": "async"}
		}},
		{"colour is not one of", func(s *conformance.Scenario) { s.Steps[1].Args["body"] = map[string]any{"colour": "red"} }},
		{"$regex is not a matcher", func(s *conformance.Scenario) {
			s.Steps[1].Expect.Result = map[string]any{"status": map[string]any{"$regex": "succ"}}
		}},
		{"a matcher holds $ keys only", func(s *conformance.Scenario) {
			s.Steps[1].Expect.Result = map[string]any{"status": map[string]any{"$type": "string", "x": 1}}
		}},
		{"$type is not a generator", func(s *conformance.Scenario) {
			s.Steps[1].Args["body"] = map[string]any{"event": map[string]any{"$type": "string"}}
		}},
		{"there is no fixture", func(s *conformance.Scenario) {
			s.Steps[1].Args["body"] = map[string]any{"event": map[string]any{"$fixture_files": "nothing"}}
		}},
		{"must be an integer or one ${variable}", func(s *conformance.Scenario) {
			s.Steps[1].Args["body"] = map[string]any{"event": map[string]any{"$base64_fill": map[string]any{"bytes": "many"}}}
		}},
		{"an error and a result", func(s *conformance.Scenario) {
			s.Steps[1].Expect.Error = &conformance.ExpectedError{Status: 404}
		}},
		{"is not a CS_ code", func(s *conformance.Scenario) {
			s.Steps[1].Expect = &conformance.Expect{Error: &conformance.ExpectedError{Status: 404, Code: "not_found"}}
		}},
		{"retry_after is \"soon\"", func(s *conformance.Scenario) {
			s.Steps[1].Expect = &conformance.Expect{Error: &conformance.ExpectedError{Status: 429, RetryAfter: "soon"}}
		}},
		{"needs a method that returns a list", func(s *conformance.Scenario) {
			s.Steps[1].Expect.List = &conformance.ListExpectation{}
		}},
		{"eventually needs a timeout_ms", func(s *conformance.Scenario) { s.Steps[1].Eventually = &conformance.Eventually{} }},
		{"is not a path into the result", func(s *conformance.Scenario) { s.Steps[1].Save["act"] = "items[0]" }},
		{"the method returns nothing", func(s *conformance.Scenario) {
			s.Steps = append(s.Steps, conformance.Step{Call: "functions.delete", Args: map[string]any{"function": "${fn}"}, Save: map[string]string{"x": "y"}})
		}},
		{"a cleanup step has no expect", func(s *conformance.Scenario) {
			s.Cleanup[0].Expect = &conformance.Expect{Error: &conformance.ExpectedError{Status: 404}}
		}},
	} {
		s := valid()
		tc.change(&s)
		problems := s.Validate(fixture)
		if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, tc.want) }) {
			t.Errorf("want a problem with %q, got %q", tc.want, problems)
		}
	}
}
