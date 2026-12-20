// cs is the command line of Sous. `cs help` lists its commands; the table
// of them is in commands.go.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cli/templates"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

func main() {
	err := dispatch(os.Args[1:])
	if err == nil || errors.Is(err, errHelp) {
		os.Exit(0)
	}
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(exitCodeFor(err))
}

func usage() { printOverview(os.Stdout) }

// The entry points of the command groups, kept for the tests that drive a
// group with its own arguments.
func handleFunction(args []string) error { return dispatch(append([]string{"fn"}, args...)) }
func handleAuth(args []string) error     { return dispatch(append([]string{"auth"}, args...)) }
func handleHTTP(args []string) error     { return dispatch(append([]string{"http"}, args...)) }
func handleSchedule(args []string) error { return dispatch(append([]string{"schedule"}, args...)) }
func handleCadence(args []string) error  { return dispatch(append([]string{"cadence"}, args...)) }

const defaultTemplate = "http-handler"

// reorderFlags moves recognised flags (and their values) before positional
// args so that `flag.FlagSet.Parse` accepts e.g. `cs fn init <name> --template x`.
func reorderFlags(fs *flag.FlagSet, args []string) []string {
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(a, "-") || a == "-" {
			positional = append(positional, a)
			continue
		}
		flags = append(flags, a)
		name := strings.TrimPrefix(strings.TrimPrefix(a, "-"), "-")
		if strings.ContainsRune(name, '=') {
			continue
		}
		f := fs.Lookup(name)
		if f == nil {
			continue
		}
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			continue
		}
		if i+1 < len(args) {
			i++
			flags = append(flags, args[i])
		}
	}
	return append(flags, positional...)
}

func fnInit(args []string) error {
	fs := newFlags("fn init")
	var templateName string
	var listTemplates bool
	fs.StringVar(&templateName, "template", defaultTemplate, "Template name (see --list)")
	fs.BoolVar(&listTemplates, "list", false, "List available templates and exit")
	if err := fs.parse(args); err != nil {
		return err
	}
	if listTemplates {
		type entry struct {
			Name        string `json:"name"`
			Description string `json:"description,omitempty"`
		}
		var list []entry
		for _, name := range templates.Names() {
			list = append(list, entry{name, templates.Description(name)})
		}
		if fs.json() {
			return printJSON(os.Stdout, list)
		}
		for _, e := range list {
			if e.Description == "" {
				fmt.Println(e.Name)
				continue
			}
			fmt.Printf("%s\t%s\n", e.Name, e.Description)
		}
		return nil
	}
	if fs.NArg() < 1 {
		return usageError("usage: cs fn init <dir> [--template <name>] [--list]")
	}
	if !templates.Exists(templateName) {
		return fmt.Errorf("unknown template %q (available: %s)", templateName, strings.Join(templates.Names(), ", "))
	}
	dir := fs.Arg(0)
	// The new function is source code the user shares and commits, so it gets
	// the modes of any checkout: 0755 for directories and 0644 for files.
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: source code, readable by everyone as in a checkout
		return err
	}
	files, err := templates.Render(templateName, templates.Variables{Name: filepath.Base(dir)})
	if err != nil {
		return err
	}
	names := make([]string, 0, len(files))
	for name, data := range files {
		dest := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil { //nolint:gosec // G301: source code, readable by everyone as in a checkout
			return err
		}
		if err := os.WriteFile(dest, data, 0o644); err != nil { //nolint:gosec // G306: source code, readable by everyone as in a checkout
			return err
		}
		names = append(names, name)
	}
	sort.Strings(names)
	if fs.json() {
		return printJSON(os.Stdout, map[string]any{"dir": dir, "template": templateName, "files": names})
	}
	fmt.Printf("initialized %s (template=%s)\n", dir, templateName)
	return nil
}

func fnCreate(args []string) error {
	fs := newFlags("fn create")
	var namespace, runtimeName string
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.StringVar(&runtimeName, "runtime", domain.RuntimeCSJS, "Runtime: "+strings.Join(domain.SupportedManifestRuntimes, ", "))
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return usageError("usage: cs fn create <name> [--namespace <ns>] [--runtime <runtime>]")
	}
	if runtimeName == "" || !domain.IsKnownRuntime(runtimeName) {
		return usageError(fmt.Sprintf("unknown runtime %q: use one of %s", runtimeName, strings.Join(domain.SupportedManifestRuntimes, ", ")))
	}
	name := fs.Arg(0)
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	body := api.CreateFunctionRequest{Name: name, Runtime: runtimeName, Entry: bundle.EntryFile(runtimeName), Handler: "default"}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/functions", cfg.Tenant, namespace)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPost, url, body)
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

// readBundleDir reads the files of the function in dir: manifest.json and
// the entry file of its runtime (function.js, function.py or module.wasm).
func readBundleDir(dir string) (map[string][]byte, domain.Manifest, error) {
	var manifest domain.Manifest
	raw, err := readLocalFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, manifest, newClientError(fmt.Sprintf("no manifest.json in %s", dir),
				"pass the directory of the function with --path, or write one with cs fn init <dir>", nil)
		}
		return nil, manifest, err
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, manifest, newClientError(fmt.Sprintf("%s is not valid JSON", filepath.Join(dir, "manifest.json")), "fix the manifest", err)
	}
	if !domain.IsKnownRuntime(manifest.Runtime) {
		return nil, manifest, newClientError(fmt.Sprintf("the manifest names an unknown runtime %q", manifest.Runtime),
			"use one of "+strings.Join(domain.SupportedManifestRuntimes, ", "), nil)
	}
	entry := bundle.EntryFile(manifest.Runtime)
	code, err := readLocalFile(filepath.Join(dir, entry))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, manifest, newClientError(fmt.Sprintf("no %s in %s", entry, dir),
				fmt.Sprintf("a %s function keeps its code in %s", domain.NormalizeRuntime(manifest.Runtime), entry), nil)
		}
		return nil, manifest, err
	}
	return map[string][]byte{"manifest.json": raw, entry: code}, manifest, nil
}

// localRunner runs a function on this machine for `cs fn test`. Its cs.kv
// lives only as long as the command, and cs.codeq.publish sends nothing.
func localRunner(runtimeName string) interface {
	Execute(context.Context, []byte, domain.InvocationRequest) runtime.ExecutionOutput
} {
	const maxResult, maxError, maxLog = 256 * 1024, 64 * 1024, 1024 * 1024
	switch domain.NormalizeRuntime(runtimeName) {
	case domain.RuntimeCSPython:
		return python.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, maxResult, maxError, maxLog)
	case domain.RuntimeCSWASM:
		return wasm.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, maxResult, maxError, maxLog)
	default:
		return runtime.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, maxResult, maxError, maxLog)
	}
}

func fnTest(args []string) error {
	fs := newFlags("fn test")
	var eventPath, path string
	fs.StringVar(&eventPath, "event", "", "Path to event JSON")
	fs.StringVar(&path, "path", ".", "Directory of the function")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageError(fmt.Sprintf("cs fn test takes the directory with --path: cs fn test --path %s", fs.Arg(0)))
	}
	files, manifest, err := readBundleDir(path)
	if err != nil {
		return err
	}
	bundleBytes, _, _, err := bundle.BuildCanonical(files)
	if err != nil {
		return err
	}
	event := map[string]any{}
	if eventPath != "" {
		eventRaw, err := readLocalFile(eventPath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(eventRaw, &event); err != nil {
			return err
		}
	}
	timeout := 3 * time.Second
	if manifest.Limits.TimeoutMS > 0 {
		timeout = time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond
	}
	out := localRunner(manifest.Runtime).Execute(context.Background(), bundleBytes, domain.InvocationRequest{
		ActivationID: uuid.NewString(),
		RequestID:    "req_" + uuid.NewString(),
		Tenant:       "local",
		Namespace:    "local",
		Ref:          domain.Ref{Function: "local", Version: 1},
		Trigger:      domain.Trigger{Type: "api", Source: map[string]any{}},
		Principal:    domain.Principal{Sub: "cli", Roles: []string{"role:app"}},
		DeadlineMS:   time.Now().Add(timeout).UnixMilli(),
		Event:        event,
	})
	raw, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(raw))
	if out.Status != "success" {
		return fmt.Errorf("runtime error: %s", out.Status)
	}
	return nil
}

func fnDraftUpload(args []string) error {
	fs := newFlags("fn draft upload")
	var namespace, path string
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.StringVar(&path, "path", ".", "Directory of the function")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return usageError("usage: cs fn draft upload <name> [--path <dir>]")
	}
	name := fs.Arg(0)
	files, _, err := readBundleDir(path)
	if err != nil {
		return err
	}
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	encoded := make(map[string]string, len(files))
	for file, data := range files {
		encoded[file] = base64.StdEncoding.EncodeToString(data)
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/functions/%s/draft", cfg.Tenant, namespace, name)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPut, url, api.UploadDraftRequest{Files: encoded})
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

func fnPublish(args []string) error {
	fs := newFlags("fn publish")
	var namespace, draftID, alias string
	var invokeHTTPRoles, invokeScheduleRoles, invokeCadenceRoles string
	var timeoutMS, memoryMB int
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.StringVar(&draftID, "draft", "", "Draft ID, from cs fn draft upload")
	fs.StringVar(&alias, "alias", "", "Alias to point at the new version")
	fs.IntVar(&timeoutMS, "timeout-ms", 0, "Timeout in milliseconds; without it, limits.timeoutMs of the manifest")
	fs.IntVar(&memoryMB, "memory-mb", 0, "Memory in MiB; without it, limits.memoryMb of the manifest")
	fs.StringVar(&invokeHTTPRoles, "invoke-http-roles", "", "Comma-separated roles allowed to invoke through the API and the gateway; without any, nobody can")
	fs.StringVar(&invokeScheduleRoles, "invoke-schedule-roles", "", "Comma-separated roles allowed for schedule invoke")
	fs.StringVar(&invokeCadenceRoles, "invoke-cadence-roles", "", "Comma-separated roles allowed for cadence invoke")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 || draftID == "" {
		return usageError("usage: cs fn publish <name> --draft <id>")
	}
	name := fs.Arg(0)
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	// A limit left at 0 is taken from the manifest by the control plane.
	body := api.PublishVersionRequest{
		DraftID: draftID,
		Alias:   alias,
		Config: domain.VersionConfig{
			Authz: domain.VersionAuthz{
				InvokeHTTPRoles:     splitCSV(invokeHTTPRoles),
				InvokeScheduleRoles: splitCSV(invokeScheduleRoles),
				InvokeCadenceRoles:  splitCSV(invokeCadenceRoles),
			},
		},
	}
	if fs.isSet("timeout-ms") {
		body.Config.TimeoutMS = timeoutMS
	}
	if fs.isSet("memory-mb") {
		body.Config.MemoryMB = memoryMB
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/functions/%s/versions", cfg.Tenant, namespace, name)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPost, url, body)
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

func fnAliasSet(args []string) error {
	fs := newFlags("fn alias set")
	var namespace string
	var version int64
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.Int64Var(&version, "version", 0, "Version")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 2 || version <= 0 {
		return usageError("usage: cs fn alias set <name> <alias> --version <n>")
	}
	name := fs.Arg(0)
	alias := fs.Arg(1)
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/functions/%s/aliases/%s", cfg.Tenant, namespace, name, alias)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPut, url, api.SetAliasRequest{Version: version})
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

func fnInvoke(args []string) error {
	fs := newFlags("fn invoke")
	var namespace, eventPath, mode string
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.StringVar(&eventPath, "event", "", "Path to event JSON")
	fs.StringVar(&mode, "mode", "sync", "sync|async")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return usageError("usage: cs fn invoke <function@alias|function@version>")
	}
	fnRef := fs.Arg(0)
	parts := strings.Split(fnRef, "@")
	if len(parts) != 2 {
		return usageError("ref must be function@alias or function@version")
	}
	name := parts[0]
	ref := parts[1]
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	event := map[string]any{}
	if eventPath != "" {
		raw, err := readLocalFile(eventPath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &event); err != nil {
			return err
		}
	}
	body := api.InvokeAPIRequest{Mode: mode, Event: event}
	if v, err := strconv.ParseInt(ref, 10, 64); err == nil {
		body.Ref.Version = v
	} else {
		body.Ref.Alias = ref
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/functions/%s:invoke", cfg.Tenant, namespace, name)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPost, url, body)
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return activationFailure(respBody)
}

// activationFailure returns the error of an invocation whose function ran
// and failed, or nil. The control plane answers such an invocation with 200
// and the status of the activation, so the HTTP status does not tell.
func activationFailure(answer []byte) error {
	var activation struct {
		ActivationID string                  `json:"activation_id"`
		Status       string                  `json:"status"`
		Error        *domain.InvocationError `json:"error"`
	}
	if json.Unmarshal(answer, &activation) != nil {
		return nil //nolint:nilerr // an answer that is not an activation tells of no failed function
	}
	switch activation.Status {
	case "error", "timeout":
	default:
		return nil
	}
	var cause error
	if e := activation.Error; e != nil && e.Message != "" {
		cause = errors.New(strings.TrimPrefix(e.Type+": "+e.Message, ": "))
	}
	return newRuntimeError(
		fmt.Sprintf("the function failed: activation %s ended with status %s", activation.ActivationID, activation.Status),
		"read the logs of the activation with cs fn logs --activation "+activation.ActivationID, cause)
}

func httpInvoke(args []string) error {
	fs := newFlags("http invoke")
	var method, data string
	fs.StringVar(&method, "X", http.MethodPost, "HTTP method")
	fs.StringVar(&data, "d", "", "Body or @file")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return usageError("usage: cs http invoke <path> [-X METHOD] [-d @file]")
	}
	path := fs.Arg(0)
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	body := []byte{}
	if data != "" {
		if strings.HasPrefix(data, "@") {
			body, err = readLocalFile(strings.TrimPrefix(data, "@"))
			if err != nil {
				return err
			}
		} else {
			body = []byte(data)
		}
	}
	target, err := resolveAPIPath(cfg.APIURL, path)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(context.Background(), method, target.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return unreachable(req, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(resp.Body)
	if fs.json() {
		answer := map[string]any{"status": resp.StatusCode}
		if json.Valid(respBody) {
			answer["body"] = json.RawMessage(respBody)
		} else {
			answer["body"] = string(respBody)
		}
		if err := printJSON(os.Stdout, answer); err != nil {
			return err
		}
	} else {
		fmt.Printf("status=%d\n%s\n", resp.StatusCode, string(respBody))
	}
	if resp.StatusCode >= 400 {
		return errors.New("server error")
	}
	return nil
}

func scheduleCreate(args []string) error {
	fs := newFlags("schedule create")
	var namespace, functionRef, payloadPath string
	var every int
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.StringVar(&functionRef, "fn", "", "function@alias|function@version")
	fs.StringVar(&payloadPath, "payload", "", "Path to JSON payload")
	fs.IntVar(&every, "every", 30, "Interval in seconds")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 || functionRef == "" {
		return usageError("usage: cs schedule create <name> --every 30 --fn reconcile@prod")
	}
	name := fs.Arg(0)
	refParts := strings.Split(functionRef, "@")
	if len(refParts) != 2 {
		return usageError("--fn must be function@alias|version")
	}
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	body := api.CreateScheduleRequest{Name: name, EverySeconds: every, OverlapPolicy: "skip", Ref: domain.Ref{Function: refParts[0]}}
	if v, err := strconv.ParseInt(refParts[1], 10, 64); err == nil {
		body.Ref.Version = v
	} else {
		body.Ref.Alias = refParts[1]
	}
	if payloadPath != "" {
		raw, err := readLocalFile(payloadPath)
		if err != nil {
			return err
		}
		var payload any
		if err := json.Unmarshal(raw, &payload); err != nil {
			return err
		}
		body.Payload = payload
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/schedules", cfg.Tenant, namespace)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPost, url, body)
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

func scheduleDelete(args []string) error {
	fs := newFlags("schedule delete")
	var namespace string
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return usageError("usage: cs schedule delete <name>")
	}
	name := fs.Arg(0)
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/schedules/%s", cfg.Tenant, namespace, name)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

func cadenceWorkerCreate(args []string) error {
	fs := newFlags("cadence worker create")
	var namespace, cadenceDomain, tasklist, workerID, activity string
	fs.StringVar(&namespace, "namespace", "default", "Namespace")
	fs.StringVar(&cadenceDomain, "domain", "", "Cadence domain")
	fs.StringVar(&tasklist, "tasklist", "", "Cadence tasklist")
	fs.StringVar(&workerID, "worker-id", "", "Worker ID")
	fs.StringVar(&activity, "activity", "", "ActivityType=function@alias")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 || cadenceDomain == "" || tasklist == "" || workerID == "" || activity == "" {
		return usageError("usage: cs cadence worker create <name> --domain d --tasklist t --worker-id w --activity Type=function@prod")
	}
	name := fs.Arg(0)
	activityParts := strings.Split(activity, "=")
	if len(activityParts) != 2 {
		return usageError("--activity must be ActivityType=function@alias|version")
	}
	refParts := strings.Split(activityParts[1], "@")
	if len(refParts) != 2 {
		return usageError("activity ref must be function@alias|version")
	}
	ref := domain.Ref{Function: refParts[0]}
	if v, err := strconv.ParseInt(refParts[1], 10, 64); err == nil {
		ref.Version = v
	} else {
		ref.Alias = refParts[1]
	}
	body := api.CreateWorkerBindingRequest{
		Name:        name,
		Domain:      cadenceDomain,
		Tasklist:    tasklist,
		WorkerID:    workerID,
		ActivityMap: map[string]domain.Ref{activityParts[0]: ref},
	}
	body.Pollers.Activity = 8
	body.Limits.MaxInflightTasks = 256

	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	url, err := endpoint(cfg.APIURL, "/v1/tenants/%s/namespaces/%s/cadence/workers", cfg.Tenant, namespace)
	if err != nil {
		return err
	}
	respBody, err := doJSON(cfg.Token, http.MethodPost, url, body)
	if err != nil {
		return err
	}
	printAnswer(respBody)
	return nil
}

func doJSON(token, method, url string, body any) ([]byte, error) {
	var payload io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		payload = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, url, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, unreachable(req, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("server error (%d): %s", resp.StatusCode, string(raw))
	}
	return raw, nil
}

// unreachable reports a request that got no answer at all: like an answer
// with an error, it is the server's failure (exit code 2), not the user's.
func unreachable(req *http.Request, err error) error {
	at := req.URL.Scheme + "://" + req.URL.Host
	return newServerError("could not reach the control plane at "+at,
		fmt.Sprintf("check --api-url of cs auth login and that the Sous server (cs-server) is running at %s", at), err)
}

func safePrefix(v string, n int) string {
	if len(v) <= n {
		return v
	}
	return v[:n]
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		value := strings.TrimSpace(p)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

// readLocalFile reads a file of the user's machine: one the user names, such
// as --event, or the session in the user's configuration directory. cs runs
// with the user's own permissions, so it may read whatever the user names.
func readLocalFile(path string) ([]byte, error) {
	return os.ReadFile(path) //nolint:gosec // G304: the user names the file, and cs reads it with the user's own permissions
}
