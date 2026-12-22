package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	"github.com/osvaldoandrade/sous/api"
)

// defaultRuntime is the runtime of a manifest that names none.
const defaultRuntime = "cs-js"

// entryFile returns the file a bundle of runtime runs, or false for a runtime
// that manifests may not name.
func entryFile(runtime string) (string, bool) {
	switch runtime {
	case "cs-js":
		return "function.js", true
	case "cs-python":
		return "function.py", true
	case "cs-wasm":
		return "module.wasm", true
	}
	return "", false
}

// DeployOptions configure Functions.Deploy.
type DeployOptions struct {
	// Name is the name of the function; the base name of the directory when
	// empty.
	Name string
	// Alias, when set, is pointed at the new version by the publish.
	Alias string
	// Config is the configuration of the version. Its limits left at 0 take
	// the manifest's, and its capabilities left nil the server takes from
	// the manifest. Its Authz names the roles that may run the version: with
	// none, nobody can.
	Config api.VersionConfig
	// Sign, when set, gives the X-CS-Signature of the publish, which an
	// installation that requires signatures needs. It is called after the
	// upload, with what the signature covers.
	Sign func(ctx context.Context, req SignRequest) (string, error)
}

// SignRequest is what the signature of a publish covers: see
// wiki/Managing-Functions-Signing-and-SBOM.md.
type SignRequest struct {
	Tenant    string
	Namespace string
	Function  string
	// Draft is the draft the publish makes a version of. Its SHA256 is the
	// digest of the bundle the version gets, unless the manifest declares
	// imports, which the publish adds to it.
	Draft api.DraftUploaded
	// Config is the configuration the publish sends, the manifest's limits
	// filled in.
	Config api.VersionConfig
}

// DeployResult is what Functions.Deploy did. After an error it holds the
// steps that were done.
type DeployResult struct {
	// Function is the function, as created or as it was.
	Function api.Function
	// Created says that the function did not exist and was created.
	Created bool
	// Files are the paths of the files of the bundle, sorted.
	Files []string
	// Draft is the uploaded draft.
	Draft api.DraftUploaded
	// Version is the published version.
	Version api.VersionPublished
	// Alias is the alias that points at the version, if any.
	Alias string
}

// manifest is what Deploy reads of manifest.json.
type manifest struct {
	Runtime string `json:"runtime"`
	Limits  struct {
		TimeoutMS      int `json:"timeoutMs"`
		MemoryMB       int `json:"memoryMb"`
		MaxConcurrency int `json:"maxConcurrency"`
	} `json:"limits"`
	Imports map[string]struct {
		Path string `json:"path"`
	} `json:"imports"`
}

// Deploy publishes the function in dir: it reads manifest.json, creates the
// function when it does not exist, uploads a draft of its files, and
// publishes it as a new version, which the publish points Alias at.
//
// The files are manifest.json, the entry file of the runtime the manifest
// names (function.js for cs-js, function.py for cs-python, module.wasm for
// cs-wasm), and the files that its imports name by path. None may be outside
// dir. The creation and the publish carry Idempotency-Keys of their own, so
// that the client can repeat them.
func (s *FunctionsService) Deploy(ctx context.Context, dir string, opts DeployOptions) (DeployResult, error) {
	var result DeployResult
	name := opts.Name
	if name == "" {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return result, fmt.Errorf("sous: deploy %s: %w", dir, err)
		}
		name = filepath.Base(abs)
	}
	m, files, err := readFunctionDir(dir)
	if err != nil {
		return result, fmt.Errorf("sous: deploy %s: %w", dir, err)
	}
	for file := range files {
		result.Files = append(result.Files, file)
	}
	sort.Strings(result.Files)

	runtime := m.Runtime
	if runtime == "" {
		runtime = defaultRuntime
	}
	detail, err := s.Get(ctx, name)
	switch {
	case err == nil:
		result.Function = detail.Function
		if detail.Function.Runtime != "" && detail.Function.Runtime != runtime {
			return result, fmt.Errorf("%w: function %s runs on %s, and the manifest in %s names %s", ErrInvalidArgument, name, detail.Function.Runtime, dir, runtime)
		}
	case IsNotFound(err):
		entry, _ := entryFile(runtime)
		created, err := s.Create(ctx, api.CreateFunctionRequest{Name: name, Runtime: runtime, Entry: entry, Handler: "default"},
			IdempotencyKey(NewIdempotencyKey()))
		if err != nil {
			return result, fmt.Errorf("sous: deploy %s: create the function: %w", name, err)
		}
		result.Function, result.Created = created, true
	default:
		return result, fmt.Errorf("sous: deploy %s: read the function: %w", name, err)
	}

	if result.Draft, err = s.UploadDraft(ctx, name, Draft{Files: files}); err != nil {
		return result, fmt.Errorf("sous: deploy %s: upload the draft: %w", name, err)
	}

	config := opts.Config
	config.TimeoutMS = firstSet(config.TimeoutMS, m.Limits.TimeoutMS)
	config.MemoryMB = firstSet(config.MemoryMB, m.Limits.MemoryMB)
	config.MaxConcurrency = firstSet(config.MaxConcurrency, m.Limits.MaxConcurrency)
	publish := []CallOption{IdempotencyKey(NewIdempotencyKey())}
	if opts.Sign != nil {
		signature, err := opts.Sign(ctx, SignRequest{
			Tenant: s.c.tenant, Namespace: s.c.namespace, Function: name, Draft: result.Draft, Config: config,
		})
		if err != nil {
			return result, fmt.Errorf("sous: deploy %s: sign the publish: %w", name, err)
		}
		publish = append(publish, Signature(signature))
	}
	req := api.PublishVersionRequest{DraftID: result.Draft.DraftID, Config: config, Alias: opts.Alias}
	if result.Version, err = s.c.Versions.Publish(ctx, name, req, publish...); err != nil {
		return result, fmt.Errorf("sous: deploy %s: publish the draft %s: %w", name, result.Draft.DraftID, err)
	}
	result.Alias = opts.Alias
	return result, nil
}

// readFunctionDir reads manifest.json in dir and the files of the bundle.
func readFunctionDir(dir string) (manifest, map[string][]byte, error) {
	var m manifest
	root, err := os.OpenRoot(dir)
	if err != nil {
		return m, nil, err
	}
	defer func() { _ = root.Close() }()
	raw, err := root.ReadFile("manifest.json")
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return m, nil, fmt.Errorf("%w: no manifest.json in %s", err, dir)
		}
		return m, nil, err
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, nil, fmt.Errorf("manifest.json is not valid JSON: %w", err)
	}
	runtime := m.Runtime
	if runtime == "" {
		runtime = defaultRuntime
	}
	entry, ok := entryFile(runtime)
	if !ok {
		return m, nil, fmt.Errorf("%w: the manifest names the runtime %q, which is not cs-js, cs-python or cs-wasm", ErrInvalidArgument, m.Runtime)
	}
	files := map[string][]byte{"manifest.json": raw}
	paths := []string{entry}
	for _, imp := range m.Imports {
		if imp.Path != "" {
			paths = append(paths, imp.Path)
		}
	}
	for _, p := range paths {
		if _, done := files[p]; done {
			continue
		}
		data, err := root.ReadFile(filepath.FromSlash(p))
		if err != nil {
			return m, nil, fmt.Errorf("read %s of the bundle: %w", p, err)
		}
		files[p] = data
	}
	return m, files, nil
}

// firstSet returns the first of its values that is not 0, or 0.
func firstSet(values ...int) int {
	for _, v := range values {
		if v != 0 {
			return v
		}
	}
	return 0
}
