package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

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
	// Name is the name of the function. When it is empty, the function is
	// the one the manifest names in its name, and the base name of the
	// directory when the manifest names none.
	Name string
	// Alias, when set, is pointed at the new version by the publish.
	Alias string
	// Config is the configuration of the version. Deploy fills in what the
	// server would: limits left at 0 take the manifest's, capabilities left
	// nil the manifest's, and a durability left empty or a sampling policy
	// left nil the manifest's. It sends the result, every field explicit.
	// The server refuses capabilities other than the manifest's, which are
	// the ones the runtimes apply, with CS_VALIDATION_FAILED: leave them nil.
	// Its Authz names the roles that may run the version: with none, nobody
	// can.
	Config api.VersionConfig
	// Sign, when set, gives the X-CS-Signature of the publish, which an
	// installation that requires signatures needs. It is called after the
	// upload, with what the signature covers; Ed25519Signer makes one. A
	// function whose manifest declares imports cannot be signed: Deploy
	// refuses it, with ErrNotSignable, before it sends anything.
	Sign func(ctx context.Context, req SignRequest) (string, error)
	// RequestID, when set, is sent as the X-Request-Id of each request of the
	// deploy, as client.RequestID sends it: an empty or blank one sends none,
	// and one that a header cannot hold stops the deploy, with
	// ErrInvalidArgument, before anything is sent.
	RequestID string
}

// SignRequest is what the signature of a publish covers: see
// wiki/Managing-Functions-Signing-and-SBOM.md. SigningPayload writes the
// bytes to sign from it.
type SignRequest struct {
	Tenant    string
	Namespace string
	Function  string
	// Draft is the draft the publish makes a version of. Its SHA256 is the
	// digest of the bundle the version gets, unless the manifest declares
	// imports, which the publish adds to the bundle: Deploy signs no such
	// function.
	Draft api.DraftUploaded
	// Config is the configuration the version is stored with, which the
	// signature covers: in a Deploy, the one the publish sends, the
	// manifest's limits and capabilities filled in.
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

// stringList is a list of strings of manifest.json. An item that is null is
// no string, and is refused, as the TypeScript and Rust SDKs refuse it:
// encoding/json would read it as "". A list that is null is absent.
type stringList []string

func (l *stringList) UnmarshalJSON(raw []byte) error {
	var items []*string
	if err := json.Unmarshal(raw, &items); err != nil {
		return err
	}
	if items == nil {
		*l = nil
		return nil
	}
	list := make(stringList, len(items))
	for i, item := range items {
		if item == nil {
			return fmt.Errorf("item %d of a list is null, not a string", i)
		}
		list[i] = *item
	}
	*l = list
	return nil
}

// manifest is what Deploy reads of manifest.json: the name of the function,
// which the server does not read, the fields that the server fills a
// configuration in with, and those that name files.
type manifest struct {
	Name       string `json:"name"`
	Runtime    string `json:"runtime"`
	Durability string `json:"durability"`
	Logs       string `json:"logs"`
	Limits     struct {
		TimeoutMS      int `json:"timeoutMs"`
		MemoryMB       int `json:"memoryMb"`
		MaxConcurrency int `json:"maxConcurrency"`
	} `json:"limits"`
	Capabilities struct {
		KV struct {
			Prefixes stringList `json:"prefixes"`
			Ops      stringList `json:"ops"`
		} `json:"kv"`
		CodeQ struct {
			PublishTopics stringList `json:"publishTopics"`
		} `json:"codeq"`
		HTTP struct {
			AllowHosts stringList `json:"allowHosts"`
			TimeoutMS  int        `json:"timeoutMs"`
		} `json:"http"`
		Invoke struct {
			Functions stringList `json:"functions"`
		} `json:"invoke"`
		Cadence struct {
			Domains stringList `json:"domains"`
		} `json:"cadence"`
	} `json:"capabilities"`
	Imports map[string]struct {
		Path string `json:"path"`
	} `json:"imports"`
	Sampling *struct {
		Mode          string  `json:"mode"`
		HeadPerMinute int     `json:"headPerMinute"`
		TailOnError   bool    `json:"tailOnError"`
		TailOnSlowMs  int     `json:"tailOnSlowMs"`
		Probability   float64 `json:"probability"`
	} `json:"sampling"`
}

// importPaths returns the files that the imports of the manifest name by
// path, in the order of their specifiers. A blank path names none, as on the
// server. A path must be one the server takes a file of a bundle under, since
// the server reads the import by its path as the manifest writes it:
// lib/zod.js, not ./lib/zod.js or ../shared/zod.js.
func (m manifest) importPaths() ([]string, error) {
	var paths []string
	for _, spec := range slices.Sorted(maps.Keys(m.Imports)) {
		p := m.Imports[spec].Path
		if strings.TrimSpace(p) == "" {
			continue
		}
		if !cleanRelative(p) {
			return nil, fmt.Errorf("%w: the import %q names %q, which is not a clean relative path inside the function directory: the server refuses such a file name",
				ErrInvalidArgument, spec, p)
		}
		paths = append(paths, p)
	}
	return paths, nil
}

// cleanRelative reports whether name is a path the server takes a file of a
// bundle under: not empty, not absolute, without a backslash, and without a
// segment that is empty, "." or "..".
func cleanRelative(name string) bool {
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, `\`) {
		return false
	}
	for segment := range strings.SplitSeq(name, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

// configFor returns cfg with the manifest's defaults filled in, as the server
// fills them in before it stores and verifies a configuration: limits left at
// 0 take the manifest's, capabilities left nil the manifest's, in the shape of
// the configuration, and a durability left empty or a sampling policy left
// nil the manifest's. A list the manifest leaves out is null in it, as on the
// server; invoke is there only when the manifest lists functions under it,
// and cadence only when it lists domains under it.
func (m manifest) configFor(cfg api.VersionConfig) api.VersionConfig {
	if cfg.Durability == "" {
		cfg.Durability = m.Durability
	}
	if cfg.Sampling == nil && m.Sampling != nil {
		s := m.Sampling
		cfg.Sampling = &api.SamplingPolicy{
			Mode: s.Mode, HeadPerMinute: s.HeadPerMinute, TailOnError: s.TailOnError,
			TailOnSlowMs: s.TailOnSlowMs, Probability: s.Probability,
		}
	}
	if cfg.Logs == "" {
		cfg.Logs = m.Logs
	}
	if cfg.TimeoutMS == 0 {
		cfg.TimeoutMS = m.Limits.TimeoutMS
	}
	if cfg.MemoryMB == 0 {
		cfg.MemoryMB = m.Limits.MemoryMB
	}
	if cfg.MaxConcurrency == 0 {
		cfg.MaxConcurrency = m.Limits.MaxConcurrency
	}
	if cfg.Capabilities == nil {
		caps := m.Capabilities
		cfg.Capabilities = map[string]any{
			"kv":    map[string]any{"prefixes": caps.KV.Prefixes, "ops": caps.KV.Ops},
			"codeq": map[string]any{"publish_topics": caps.CodeQ.PublishTopics},
			"http":  map[string]any{"allow_hosts": caps.HTTP.AllowHosts, "timeout_ms": caps.HTTP.TimeoutMS},
		}
		if len(caps.Invoke.Functions) > 0 {
			cfg.Capabilities["invoke"] = map[string]any{"functions": caps.Invoke.Functions}
		}
		if len(caps.Cadence.Domains) > 0 {
			cfg.Capabilities["cadence"] = map[string]any{"domains": caps.Cadence.Domains}
		}
	}
	return cfg
}

// functionName is the name of the function a deploy of dir publishes: the one
// of the options, or else the one the manifest names, or else the base name
// of the directory.
func functionName(opts DeployOptions, m manifest, dir string) (string, error) {
	if opts.Name != "" {
		return opts.Name, nil
	}
	if strings.TrimSpace(m.Name) != "" {
		return m.Name, nil
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	name := filepath.Base(abs)
	if name == string(filepath.Separator) {
		return "", fmt.Errorf("%w: the directory %s has no name to give the function: name it in the options or in manifest.json", ErrInvalidArgument, dir)
	}
	return name, nil
}

// Deploy publishes the function in dir: it reads manifest.json, creates the
// function when it does not exist, uploads a draft of its files, and
// publishes it as a new version, which the publish points Alias at.
//
// The function is the one opts names, or else the one the manifest names in
// its name, or else the one of the base name of dir.
//
// The files are manifest.json, the entry file of the runtime the manifest
// names (function.js for cs-js, function.py for cs-python, module.wasm for
// cs-wasm), and the files that its imports name by path. None may be outside
// dir, nor be read through a symbolic link that leads out of it. An import
// names its file by a clean relative path, such as lib/zod.js, which is how
// the server takes the files of a bundle: Deploy refuses another, with
// ErrInvalidArgument, before it sends anything.
//
// The publish sends the configuration the version is stored with: the one of
// opts with the manifest's limits and capabilities filled in, every field
// explicit, which is what Sign is given to sign. The creation and the publish
// carry Idempotency-Keys of their own, so that the client can repeat them.
func (s *FunctionsService) Deploy(ctx context.Context, dir string, opts DeployOptions) (DeployResult, error) {
	var result DeployResult
	m, files, err := readFunctionDir(dir)
	if err != nil {
		return result, fmt.Errorf("sous: deploy %s: %w", dir, err)
	}
	name, err := functionName(opts, m, dir)
	if err != nil {
		return result, fmt.Errorf("sous: deploy %s: %w", dir, err)
	}
	if opts.Sign != nil && len(m.Imports) > 0 {
		return result, fmt.Errorf("%w: the manifest in %s declares imports, which the publish adds to the bundle, so its sha256 is not known before the publish: deploy it unsigned, or without imports", ErrNotSignable, dir)
	}
	for file := range files {
		result.Files = append(result.Files, file)
	}
	sort.Strings(result.Files)

	runtime := m.Runtime
	if runtime == "" {
		runtime = defaultRuntime
	}
	// Every request of the deploy carries its request id.
	withID := func(more ...CallOption) []CallOption { return append(more, RequestID(opts.RequestID)) }
	detail, err := s.Get(ctx, name, withID()...)
	switch {
	case err == nil:
		result.Function = detail.Function
		if detail.Function.Runtime != "" && detail.Function.Runtime != runtime {
			return result, fmt.Errorf("%w: function %s runs on %s, and the manifest in %s names %s", ErrInvalidArgument, name, detail.Function.Runtime, dir, runtime)
		}
	case IsNotFound(err):
		entry, _ := entryFile(runtime)
		created, err := s.Create(ctx, api.CreateFunctionRequest{Name: name, Runtime: runtime, Entry: entry, Handler: "default"},
			withID(IdempotencyKey(NewIdempotencyKey()))...)
		if err != nil {
			return result, fmt.Errorf("sous: deploy %s: create the function: %w", name, err)
		}
		result.Function, result.Created = created, true
	default:
		return result, fmt.Errorf("sous: deploy %s: read the function: %w", name, err)
	}

	if result.Draft, err = s.UploadDraft(ctx, name, Draft{Files: files}, withID()...); err != nil {
		return result, fmt.Errorf("sous: deploy %s: upload the draft: %w", name, err)
	}

	config := m.configFor(opts.Config)
	publish := withID(IdempotencyKey(NewIdempotencyKey()))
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

// readFunctionDir reads manifest.json in dir and the files of the bundle,
// through an os.Root of dir: no name and no symbolic link leads out of it.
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
	imported, err := m.importPaths()
	if err != nil {
		return m, nil, err
	}
	files := map[string][]byte{"manifest.json": raw}
	for _, p := range append([]string{entry}, imported...) {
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
