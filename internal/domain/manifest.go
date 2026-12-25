package domain

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// ManifestLimits are the limits a function declares in its manifest.
type ManifestLimits struct {
	TimeoutMS      int `json:"timeoutMs"`
	MemoryMB       int `json:"memoryMb"`
	MaxConcurrency int `json:"maxConcurrency"`
}

// The operations on keys a manifest may grant (ManifestKVCaps.Ops), each
// the name of its host call: kv.get, kv.set, kv.del, kv.incr and kv.setIf.
const (
	KVOpGet   = "get"
	KVOpSet   = "set"
	KVOpDel   = "del"
	KVOpIncr  = "incr"
	KVOpSetIf = "setIf"
)

// KVOps are the operations on keys a manifest may grant.
var KVOps = []string{KVOpGet, KVOpSet, KVOpDel, KVOpIncr, KVOpSetIf}

// ManifestKVCaps are the keys of cs.kv a function may use, by prefix, and the
// operations it may do on them.
type ManifestKVCaps struct {
	Prefixes []string `json:"prefixes"`
	Ops      []string `json:"ops"`
}

// ManifestCodeQCaps are the codeQ topics a function may publish to.
type ManifestCodeQCaps struct {
	PublishTopics []string `json:"publishTopics"`
}

// ManifestHTTPCaps are the hosts cs.http.fetch may reach and how long a
// request may take.
type ManifestHTTPCaps struct {
	AllowHosts []string `json:"allowHosts"`
	TimeoutMS  int      `json:"timeoutMs"`
}

// ManifestCapabilities are the side effects a function declares; any other
// is refused while it runs.
type ManifestCapabilities struct {
	KV    ManifestKVCaps    `json:"kv"`
	CodeQ ManifestCodeQCaps `json:"codeq"`
	HTTP  ManifestHTTPCaps  `json:"http"`
	// Invoke lists the functions the function may call (cs.invoke). Nil, as
	// in a manifest without the section, lets it call none.
	Invoke *ManifestInvokeCaps `json:"invoke,omitempty"`
	// Cadence lists the Cadence domains whose workflows the function may
	// start and talk to (cs.cadence.startWorkflow and the calls beside
	// it). Nil, as in a manifest without the section, lets it use none.
	Cadence *ManifestCadenceCaps `json:"cadence,omitempty"`
}

// ManifestImport declares a single JavaScript dependency that the publisher
// wants frozen into the bundle. Exactly one of URL or Path must be set:
//
//   - URL: an http(s) URL pointing at a curated mirror. The control plane
//     fetches the bytes at publish time, verifies them, and freezes them
//     into the bundle under deps/. The host must appear in the configured
//     allowlist (see publish.imports.allowed_mirrors in
//     wiki/Operators-Configuration-Reference.md).
//   - Path: a path inside the uploaded bundle (e.g. "lib/zod.js"). The
//     control plane copies the bytes into deps/ unchanged.
//
// Integrity is optional but, when present, must be a SubResource Integrity
// hash of the form "sha256-<base64>" or "sha384-<base64>". When the
// publisher omits Integrity the control plane fills it in from the bytes
// it actually fetched and freezes the result. The runtime never trusts a
// remote fetch at invoke time — only the frozen import map is consulted.
type ManifestImport struct {
	URL       string `json:"url,omitempty"`
	Path      string `json:"path,omitempty"`
	Integrity string `json:"integrity,omitempty"`
}

// Manifest is manifest.json, the description a function's bundle carries:
// its runtime, entry and handler, limits, capabilities and imports.
type Manifest struct {
	Schema       string               `json:"schema"`
	Runtime      string               `json:"runtime"`
	Entry        string               `json:"entry"`
	Handler      string               `json:"handler"`
	Limits       ManifestLimits       `json:"limits"`
	Capabilities ManifestCapabilities `json:"capabilities"`
	// Optional pin for the runtime adapter version, e.g. "cs-js@1",
	// "node20-goja", "python3.12", "wasi-preview1". When empty the control
	// plane picks the latest installed version of the declared runtime.
	// Appended at the bottom of the struct so existing v1 manifests that
	// lack the field round-trip with byte-identical JSON encoding.
	RuntimeVersion string `json:"runtimeVersion,omitempty"`
	// Imports is the publisher-declared JS dependency map: bare specifier
	// → ManifestImport. Resolution runs once in cs-control at publish
	// time and is frozen into the bundle; the cs-js runtime resolves
	// import statements against the frozen copy with zero network egress.
	// An optional field — when nil or empty the bundle has no
	// dependencies and behaves exactly like a v0.1 single-file function.
	// See wiki/Creating-Functions-JavaScript.md and roadmap task E5.01.
	Imports map[string]ManifestImport `json:"imports,omitempty"`
	// Cadence is the optional Cadence-aware section of the manifest. When
	// nil the function defaults to Cadence Activity semantics (the v0.1
	// behaviour). When Cadence.Kind == "workflow" the control plane runs
	// the publish-time static determinism linter from
	// internal/cadence/determinism and rejects any banned API usage with
	// CS_WORKFLOW_NON_DETERMINISTIC. See wiki/Event-Sources-Cadence-Activities.md
	// "Determinism rules" and roadmap task E8.03.
	Cadence *CadenceConfig `json:"cadence,omitempty"`
	// Durability is when the record of an invocation whose caller waits is
	// written: DurabilitySync, the default when empty, or DurabilityAsync.
	// A publish that names none in its configuration takes this one.
	Durability string `json:"durability,omitempty"`
	// Sampling is which activations of the function are kept in full: nil,
	// as in a manifest without the section, keeps every one. A publish that
	// names none in its configuration takes this one.
	Sampling *ManifestSampling `json:"sampling,omitempty"`
	// Logs is when the lines the function logs are written: LogsEnd, the
	// default when empty, or LogsLive. A publish that names none in its
	// configuration takes this one.
	Logs string `json:"logs,omitempty"`
}

// Validate reports the first rule of the manifest schema that m breaks.
func (m Manifest) Validate() error {
	if m.Schema != "cs.function.script.v1" {
		return fmt.Errorf("unsupported schema")
	}
	if !IsKnownRuntime(m.Runtime) {
		return fmt.Errorf("unsupported runtime")
	}
	if !IsValidRuntimeVersion(m.RuntimeVersion) {
		return fmt.Errorf("runtimeVersion has invalid format")
	}
	if !IsDurability(m.Durability) {
		return fmt.Errorf("durability must be %s or %s", DurabilitySync, DurabilityAsync)
	}
	if m.Sampling != nil {
		if err := m.Sampling.Policy().Check(); err != nil {
			return err
		}
	}
	if !IsLogsMode(m.Logs) {
		return fmt.Errorf("logs must be %s or %s", LogsEnd, LogsLive)
	}
	if strings.TrimSpace(m.Entry) == "" {
		return fmt.Errorf("entry is required")
	}
	if !entryPattern.MatchString(m.Entry) {
		return fmt.Errorf("entry has invalid characters")
	}
	if m.Handler != "default" {
		return fmt.Errorf("handler must be default")
	}
	if m.Limits.TimeoutMS < 1 || m.Limits.TimeoutMS > 900000 {
		return fmt.Errorf("timeoutMs out of range")
	}
	if m.Limits.MemoryMB < 16 || m.Limits.MemoryMB > 4096 {
		return fmt.Errorf("memoryMb out of range")
	}
	if m.Limits.MaxConcurrency < 1 || m.Limits.MaxConcurrency > 100 {
		return fmt.Errorf("maxConcurrency out of range")
	}
	if m.Capabilities.KV.Prefixes == nil || m.Capabilities.KV.Ops == nil {
		return fmt.Errorf("kv capabilities are required")
	}
	if len(m.Capabilities.KV.Prefixes) > 64 {
		return fmt.Errorf("kv prefixes exceed limit")
	}
	for _, p := range m.Capabilities.KV.Prefixes {
		if len(p) < 1 || len(p) > 256 {
			return fmt.Errorf("kv prefix length out of range")
		}
	}
	if len(m.Capabilities.KV.Ops) > len(KVOps) {
		return fmt.Errorf("kv ops exceed limit")
	}
	for _, op := range m.Capabilities.KV.Ops {
		if !slices.Contains(KVOps, op) {
			return fmt.Errorf("kv op not allowed")
		}
	}
	if m.Capabilities.CodeQ.PublishTopics == nil {
		return fmt.Errorf("codeq capabilities are required")
	}
	if len(m.Capabilities.CodeQ.PublishTopics) > 64 {
		return fmt.Errorf("codeq publishTopics exceed limit")
	}
	for _, topic := range m.Capabilities.CodeQ.PublishTopics {
		if len(topic) < 1 || len(topic) > 256 {
			return fmt.Errorf("codeq publishTopic length out of range")
		}
		if IsReservedTopic(topic) {
			return fmt.Errorf("codeq publishTopic %q is in the reserved %q namespace", topic, ReservedTopicPrefix)
		}
	}
	if m.Capabilities.HTTP.AllowHosts == nil {
		return fmt.Errorf("http capabilities are required")
	}
	if len(m.Capabilities.HTTP.AllowHosts) > 128 {
		return fmt.Errorf("http allowHosts exceed limit")
	}
	for _, host := range m.Capabilities.HTTP.AllowHosts {
		if len(host) < 1 || len(host) > 253 {
			return fmt.Errorf("http allowHost length out of range")
		}
	}
	if m.Capabilities.HTTP.TimeoutMS < 1 || m.Capabilities.HTTP.TimeoutMS > 30000 {
		return fmt.Errorf("http timeoutMs out of range")
	}
	if invoke := m.Capabilities.Invoke; invoke != nil {
		if err := invoke.validate(); err != nil {
			return err
		}
	}
	if cadence := m.Capabilities.Cadence; cadence != nil {
		if err := cadence.validate(); err != nil {
			return err
		}
	}
	// Imports validation. Optional; when present, each entry must declare
	// exactly one source (url or path) and the specifier must be non-empty.
	// Integrity, when set, must use an algorithm prefix we support.
	if len(m.Imports) > 128 {
		return fmt.Errorf("imports exceed limit")
	}
	for spec, imp := range m.Imports {
		if strings.TrimSpace(spec) == "" {
			return fmt.Errorf("imports specifier is empty")
		}
		if len(spec) > 256 {
			return fmt.Errorf("imports specifier too long")
		}
		hasURL := strings.TrimSpace(imp.URL) != ""
		hasPath := strings.TrimSpace(imp.Path) != ""
		if hasURL == hasPath {
			return fmt.Errorf("imports[%q]: exactly one of url or path is required", spec)
		}
		if imp.Integrity != "" {
			if !strings.HasPrefix(imp.Integrity, "sha256-") && !strings.HasPrefix(imp.Integrity, "sha384-") {
				return fmt.Errorf("imports[%q]: integrity must use sha256-/sha384- prefix", spec)
			}
		}
	}
	return nil
}

// ParseManifest decodes manifest.json and validates it.
func ParseManifest(raw []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, err
	}
	return m, m.Validate()
}
