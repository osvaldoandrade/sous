package api

// PublishVersionRequest is the body of POST .../functions/{name}/versions.
type PublishVersionRequest struct {
	DraftID string        `json:"draft_id"`
	Config  VersionConfig `json:"config"`
	// Alias, when set, is pointed at the new version.
	Alias string `json:"alias,omitempty"`
}

// VersionPublished is the answer of POST .../functions/{name}/versions.
type VersionPublished struct {
	PublishedAtMS int64 `json:"published_at_ms"`
	// SHA256 is the digest of the published bundle, imports included, in hex.
	SHA256  string `json:"sha256"`
	Version int64  `json:"version"`
}

// Version is a published version of a function, the answer of GET
// .../versions/{version} and an item of GET .../versions. It never
// changes.
type Version struct {
	Version       int64         `json:"version"`
	SHA256        string        `json:"sha256"`
	Config        VersionConfig `json:"config"`
	PublishedAtMS int64         `json:"published_at_ms"`
	// Signature is the signature the version was published with, if any.
	Signature *BundleSignature `json:"signature,omitempty"`
}

// VersionConfig is how a version runs. In a publish request, limits left at
// 0 take the values of the manifest, and missing durability, logs and
// sampling the manifest's. The capabilities are always the manifest's.
type VersionConfig struct {
	TimeoutMS      int               `json:"timeout_ms"`
	MemoryMB       int               `json:"memory_mb"`
	MaxConcurrency int               `json:"max_concurrency"`
	Env            map[string]string `json:"env"`
	// Capabilities are those of the manifest in the bundle, which the
	// runtime enforces: kv, codeq and http in the shape of the manifest's,
	// invoke, {"functions": [...]}, the functions of the tenant the function
	// may call with cs.invoke, when the manifest lists any, and cadence,
	// {"domains": [...]}, the Cadence domains of the tenant whose workflows
	// the function may start and talk to, when the manifest lists any. A
	// publish request may leave them out and gets the manifest's; one that
	// names others is refused with CS_VALIDATION_FAILED for
	// config.capabilities.
	Capabilities map[string]any `json:"capabilities"`
	Authz        VersionAuthz   `json:"authz"`
	// Secrets are references to secrets: NAME, NAME=provider/path or
	// NAME=provider/path#json-field:key.
	Secrets []string `json:"secrets,omitempty"`
	// Durability is when the activation of a call whose caller waits is
	// written: DurabilitySync, also when empty, or DurabilityAsync.
	Durability string `json:"durability,omitempty"`
	// Sampling is which activations of the version are kept in full, when
	// their trigger carries no policy of its own. Nil keeps every one.
	Sampling *SamplingPolicy `json:"sampling,omitempty"`
	// Logs is when the lines a function logs are written: LogsEnd, also
	// when empty, or LogsLive.
	Logs string `json:"logs,omitempty"`
}

// The values of VersionConfig.Durability.
const (
	// DurabilitySync writes the activation of a call whose caller waits
	// before the call is answered: a read right after the answer finds it.
	// It is the default.
	DurabilitySync = "sync"
	// DurabilityAsync writes it after the answer, with the activations of
	// other calls in one write. A read of the activation right after the
	// answer may not find it until the invoker wrote it, usually a few
	// milliseconds later. Calls with an Idempotency-Key, Cadence activities
	// and queued work are written before the answer whatever the version
	// says.
	DurabilityAsync = "async"
)

// The values of VersionConfig.Logs.
const (
	// LogsEnd writes the log of an activation whole with its final state:
	// until the function returns, the log reads as empty. It is the
	// default.
	LogsEnd = "end"
	// LogsLive also writes the lines while the function runs, a few at a
	// time, so that a reader that follows the log sees them within about a
	// second of their writing. The log is written whole at the end all the
	// same, and is kept whenever the activation is recorded, whatever its
	// sampling says of the log.
	LogsLive = "live"
)

// VersionAuthz are the roles that may run a version, by the way it is run.
type VersionAuthz struct {
	// InvokeHTTPRoles may run the version through the gateway or the
	// invoke route. None lets nobody.
	InvokeHTTPRoles     []string `json:"invoke_http_roles"`
	InvokeScheduleRoles []string `json:"invoke_schedule_roles"`
	InvokeCadenceRoles  []string `json:"invoke_cadence_roles"`
}

// BundleSignature is the Ed25519 signature a version was published with.
type BundleSignature struct {
	KID       string `json:"kid"`
	Algorithm string `json:"algorithm"`
	Sig       []byte `json:"sig"`
	SignedAt  int64  `json:"signed_at_ms,omitempty"`
}
