package domain

// VersionAuthz are the roles a caller needs to invoke a version, per way of
// invoking it.
type VersionAuthz struct {
	InvokeHTTPRoles     []string `json:"invoke_http_roles"`
	InvokeScheduleRoles []string `json:"invoke_schedule_roles"`
	InvokeCadenceRoles  []string `json:"invoke_cadence_roles"`
}

// VersionConfig is the configuration a version is published with. It never
// changes once the version exists.
type VersionConfig struct {
	TimeoutMS      int               `json:"timeout_ms"`
	MemoryMB       int               `json:"memory_mb"`
	MaxConcurrency int               `json:"max_concurrency"`
	Env            map[string]string `json:"env"`
	Capabilities   map[string]any    `json:"capabilities"`
	Authz          VersionAuthz      `json:"authz"`
	// Secrets is the list of secret references the function wants
	// injected at activation start. Each entry is a wire-friendly
	// string parsed by internal/plugins/secrets.ParseRef; accepted
	// forms are:
	//
	//   "NAME"                              -> path == name
	//   "NAME=provider/path"                -> explicit path
	//   "NAME=provider/path#json-field:key" -> extract one field
	//
	// The cs-invoker-pool asks the configured secrets provider
	// (E6.01) to resolve each reference and exposes the values to
	// user code via cs.env.get(NAME). Secret material is never
	// persisted in the bundle, the database, or activation results — see
	// wiki/Operators-Security.md "Secrets" and internal/plugins/secrets.
	Secrets []string `json:"secrets,omitempty"`
	// Durability is when the record of an invocation whose caller waits is
	// written: DurabilitySync, also when empty, or DurabilityAsync. The
	// signature of a version covers it when it is DurabilityAsync.
	Durability string `json:"durability,omitempty"`
	// Sampling is which activations of the version are kept in full, when
	// their trigger carries no policy of its own: nil keeps every one. The
	// signature of a version covers it when it is set.
	Sampling *SamplingPolicy `json:"sampling,omitempty"`
	// Logs is when the lines of the log of an invocation are written:
	// LogsEnd, also when empty, or LogsLive. The signature of a version
	// covers it when it is LogsLive.
	Logs string `json:"logs,omitempty"`
}

// Function is a function of a namespace: its name, runtime, entry and
// handler. DeletedAtMS marks a function whose delete has started.
type Function struct {
	Tenant      string `json:"tenant"`
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	Runtime     string `json:"runtime"`
	Entry       string `json:"entry"`
	Handler     string `json:"handler"`
	CreatedAtMS int64  `json:"created_at_ms"`
	// Generation is a random token written when the function is created,
	// another for each function created under the name. A function created
	// before functions had one has none.
	Generation  string `json:"generation,omitempty"`
	DeletedAtMS *int64 `json:"deleted_at_ms"`
}

// Incarnation tells a function apart from the functions that had its name
// before it, or have it after its delete: by its generation, and by its
// creation time, which alone tells apart the functions created before
// functions had a generation.
type Incarnation struct {
	Generation  string
	CreatedAtMS int64
}

// Incarnation returns what tells f apart from the other functions of its
// name.
func (f Function) Incarnation() Incarnation {
	return Incarnation{Generation: f.Generation, CreatedAtMS: f.CreatedAtMS}
}

// Draft is code uploaded for a function and not yet published. Publishing
// consumes it.
type Draft struct {
	DraftID     string            `json:"draft_id"`
	SHA256      string            `json:"sha256"`
	Files       map[string]string `json:"files"`
	CreatedAtMS int64             `json:"created_at_ms"`
	ExpiresAtMS int64             `json:"expires_at_ms"`
	Consumed    bool              `json:"consumed,omitempty"`
}

// Version is an immutable, numbered publication of a function: the SHA-256
// of its bundle, its configuration and, when signed, its signature.
type Version struct {
	Version       int64         `json:"version"`
	SHA256        string        `json:"sha256"`
	Config        VersionConfig `json:"config"`
	PublishedAtMS int64         `json:"published_at_ms"`
	// Signature is the optional E5.02 publish-time signature record.
	// Present when the publisher supplied a valid signature (or when
	// plugins.signing.required is true; the publish handler rejects
	// missing signatures in that mode). nil for legacy versions
	// published before E5.02 — the invoker enforces re-verification
	// only when this field is non-nil, so the roll-out is backward
	// compatible. See wiki/Operators-Security.md.
	Signature *BundleSignature `json:"signature,omitempty"`
}

// Alias is a name of a function that points at one of its versions.
type Alias struct {
	Alias       string `json:"alias"`
	Version     int64  `json:"version"`
	UpdatedAtMS int64  `json:"updated_at_ms"`
}

// WithManifestDefaults returns c with the limits, the capabilities, the
// durability, the logs and the sampling it leaves out taken from m: the
// configuration a version is published, stored and signed with. The
// capabilities of a manifest have invoke only when the manifest lists
// functions under it, and cadence only when it lists domains under it, so
// that the configuration of one that lists neither has the form it had
// before functions could call functions or Cadence, and the signatures made
// then still verify.
func (c VersionConfig) WithManifestDefaults(m Manifest) VersionConfig {
	if c.Durability == "" {
		c.Durability = m.Durability
	}
	if c.Sampling == nil {
		c.Sampling = m.Sampling.Policy()
	}
	if c.Logs == "" {
		c.Logs = m.Logs
	}
	if c.TimeoutMS == 0 {
		c.TimeoutMS = m.Limits.TimeoutMS
	}
	if c.MemoryMB == 0 {
		c.MemoryMB = m.Limits.MemoryMB
	}
	if c.MaxConcurrency == 0 {
		c.MaxConcurrency = m.Limits.MaxConcurrency
	}
	if c.Capabilities == nil {
		c.Capabilities = m.Capabilities.Config()
	}
	return c
}

// Config returns the capabilities in the shape a version's configuration has
// them: kv with prefixes and ops, codeq with publish_topics, http with
// allow_hosts and timeout_ms, invoke with functions only when it lists any,
// and cadence with domains only when it lists any. They are the capabilities
// a runtime applies, read from the manifest in the bundle; the configuration
// repeats them.
func (c ManifestCapabilities) Config() map[string]any {
	caps := map[string]any{
		"kv":    map[string]any{"prefixes": c.KV.Prefixes, "ops": c.KV.Ops},
		"codeq": map[string]any{"publish_topics": c.CodeQ.PublishTopics},
		"http":  map[string]any{"allow_hosts": c.HTTP.AllowHosts, "timeout_ms": c.HTTP.TimeoutMS},
	}
	if c.Invoke != nil && len(c.Invoke.Functions) > 0 {
		caps["invoke"] = map[string]any{"functions": c.Invoke.Functions}
	}
	if c.Cadence != nil && len(c.Cadence.Domains) > 0 {
		caps["cadence"] = map[string]any{"domains": c.Cadence.Domains}
	}
	return caps
}
