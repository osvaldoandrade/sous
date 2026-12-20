package api

// APIVersion is the version of the API this package describes.
const APIVersion = "v1"

// Info is the answer of GET /v1/info, which needs no token: the server, the
// version of the API it speaks, its limits and what it can do. A client reads
// it to negotiate before it sends anything else.
type Info struct {
	// Version is the release of the server, such as v1.2.3, or devel for a
	// build that is not a release.
	Version string `json:"version"`
	// APIVersion is the version of the API the server speaks: v1.
	APIVersion string       `json:"api_version"`
	Limits     InfoLimits   `json:"limits"`
	Features   InfoFeatures `json:"features"`
}

// InfoLimits are the limits of the installation.
type InfoLimits struct {
	// MaxBundleBytes is the largest bundle a draft or a version may have.
	MaxBundleBytes int `json:"max_bundle_bytes"`
	// MaxRequestBodyBytes is the largest JSON body the control plane reads.
	MaxRequestBodyBytes int `json:"max_request_body_bytes"`
	// MaxWebBodyBytes is the largest body the gateway passes to a function.
	MaxWebBodyBytes int `json:"max_web_body_bytes"`
	// MaxTimeoutMS is the longest timeout a version may have.
	MaxTimeoutMS int `json:"max_timeout_ms"`
	// MaxMemoryMB is the most memory a version may have.
	MaxMemoryMB int `json:"max_memory_mb"`
	// MaxConcurrency is the most runs of a version at once.
	MaxConcurrency int `json:"max_concurrency"`
	// DraftTTLSeconds is how long a draft can be published after its upload.
	DraftTTLSeconds int `json:"draft_ttl_seconds"`
}

// InfoFeatures say what the installation can do.
type InfoFeatures struct {
	// Runtimes are the runtimes it runs functions on, such as cs-js.
	Runtimes []string `json:"runtimes"`
	// Cadence says whether it is connected to Cadence, so that worker
	// bindings run functions.
	Cadence bool `json:"cadence"`
	// SigningRequired says whether a publish must carry a signature.
	SigningRequired bool `json:"signing_required"`
}
