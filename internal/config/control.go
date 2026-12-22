package config

import "errors"

// Control configures the control plane role (cs_control).
type Control struct {
	HTTP   HTTPServer `yaml:"http"`
	Limits struct {
		MaxBundleBytes  int `yaml:"max_bundle_bytes"`
		DraftTTLSeconds int `yaml:"draft_ttl_seconds"`
		ActTTLSeconds   int `yaml:"activation_ttl_seconds"`
	} `yaml:"limits"`
	// Subscriptions configures the in-process codeQ subscription
	// consumer launched by cs-control for E4.02 subscription triggers.
	// See wiki/Event-Sources-codeQ-Topics.md ("Subscription triggers").
	Subscriptions struct {
		// WorkerPoolDefault is the default pool size for unordered
		// bindings when the caller omits max_concurrency. Defaults to
		// 4 when zero or missing.
		WorkerPoolDefault int `yaml:"worker_pool_default"`
		// RefreshSeconds is the interval cs-control re-reads the set of
		// enabled bindings from persistence and reconciles its in-memory
		// consumer map. Defaults to 10 seconds when zero.
		RefreshSeconds int `yaml:"refresh_seconds"`
	} `yaml:"subscriptions"`
	// Publish controls the publish-time resolver (E5.01). The
	// curated-mirror allowlist is empty by default so no remote
	// fetching happens unless an operator opts in.
	Publish struct {
		Imports struct {
			AllowedMirrors    []string `yaml:"allowed_mirrors"`
			MaxBytesPerImport int      `yaml:"max_bytes_per_import"`
			TimeoutMS         int      `yaml:"timeout_ms"`
		} `yaml:"imports"`
	} `yaml:"publish"`
}

// validateLimits checks the limits of the control plane, which have no
// default.
func (c Control) validateLimits() error {
	if c.Limits.MaxBundleBytes <= 0 {
		return errors.New("cs_control.limits.max_bundle_bytes must be > 0")
	}
	if c.Limits.DraftTTLSeconds <= 0 {
		return errors.New("cs_control.limits.draft_ttl_seconds must be > 0")
	}
	if c.Limits.ActTTLSeconds <= 0 {
		return errors.New("cs_control.limits.activation_ttl_seconds must be > 0")
	}
	return nil
}
