package publish

import (
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// validateRequest checks what a publisher sent before anything is read.
func validateRequest(req Request, secrets SecretRefs) error {
	if req.DraftID == "" {
		return cserrors.New(cserrors.CSValidationFailed, "draft_id is required")
	}
	if err := ValidateConfig(req.Config, secrets); err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, err.Error(), err)
	}
	return nil
}

// ValidateConfig reports the first limit the configuration a publisher sent
// breaks. A zero limit is valid: the manifest fills it. Secret references
// resolve inside the publishing tenant's subtree: secrets refuses one that
// tries to leave it here rather than at the first invocation.
func ValidateConfig(cfg domain.VersionConfig, secrets SecretRefs) error {
	if cfg.TimeoutMS != 0 && (cfg.TimeoutMS < 1 || cfg.TimeoutMS > 900000) {
		return errors.New("timeout_ms out of range")
	}
	if cfg.MemoryMB != 0 && (cfg.MemoryMB < 16 || cfg.MemoryMB > 4096) {
		return errors.New("memory_mb out of range")
	}
	if cfg.MaxConcurrency != 0 && (cfg.MaxConcurrency < 1 || cfg.MaxConcurrency > 100) {
		return errors.New("max_concurrency out of range")
	}
	for _, raw := range cfg.Secrets {
		if err := secrets.CheckSecretRef(raw); err != nil {
			return fmt.Errorf("secrets: %w", err)
		}
	}
	return nil
}

// withManifestDefaults fills the limits and capabilities a publisher left
// out of cfg with those of the manifest.
func withManifestDefaults(cfg domain.VersionConfig, m domain.Manifest) domain.VersionConfig {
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
		cfg.Capabilities = map[string]any{
			"kv":    map[string]any{"prefixes": m.Capabilities.KV.Prefixes, "ops": m.Capabilities.KV.Ops},
			"codeq": map[string]any{"publish_topics": m.Capabilities.CodeQ.PublishTopics},
			"http":  map[string]any{"allow_hosts": m.Capabilities.HTTP.AllowHosts, "timeout_ms": m.Capabilities.HTTP.TimeoutMS},
		}
	}
	return cfg
}
