package publish

import (
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The limits of the configuration of a version.
const (
	// MaxTimeoutMS is the longest a function may run: 15 minutes.
	MaxTimeoutMS = 900000
	// MinMemoryMB and MaxMemoryMB bound the memory of a function.
	MinMemoryMB = 16
	MaxMemoryMB = 4096
	// MaxConcurrency is the most runs of a version at once.
	MaxConcurrency = 100
)

// validateRequest checks what a publisher sent before anything is read. The
// error names the field at fault.
func validateRequest(req Request, secrets SecretRefs) error {
	if req.DraftID == "" {
		return cserrors.New(cserrors.CSValidationFailed, "draft_id is required").
			WithDetails(cserrors.FieldError{Field: "draft_id", Message: "is required"})
	}
	if err := ValidateConfig(req.Config, secrets); err != nil {
		invalid := cserrors.Wrap(cserrors.CSValidationFailed, err.Error(), err)
		var field *configError
		if errors.As(err, &field) {
			invalid = invalid.WithDetails(cserrors.FieldError{Field: "config." + field.field, Message: field.text})
		}
		return invalid
	}
	return nil
}

// configError is a field of a configuration that breaks its rule.
type configError struct {
	field, text string
	cause       error
}

// Error says which field breaks its rule, and how.
func (e *configError) Error() string { return e.text }

// Unwrap returns what made the field break its rule, if anything.
func (e *configError) Unwrap() error { return e.cause }

// ValidateConfig reports the first limit the configuration a publisher sent
// breaks. A zero limit, or no durability, logs or sampling, is valid: the
// manifest fills it. A sampling policy must pass domain.SamplingPolicy.Check, which
// asks Normalize.
// Secret references resolve inside the publishing tenant's subtree: secrets
// refuses one that tries to leave it here rather than at the first
// invocation.
func ValidateConfig(cfg domain.VersionConfig, secrets SecretRefs) error {
	if cfg.TimeoutMS != 0 && (cfg.TimeoutMS < 1 || cfg.TimeoutMS > MaxTimeoutMS) {
		return &configError{field: "timeout_ms", text: "timeout_ms out of range"}
	}
	if cfg.MemoryMB != 0 && (cfg.MemoryMB < MinMemoryMB || cfg.MemoryMB > MaxMemoryMB) {
		return &configError{field: "memory_mb", text: "memory_mb out of range"}
	}
	if cfg.MaxConcurrency != 0 && (cfg.MaxConcurrency < 1 || cfg.MaxConcurrency > MaxConcurrency) {
		return &configError{field: "max_concurrency", text: "max_concurrency out of range"}
	}
	if !domain.IsDurability(cfg.Durability) {
		return &configError{field: "durability", text: fmt.Sprintf("durability must be %s or %s", domain.DurabilitySync, domain.DurabilityAsync)}
	}
	if cfg.Sampling != nil {
		if err := cfg.Sampling.Check(); err != nil {
			return &configError{field: "sampling", text: err.Error(), cause: err}
		}
	}
	if !domain.IsLogsMode(cfg.Logs) {
		return &configError{field: "logs", text: fmt.Sprintf("logs must be %s or %s", domain.LogsEnd, domain.LogsLive)}
	}
	for _, raw := range cfg.Secrets {
		if err := secrets.CheckSecretRef(raw); err != nil {
			return &configError{field: "secrets", text: fmt.Sprintf("secrets: %v", err), cause: err}
		}
	}
	return nil
}
