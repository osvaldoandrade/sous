package domain

// Canonical runtime identifiers accepted by the manifest schema. The
// concrete adapters live in internal/runtime; the control plane consults
// runtime.DefaultRegistry at publish time to verify that an adapter is
// actually installed (and rejects with CS_RUNTIME_UNSUPPORTED otherwise).
const (
	RuntimeCSJS     = "cs-js"
	RuntimeCSPython = "cs-python"
	RuntimeCSWASM   = "cs-wasm"
)

// SupportedManifestRuntimes is the closed set of runtime identifiers the
// manifest validator accepts. Append-only: removing a value is a breaking
// change to the public manifest contract.
var SupportedManifestRuntimes = []string{
	RuntimeCSJS,
	RuntimeCSPython,
	RuntimeCSWASM,
}

// IsKnownRuntime reports whether s is one of SupportedManifestRuntimes. The
// empty string is also accepted because v1 manifests without a "runtime"
// field implicitly target cs-js; callers that need to materialise the
// default should use NormalizeRuntime.
func IsKnownRuntime(s string) bool {
	if s == "" {
		return true
	}
	for _, r := range SupportedManifestRuntimes {
		if r == s {
			return true
		}
	}
	return false
}

// NormalizeRuntime resolves the implicit cs-js default for empty runtime
// fields. It does not validate the input; callers should pair it with
// IsKnownRuntime.
func NormalizeRuntime(s string) string {
	if s == "" {
		return RuntimeCSJS
	}
	return s
}

// IsValidRuntimeVersion reports whether v matches the runtime version
// format. The empty string is accepted because RuntimeVersion is optional.
func IsValidRuntimeVersion(v string) bool {
	if v == "" {
		return true
	}
	return runtimeVersionPattern.MatchString(v)
}
