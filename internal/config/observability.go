package config

// Metrics is what the metrics the processes serve at /metrics carry
// (server.metrics).
type Metrics struct {
	// FunctionLabels has cs_invocations_total and
	// cs_invocation_duration_seconds carry the namespace and the function of
	// each invocation. Their series then grow with the functions of the
	// installation, without bound; by default they are by tenant, trigger,
	// runtime and outcome.
	FunctionLabels bool `yaml:"function_labels"`
}
