package config

import (
	"os"
	"strconv"
)

// overrideEnv replaces the settings that the environment of the process
// names (CS_*) with their values there.
func overrideEnv(cfg *Config) {
	if v := os.Getenv("CS_CLUSTER_NAME"); v != "" {
		cfg.ClusterName = v
	}
	if v := os.Getenv("CS_ENVIRONMENT"); v != "" {
		cfg.Environment = v
	}
	if v := os.Getenv("CS_CEFASDB_ADDR"); v != "" {
		cfg.Plugins.Persistence.CefasDB.Addr = v
	}
	if v := os.Getenv("CS_CEFASDB_CREDENTIAL"); v != "" {
		cfg.Plugins.Persistence.CefasDB.Credential = v
	}
	if v := os.Getenv("CS_CODEQ_BASE_URL"); v != "" {
		cfg.Plugins.Messaging.CodeQ.BaseURL = v
	}
	if v := os.Getenv("CS_CODEQ_CREDENTIAL"); v != "" {
		cfg.Plugins.Messaging.CodeQ.Credential = v
	}
	if v := os.Getenv("CS_CODEQ_WORKER_ACCOUNT"); v != "" {
		cfg.Plugins.Messaging.CodeQ.Worker.Account = v
	}
	if v := os.Getenv("CS_CADENCE_ADDR"); v != "" {
		cfg.CSCadencePoller.Cadence.Addr = v
	}
	if v := os.Getenv("CS_TIKTI_INTROSPECTION_URL"); v != "" {
		cfg.Tikti.IntrospectionURL = v
		cfg.Plugins.AuthN.Tikti.IntrospectionURL = v
	}
	if v := os.Getenv("CS_TIKTI_API_KEY"); v != "" {
		cfg.Tikti.APIKey = v
		cfg.Plugins.AuthN.Tikti.APIKey = v
	}
	if v := os.Getenv("CS_TIKTI_CACHE_TTL_SECONDS"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			cfg.Tikti.CacheTTLSeconds = parsed
			cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = parsed
		}
	}
}
