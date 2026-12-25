// Package config reads the configuration of cs-server: the one YAML file a
// process starts with, and the few environment variables that override it.
// Config is the whole file; each section has a type and a file of its own,
// with its defaults and its checks.
package config

import (
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config is the configuration of a cs-server process. Load reads it from a
// file; a Config built in code, as tests build them, takes the zero value
// of every setting it does not name.
type Config struct {
	ClusterName string `yaml:"cluster_name"`
	Environment string `yaml:"environment"`

	// Server holds what every role of the process shares.
	Server Server `yaml:"server"`

	// Legacy fields kept for backward compatibility.
	Tikti LegacyTikti `yaml:"tikti"`

	Plugins Plugins `yaml:"plugins"`

	CSControl       Control       `yaml:"cs_control"`
	CSHTTPGateway   Gateway       `yaml:"cs_http_gateway"`
	CSInvokerPool   InvokerPool   `yaml:"cs_invoker_pool"`
	CSScheduler     Scheduler     `yaml:"cs_scheduler"`
	CSCadencePoller CadencePoller `yaml:"cs_cadence_poller"`
}

// Load reads the configuration file at path (the --config flag), applies the
// overrides of the environment and the defaults, and checks the result.
func Load(path string) (Config, error) {
	var cfg Config
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return cfg, err
	}
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return cfg, err
	}
	overrideEnv(&cfg)
	syncPluginConfig(&cfg)
	// A configuration file that does not say runs functions in processes of
	// their own. A Config built in code, as tests build them, runs them in
	// place unless it says otherwise.
	if strings.TrimSpace(cfg.CSInvokerPool.Isolation.Mode) == "" {
		cfg.CSInvokerPool.Isolation.Mode = defaultIsolation()
	}
	// Nor does it run a cs-python interpreter unisolated unless it says so.
	if strings.TrimSpace(cfg.CSInvokerPool.Isolation.Python) == "" {
		cfg.CSInvokerPool.Isolation.Python = PythonIsolationNamespaces
	}
	// One that names no address for the Cadence poller keeps the port the
	// role always had.
	if strings.TrimSpace(cfg.CSCadencePoller.HTTP.Addr) == "" {
		cfg.CSCadencePoller.HTTP.Addr = DefaultCadencePollerAddr
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate checks the configuration and returns the first setting that is
// missing or wrong.
func (c Config) Validate() error {
	for _, check := range []func() error{
		c.validateIdentity,
		c.Plugins.validate,
		c.validateListeners,
		c.CSControl.validateLimits,
		c.CSInvokerPool.validate,
		c.CSCadencePoller.validate,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}
