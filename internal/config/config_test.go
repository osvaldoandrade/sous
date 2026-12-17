package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadRejectsMissingRequiredFields(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("cluster_name: cs\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestLoadWithEnvOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	data := `
cluster_name: cs
environment: prod
tikti:
  introspection_url: https://tikti.example.com/introspect
  cache_ttl_seconds: 60
plugins:
  authn:
    tikti:
      issuer_url: https://tikti.example.com/
      audience: sous
  messaging:
    codeq:
      base_url: http://codeq:8080
cs_control:
  http:
    addr: :8080
  limits:
    max_bundle_bytes: 16777216
    draft_ttl_seconds: 86400
    activation_ttl_seconds: 604800
cs_http_gateway:
  http:
    addr: :8081
  limits:
    max_body_bytes: 1
    max_header_bytes: 1
    max_query_bytes: 1
  rate_limits:
    tenant_rps: 1
    function_rps: 1
cs_invoker_pool:
  http:
    addr: :8082
  workers:
    threads: 1
    max_inflight: 1
  cache:
    bundles_max: 1
    bytes_max: 1
  limits:
    max_result_bytes: 1
    max_error_bytes: 1
    max_log_bytes: 1
cs_scheduler:
  tick_ms: 1000
  max_catchup_ticks: 60
  leader_election:
    enabled: true
    lease_name: cs-scheduler
cs_cadence_poller:
  cadence:
    addr: code-flow:7933
  refresh_seconds: 10
  heartbeat:
    max_per_second: 2
  limits:
    max_inflight_tasks_default: 256
`
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CS_CEFASDB_ADDR", "127.0.0.1:9090")
	t.Setenv("CS_CEFASDB_CREDENTIAL", "tk_db_env")
	t.Setenv("CS_TIKTI_API_KEY", "tikti_api_key_env")
	t.Setenv("CS_CODEQ_CREDENTIAL", "tk_env")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	db := cfg.Plugins.Persistence.CefasDB
	if db.Addr != "127.0.0.1:9090" || db.Credential != "tk_db_env" {
		t.Fatalf("env override did not apply, got %q %q", db.Addr, db.Credential)
	}
	if cfg.Plugins.Persistence.Driver != "cefasdb" || db.TokenURL != "https://tikti.example.com/v1/oauth2/token" || db.TablePrefix != "sous" || db.TimeoutMS != 3000 {
		t.Fatalf("CefasDB defaults = %q %+v", cfg.Plugins.Persistence.Driver, db)
	}
	// The platform topics and Tikti's token endpoint have defaults.
	q := cfg.Plugins.Messaging.CodeQ
	if q.TokenURL != "https://tikti.example.com/v1/oauth2/token" || q.Topics.Invoke != "cs.invoke" || q.Topics.DLQInvoke != "cs.dlq.invoke" {
		t.Fatalf("codeQ defaults = %q %+v", q.TokenURL, q.Topics)
	}
	if cfg.Plugins.AuthN.Driver != "tikti" {
		t.Fatalf("expected authn driver tikti, got %q", cfg.Plugins.AuthN.Driver)
	}
	if cfg.Tikti.APIKey != "tikti_api_key_env" || cfg.Plugins.AuthN.Tikti.APIKey != "tikti_api_key_env" {
		t.Fatalf("expected tikti api key override, got %+v %+v", cfg.Tikti, cfg.Plugins.AuthN.Tikti)
	}
}

func TestLoadPluginOnlyConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	data := `
cluster_name: cs
environment: prod
plugins:
  authn:
    driver: tikti
    tikti:
      issuer_url: https://tikti.example.com
      audience: sous
      introspection_url: https://tikti.example.com/introspect
      cache_ttl_seconds: 60
  persistence:
    driver: cefasdb
    cefasdb:
      addr: cefasdb:9090
      credential_file: /run/secrets/cefasdb
      table_prefix: staging
      timeout_ms: 1500
      tls:
        enabled: true
        ca_file: /etc/ssl/cefasdb.pem
  messaging:
    driver: codeq
    codeq:
      base_url: http://codeq:8080
      credential_file: /run/secrets/codeq
cs_control:
  http:
    addr: :8080
  limits:
    max_bundle_bytes: 16777216
    draft_ttl_seconds: 86400
    activation_ttl_seconds: 604800
cs_http_gateway:
  http:
    addr: :8081
  limits:
    max_body_bytes: 1
    max_header_bytes: 1
    max_query_bytes: 1
  rate_limits:
    tenant_rps: 1
    function_rps: 1
cs_invoker_pool:
  http:
    addr: :8082
  workers:
    threads: 1
    max_inflight: 1
  cache:
    bundles_max: 1
    bytes_max: 1
  limits:
    max_result_bytes: 1
    max_error_bytes: 1
    max_log_bytes: 1
cs_scheduler:
  tick_ms: 1000
  max_catchup_ticks: 60
  leader_election:
    enabled: true
    lease_name: cs-scheduler
cs_cadence_poller:
  cadence:
    addr: code-flow:7933
  refresh_seconds: 10
  heartbeat:
    max_per_second: 2
  limits:
    max_inflight_tasks_default: 256
`
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Tikti.IntrospectionURL == "" {
		t.Fatal("expected legacy fields to be hydrated from plugin config")
	}
	db := cfg.Plugins.Persistence.CefasDB
	if db.CredentialFile != "/run/secrets/cefasdb" || db.TablePrefix != "staging" || db.TimeoutMS != 1500 || !db.TLS.Enabled || db.TLS.CAFile != "/etc/ssl/cefasdb.pem" {
		t.Fatalf("CefasDB settings = %+v", db)
	}
}

// The file a new user copies must be accepted as it is.
func TestExampleConfigIsValid(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatalf("config.example.yaml: %v", err)
	}
	if cfg.Plugins.Messaging.CodeQ.TokenURL != "http://127.0.0.1:18081/v1/oauth2/token" {
		t.Fatalf("token URL = %q", cfg.Plugins.Messaging.CodeQ.TokenURL)
	}
}
