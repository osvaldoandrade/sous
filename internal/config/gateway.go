package config

// Gateway configures the HTTP gateway role (cs_http_gateway).
type Gateway struct {
	HTTP   HTTPServer `yaml:"http"`
	Limits struct {
		MaxBodyBytes   int `yaml:"max_body_bytes"`
		MaxHeaderBytes int `yaml:"max_header_bytes"`
		MaxQueryBytes  int `yaml:"max_query_bytes"`
	} `yaml:"limits"`
	RateLimits struct {
		TenantRPS   int `yaml:"tenant_rps"`
		FunctionRPS int `yaml:"function_rps"`
	} `yaml:"rate_limits"`
}
