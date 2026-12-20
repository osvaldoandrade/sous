package api

// LoginInfo is the answer of GET /v1/auth/provider: where a client gets a
// token that the installation accepts.
type LoginInfo struct {
	// Provider names the identity provider, "tikti".
	Provider string `json:"provider"`
	// Issuer is the provider's URL, as written in the tokens it issues.
	Issuer string `json:"issuer"`
	// TokenURL is where an API key is exchanged for access tokens.
	TokenURL string `json:"token_url"`
	// Audience is the client in the provider that the tokens must be for.
	Audience string `json:"audience"`
}

// Whoami is the answer of GET /v1/auth/whoami: how the installation reads the
// caller's token.
type Whoami struct {
	Sub    string `json:"sub"`
	Tenant string `json:"tenant"`
	// Roles are the actions and roles the token grants.
	Roles []string `json:"roles"`
	// ExpiresAt is when the token expires, in Unix seconds.
	ExpiresAt int64 `json:"expires_at"`
}
