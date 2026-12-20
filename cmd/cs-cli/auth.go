package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/term"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

const (
	// renewBefore is how long before its expiry a token is replaced, so that
	// a command that starts with a token also finishes with it.
	renewBefore = 60 * time.Second
	// authTimeout bounds the requests of a login or of a token renewal.
	authTimeout        = 15 * time.Second
	maxCredentialBytes = 4 << 10
	maxAuthAnswerBytes = 64 << 10
)

// Overridable hooks for tests.
var (
	authNow              = time.Now
	authStdin  io.Reader = os.Stdin
	authStdout io.Writer = os.Stdout
	authStderr io.Writer = os.Stderr
	// authClient makes the requests that carry an API key or a token. It does
	// not follow redirects: they go only to the address the user named.
	authClient = tikti.NewHTTPClient(2)
	// authPrompt asks for the API key on the terminal, without showing it. It
	// reports false when standard input is not a terminal.
	authPrompt = promptForSecret
)

// authConfig is the session that `cs auth login` stores and every other
// command uses.
type authConfig struct {
	APIURL string `json:"api_url"`
	Tenant string `json:"tenant"`
	// Token is the access token sent to Sous.
	Token string `json:"token"`
	// TokenExpiresAt is when Token expires, in Unix seconds, or 0 when the
	// token does not say.
	TokenExpiresAt int64 `json:"token_expires_at,omitempty"`
	// Credential is a Tikti API key and TokenURL where Tikti exchanges it for
	// access tokens. A session that has them replaces Token before it expires.
	TokenURL   string `json:"token_url,omitempty"`
	Credential string `json:"credential,omitempty"`
}

// authLogin gets an access token, asks the control plane whether it accepts
// the token, and only then stores the session.
func authLogin(args []string) error {
	fs := newFlags("auth login")
	var apiURL, tiktiURL, credentialFile, tenant, token string
	fs.StringVar(&apiURL, "api-url", "http://localhost:8080", "Control plane URL")
	fs.StringVar(&tiktiURL, "tikti-url", "", "Tikti URL (default: the one the control plane names)")
	fs.StringVar(&credentialFile, "credential-file", "", "File with the Tikti API key (default: CS_CREDENTIAL, or standard input)")
	fs.StringVar(&tenant, "tenant", "", "Tenant the login must be for (default: the tenant of the key)")
	fs.StringVar(&token, "token", "", "Log in with an access token issued elsewhere, instead of an API key")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageError("usage: cs auth login [--api-url <url>] [--credential-file <file>]")
	}
	if token != "" && credentialFile != "" {
		return usageError("--token and --credential-file are two ways to log in: pass one")
	}
	apiURL = strings.TrimRight(strings.TrimSpace(apiURL), "/")
	if err := checkURL("--api-url", apiURL); err != nil {
		return err
	}
	// An API key in the environment wins over a token there: the key keeps
	// the session alive.
	if token == "" && credentialFile == "" && os.Getenv("CS_CREDENTIAL") == "" {
		token = os.Getenv("CS_TOKEN")
	}

	ctx, cancel := context.WithTimeout(context.Background(), authTimeout)
	defer cancel()
	cfg := authConfig{APIURL: apiURL}
	if token != "" {
		cfg.Token = strings.TrimSpace(token)
		cfg.TokenExpiresAt = tokenExpiry(cfg.Token)
	} else {
		tokenURL, err := tokenEndpoint(ctx, apiURL, tiktiURL)
		if err != nil {
			return err
		}
		credential, err := readCredential(credentialFile, tokenURL)
		if err != nil {
			return err
		}
		cfg.TokenURL, cfg.Credential = tokenURL, credential
		if err := cfg.renew(ctx); err != nil {
			return err
		}
	}

	who, err := fetchWhoami(ctx, cfg)
	if err != nil {
		return err
	}
	if tenant != "" && tenant != who.Tenant {
		return newClientError(fmt.Sprintf("the login is for tenant %q, not %q", who.Tenant, tenant),
			"use an API key or a token of the tenant you want, or drop --tenant", nil)
	}
	cfg.Tenant = who.Tenant
	if cfg.TokenExpiresAt == 0 {
		cfg.TokenExpiresAt = who.ExpiresAt
	}
	if err := saveAuthConfig(cfg); err != nil {
		return err
	}
	path, _ := authPath()
	if fs.json() {
		return printJSON(authStdout, map[string]any{
			"api_url": cfg.APIURL, "subject": who.Sub, "tenant": who.Tenant,
			"renews": cfg.Credential != "", "token_expires_at": cfg.TokenExpiresAt, "session_file": path,
		})
	}
	_, _ = fmt.Fprintf(authStdout, "logged in to %s as %s (tenant %s)\n", cfg.APIURL, who.Sub, who.Tenant)
	if cfg.Credential == "" && cfg.TokenExpiresAt > 0 {
		_, _ = fmt.Fprintf(authStdout, "the token expires at %s; log in again after that\n", time.Unix(cfg.TokenExpiresAt, 0).UTC().Format(time.RFC3339))
	}
	_, _ = fmt.Fprintln(authStdout, "saved the session to", path)
	return nil
}

func authWhoami(args []string) error {
	fs := newFlags("auth whoami")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageError("usage: cs auth whoami")
	}
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), authTimeout)
	defer cancel()
	who, err := fetchWhoami(ctx, cfg)
	if err != nil {
		return err
	}
	login := "access token"
	if cfg.Credential != "" {
		login = "API key, the token is renewed when it expires"
	} else if cfg.TokenExpiresAt > 0 {
		login = "access token, expires at " + time.Unix(cfg.TokenExpiresAt, 0).UTC().Format(time.RFC3339)
	}
	if fs.json() {
		return printJSON(authStdout, map[string]any{
			"subject": who.Sub, "tenant": who.Tenant, "api_url": cfg.APIURL, "login": login, "roles": who.Roles,
		})
	}
	_, _ = fmt.Fprintf(authStdout, "subject: %s\ntenant:  %s\napi_url: %s\nlogin:   %s\nroles:   %s\n",
		who.Sub, who.Tenant, cfg.APIURL, login, strings.Join(who.Roles, " "))
	return nil
}

// authToken prints an access token that is still valid, for other tools.
func authToken(args []string) error {
	fs := newFlags("auth token")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageError("usage: cs auth token")
	}
	cfg, err := loadAuthConfig()
	if err != nil {
		return err
	}
	if fs.json() {
		return printJSON(authStdout, map[string]any{"token": cfg.Token, "expires_at": cfg.TokenExpiresAt})
	}
	_, _ = fmt.Fprintln(authStdout, cfg.Token)
	return nil
}

func authLogout(args []string) error {
	fs := newFlags("auth logout")
	if err := fs.parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageError("usage: cs auth logout")
	}
	path, err := authPath()
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if fs.json() {
		return printJSON(authStdout, map[string]any{"removed": path})
	}
	_, _ = fmt.Fprintln(authStdout, "logged out: removed", path)
	return nil
}

func checkURL(name, raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return usageError(fmt.Sprintf("%s must be an http or https URL, got %q", name, raw))
	}
	return nil
}

// tokenEndpoint is where the API key is exchanged: the Tikti the user named
// or, without one, the Tikti the control plane trusts.
func tokenEndpoint(ctx context.Context, apiURL, tiktiURL string) (string, error) {
	if tiktiURL = strings.TrimRight(strings.TrimSpace(tiktiURL), "/"); tiktiURL != "" {
		if err := checkURL("--tikti-url", tiktiURL); err != nil {
			return "", err
		}
		return tiktiURL + tikti.TokenPath, nil
	}
	var info api.LoginInfo
	if err := authGet(ctx, apiURL, "/v1/auth/provider", "", &info); err != nil {
		return "", err
	}
	if checkURL("token_url", info.TokenURL) != nil {
		return "", newServerError(fmt.Sprintf("the control plane at %s did not say where to log in", apiURL), "pass --tikti-url <url>", nil)
	}
	// Whoever can alter that answer chooses where the key is sent.
	if host, plain := withoutTLS(apiURL); plain {
		_, _ = fmt.Fprintf(authStderr, "warning: %s named the Tikti to log in to without TLS; --tikti-url names it yourself\n", host)
	}
	return info.TokenURL, nil
}

// withoutTLS reports whether requests to rawURL cross the network in the
// clear, and to which host.
func withoutTLS(rawURL string) (string, bool) {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Scheme != "http" {
		return "", false
	}
	host := parsed.Hostname()
	if ip := net.ParseIP(host); host == "localhost" || (ip != nil && ip.IsLoopback()) {
		return "", false
	}
	return parsed.Host, true
}

// readCredential returns the API key: from the file, from CS_CREDENTIAL, or
// from standard input, where a terminal is asked without echo.
func readCredential(file, tokenURL string) (string, error) {
	var raw []byte
	switch {
	case file != "":
		var err error
		if raw, err = readLocalFile(file); err != nil {
			return "", newClientError("could not read the API key", "check --credential-file", err)
		}
	case os.Getenv("CS_CREDENTIAL") != "":
		raw = []byte(os.Getenv("CS_CREDENTIAL"))
	default:
		host := tokenURL
		if parsed, err := url.Parse(tokenURL); err == nil {
			host = parsed.Host
		}
		typed, asked, err := authPrompt(fmt.Sprintf("Tikti API key for %s: ", host))
		if err != nil {
			return "", newClientError("could not read the API key", "pass --credential-file <file> or set CS_CREDENTIAL", err)
		}
		if raw = typed; !asked {
			if raw, err = io.ReadAll(io.LimitReader(authStdin, maxCredentialBytes)); err != nil {
				return "", newClientError("could not read the API key from standard input", "pass --credential-file <file> or set CS_CREDENTIAL", err)
			}
		}
	}
	credential := strings.TrimSpace(string(raw))
	if credential == "" {
		return "", newClientError("no API key given",
			"pass --credential-file <file>, set CS_CREDENTIAL or pipe the key to standard input; a tenant administrator creates the key in Tikti", nil)
	}
	return credential, nil
}

func promptForSecret(prompt string) ([]byte, bool, error) {
	fd := int(os.Stdin.Fd())
	if !term.IsTerminal(fd) {
		return nil, false, nil
	}
	fmt.Fprint(os.Stderr, prompt)
	raw, err := term.ReadPassword(fd)
	fmt.Fprintln(os.Stderr)
	return raw, true, err
}

// renew exchanges the API key for a new access token.
func (c *authConfig) renew(ctx context.Context) error {
	if host, plain := withoutTLS(c.TokenURL); plain {
		_, _ = fmt.Fprintf(authStderr, "warning: the API key goes to %s without TLS\n", host)
	}
	token, lifetime, err := tikti.Exchange(ctx, authClient, c.TokenURL, c.Credential)
	var refused *tikti.RefusedError
	switch {
	case errors.As(err, &refused):
		return newClientError("Tikti refused the API key",
			"the key may be mistyped, expired or revoked, or belong to another Tikti; get a valid one and run `cs auth login`", err)
	case err != nil:
		return newServerError("could not get an access token from Tikti at "+c.TokenURL, "check that Tikti is reachable, then try again", err)
	}
	c.Token = token
	c.TokenExpiresAt = authNow().Add(lifetime).Unix()
	return nil
}

// expiring reports whether the token has less than renewBefore left.
func (c authConfig) expiring(now time.Time) bool {
	return c.Token == "" || (c.TokenExpiresAt > 0 && !now.Add(renewBefore).Before(time.Unix(c.TokenExpiresAt, 0)))
}

// currentToken returns the token for a request made some time after the
// session was loaded, as in `cs fn logs --follow`.
func (c authConfig) currentToken(ctx context.Context) (string, error) {
	if c.Credential == "" || !c.expiring(authNow()) {
		return c.Token, nil
	}
	fresh, err := loadAuthConfigContext(ctx)
	if err != nil {
		return "", err
	}
	return fresh.Token, nil
}

// tokenExpiry reads the exp claim of an access token, or returns 0 when the
// token is not a JWT. Nothing is verified here; Sous does that.
func tokenExpiry(token string) int64 {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return 0
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return 0
	}
	var claims struct {
		Expiry float64 `json:"exp"`
	}
	if json.Unmarshal(raw, &claims) != nil || claims.Expiry <= 0 {
		return 0
	}
	return int64(claims.Expiry)
}

// fetchWhoami asks the control plane how it reads the session's token.
func fetchWhoami(ctx context.Context, cfg authConfig) (api.Whoami, error) {
	var who api.Whoami
	if err := authGet(ctx, cfg.APIURL, "/v1/auth/whoami", cfg.Token, &who); err != nil {
		return who, err
	}
	if who.Tenant == "" {
		return who, newServerError(fmt.Sprintf("the control plane at %s did not name the tenant of the token", cfg.APIURL), "", nil)
	}
	return who, nil
}

// authGet reads one of the control plane's /v1/auth answers.
func authGet(ctx context.Context, apiURL, path, token string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL+path, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	unreachable := fmt.Sprintf("check --api-url and that the Sous server (cs-server) is running at %s", apiURL)
	resp, err := authClient.Do(req)
	if err != nil {
		return newServerError("could not reach the control plane at "+apiURL, unreachable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxAuthAnswerBytes))
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		var refusal struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &refusal)
		return newClientError(fmt.Sprintf("Sous at %s refused the token: %s %s", apiURL, refusal.Error.Code, refusal.Error.Message),
			"the API key or token must be of the Tikti and of the audience this Sous is configured with; run `cs auth login` with one that is", nil)
	case resp.StatusCode != http.StatusOK:
		return newServerError(fmt.Sprintf("the control plane at %s answered %d to %s", apiURL, resp.StatusCode, path), unreachable, nil)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return newServerError(fmt.Sprintf("the control plane at %s gave an answer to %s that is not JSON", apiURL, path), unreachable, err)
	}
	return nil
}

func authPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "code-sous", "auth.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	return path, nil
}

// saveAuthConfig stores the session, readable by the user alone. The file is
// replaced in one step, so a command that runs at the same time reads either
// the old session or the new one.
func saveAuthConfig(cfg authConfig) error {
	path, err := authPath()
	if err != nil {
		return err
	}
	raw, _ := json.MarshalIndent(cfg, "", "  ")
	// CreateTemp gives the file mode 0600.
	tmp, err := os.CreateTemp(filepath.Dir(path), "auth-*.json")
	if err != nil {
		return err
	}
	// Once renamed, the temporary file is gone and the removal fails: there is
	// nothing to report either way.
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.Write(raw)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// readAuthConfig reads the stored session as it is.
func readAuthConfig() (authConfig, error) {
	var cfg authConfig
	path, err := authPath()
	if err != nil {
		return cfg, err
	}
	raw, err := readLocalFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return cfg, newClientError("not logged in", "run `cs auth login`", err)
	}
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, newClientError("the stored session at "+path+" is not valid JSON", "run `cs auth login` again", err)
	}
	if cfg.APIURL == "" || cfg.Tenant == "" || (cfg.Token == "" && cfg.Credential == "") || (cfg.Credential != "" && cfg.TokenURL == "") {
		return cfg, newClientError("invalid auth config", "run `cs auth login` again", nil)
	}
	return cfg, nil
}

// loadAuthConfig returns the session with a token that is still valid. With an
// API key, a token about to expire is replaced and the new one stored.
func loadAuthConfig() (authConfig, error) {
	return loadAuthConfigContext(context.Background())
}

// loadAuthConfigContext is loadAuthConfig for a command that already has a
// context: a renewal of the token ends with ctx, or after authTimeout.
func loadAuthConfigContext(ctx context.Context) (authConfig, error) {
	cfg, err := readAuthConfig()
	if err != nil {
		return cfg, err
	}
	now := authNow()
	if !cfg.expiring(now) {
		return cfg, nil
	}
	if cfg.Credential == "" {
		if !now.Before(time.Unix(cfg.TokenExpiresAt, 0)) {
			return cfg, newClientError("the access token expired at "+time.Unix(cfg.TokenExpiresAt, 0).UTC().Format(time.RFC3339),
				"run `cs auth login` again; a login with an API key renews its token", nil)
		}
		return cfg, nil
	}
	ctx, cancel := context.WithTimeout(ctx, authTimeout)
	defer cancel()
	if err := cfg.renew(ctx); err != nil {
		return cfg, err
	}
	if err := saveAuthConfig(cfg); err != nil {
		// The token works for this command; the next one asks for another.
		_, _ = fmt.Fprintln(authStderr, "warning: could not store the renewed token:", err)
	}
	return cfg, nil
}
