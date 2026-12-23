// Package profile keeps the profiles of cs. A profile is where cs sends its
// requests, kept in config.json, and how it proves who it is, kept apart: in
// credentials.json, which only its user can read, or, for a profile that
// asks for it, in the keychain of the system. Both files are in the
// directory sous of the user's configuration directory (os.UserConfigDir),
// and both are replaced in one step, so that a command that runs at the
// same time reads either the old file or the new one.
package profile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// The names of the directory and the files of cs, and of the profile used
// when none is named.
const (
	DirName         = "sous"
	ConfigFile      = "config.json"
	CredentialsFile = "credentials.json"
	DefaultName     = "default"
)

// Profile is where a profile sends its requests.
type Profile struct {
	// APIURL is the control plane.
	APIURL string `json:"api_url"`
	// GatewayURL is the HTTP gateway; the control plane when empty.
	GatewayURL string `json:"gateway_url,omitempty"`
	Tenant     string `json:"tenant"`
	// Namespace is the namespace of namespaced commands; default when empty.
	Namespace string `json:"namespace,omitempty"`
	// TokenURL is where Tikti exchanges the API key of the profile for
	// access tokens.
	TokenURL string `json:"token_url,omitempty"`
	// CredentialStore is where the profile keeps its credential; FileStore
	// when empty (KeptIn).
	CredentialStore CredentialStore `json:"credential_store,omitempty"`
}

// Credential is how a profile proves who it is.
type Credential struct {
	// APIKey is a Tikti API key of the tenant, which access tokens are
	// renewed with. It is empty for a login with a token.
	APIKey string `json:"api_key,omitempty"`
	// Token is the access token sent to Sous.
	Token string `json:"token,omitempty"`
	// TokenExpiresAt is when Token expires, in Unix seconds, or 0 when the
	// token does not say.
	TokenExpiresAt int64 `json:"token_expires_at,omitempty"`
}

// Empty reports whether the credential proves nothing: the profile is not
// logged in.
func (c Credential) Empty() bool { return c.APIKey == "" && c.Token == "" }

// Config is config.json: the profiles by name, and the one used when no
// flag or variable names one.
type Config struct {
	// Current is the profile of cs profile use, or empty for DefaultName.
	Current  string             `json:"current_profile,omitempty"`
	Profiles map[string]Profile `json:"profiles"`
}

// Credentials is credentials.json: the credential of each profile by name.
type Credentials struct {
	Profiles map[string]Credential `json:"profiles"`
}

// Store keeps the files of cs in a configuration directory, and the
// credentials of the profiles of KeychainStore in its keychain.
type Store struct {
	root     string
	keychain Keychain
}

// Option is an option of NewStore.
type Option func(*Store)

// NewStore returns the store of the configuration directory root, which
// os.UserConfigDir gives. An empty root is refused at the first use.
func NewStore(root string, opts ...Option) *Store {
	s := &Store{root: root}
	for _, o := range opts {
		o(s)
	}
	return s
}

// ErrNoConfigDir is the error of a store without a configuration directory.
var ErrNoConfigDir = errors.New("no configuration directory: set HOME, or XDG_CONFIG_HOME on Linux")

// Dir is the directory of the files of cs.
func (s *Store) Dir() string { return filepath.Join(s.root, DirName) }

// ConfigPath is the path of config.json.
func (s *Store) ConfigPath() string { return filepath.Join(s.Dir(), ConfigFile) }

// CredentialsPath is the path of credentials.json.
func (s *Store) CredentialsPath() string { return filepath.Join(s.Dir(), CredentialsFile) }

// Profile returns the profile name without its credential, and whether it
// exists.
func (s *Store) Profile(name string) (Profile, bool, error) {
	cfg, err := s.readConfig()
	if err != nil {
		return Profile{}, false, err
	}
	p, ok := cfg.Profiles[name]
	return p, ok, nil
}

// Current returns the profile used when no flag or variable names one: the
// one of Use, or DefaultName.
func (s *Store) Current() (string, error) {
	cfg, err := s.readConfig()
	if err != nil || cfg.Current == "" {
		return DefaultName, err
	}
	return cfg.Current, nil
}

// ErrNoProfile is the cause of the error of a profile that does not exist.
var ErrNoProfile = errors.New("no such profile")

// Use makes name the profile used when no flag or variable names one.
func (s *Store) Use(name string) error {
	cfg, err := s.readConfig()
	if err != nil {
		return err
	}
	if _, ok := cfg.Profiles[name]; !ok {
		return fmt.Errorf("%w: %s", ErrNoProfile, name)
	}
	cfg.Current = name
	if name == DefaultName {
		cfg.Current = ""
	}
	return s.write(s.ConfigPath(), cfg)
}

// Delete removes the profile name and its credential: the credential
// first, so that no secret outlives its profile. The profile used without a
// flag goes back to DefaultName when it was name.
func (s *Store) Delete(ctx context.Context, name string) error {
	cfg, err := s.readConfig()
	if err != nil {
		return err
	}
	if _, ok := cfg.Profiles[name]; !ok {
		return fmt.Errorf("%w: %s", ErrNoProfile, name)
	}
	if _, err := s.Logout(ctx, name); err != nil {
		return err
	}
	delete(cfg.Profiles, name)
	if cfg.Current == name {
		cfg.Current = ""
	}
	return s.write(s.ConfigPath(), cfg)
}

func (s *Store) readConfig() (Config, error) {
	cfg := Config{}
	if err := s.read(s.ConfigPath(), &cfg); err != nil {
		return cfg, err
	}
	if cfg.Profiles == nil {
		cfg.Profiles = map[string]Profile{}
	}
	return cfg, nil
}

func (s *Store) readCredentials() (Credentials, error) {
	creds := Credentials{}
	if err := s.read(s.CredentialsPath(), &creds); err != nil {
		return creds, err
	}
	if creds.Profiles == nil {
		creds.Profiles = map[string]Credential{}
	}
	return creds, nil
}

// read decodes the file at path into v; a file that does not exist leaves v
// as it is.
func (s *Store) read(path string, v any) error {
	if s.root == "" {
		return ErrNoConfigDir
	}
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the path is that of a file of cs in the user's configuration directory
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return &InvalidFileError{Path: path, Err: err}
	}
	return nil
}

// write replaces the file at path with v in JSON, readable by the user
// alone: it writes a file next to it and renames it over the old one.
func (s *Store) write(path string, v any) error {
	if s.root == "" {
		return ErrNoConfigDir
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// CreateTemp gives the file mode 0600.
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	// Once renamed, the temporary file is gone and the removal fails: there
	// is nothing to report either way.
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.Write(append(raw, '\n'))
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// InvalidFileError is a file of cs that is not valid JSON.
type InvalidFileError struct {
	Path string
	Err  error
}

func (e *InvalidFileError) Error() string {
	return fmt.Sprintf("%s is not valid JSON: %v", e.Path, e.Err)
}

func (e *InvalidFileError) Unwrap() error { return e.Err }
