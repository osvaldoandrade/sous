package profile

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// The session that cs kept before it had profiles: one file, with the
// credential in it, in a directory of its own.
const (
	legacyDir  = "code-sous"
	legacyFile = "auth.json"
)

// legacySession is the file that `cs auth login` wrote before profiles.
type legacySession struct {
	APIURL         string `json:"api_url"`
	Tenant         string `json:"tenant"`
	Token          string `json:"token"`
	TokenExpiresAt int64  `json:"token_expires_at"`
	TokenURL       string `json:"token_url"`
	Credential     string `json:"credential"`
}

// LegacyPath is the path of the session of the cs without profiles.
func (s *Store) LegacyPath() string { return filepath.Join(s.root, legacyDir, legacyFile) }

// Migration says what Migrate did.
type Migration struct {
	// From is the session that became a profile, or empty when nothing was
	// migrated.
	From string
	// Profile is the profile it became.
	Profile string
}

// Migrate turns the session of the cs without profiles into the profile
// default, once: when there is such a session and no config.json yet. The
// session file goes away, so that its credential is kept in one place only.
// A session that cannot be used is left where it is, and Migrate says why.
func (s *Store) Migrate() (Migration, error) {
	if s.root == "" {
		return Migration{}, nil
	}
	if _, err := os.Stat(s.ConfigPath()); !errors.Is(err, fs.ErrNotExist) {
		return Migration{}, err
	}
	path := s.LegacyPath()
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the path is that of the old session file in the user's configuration directory
	if errors.Is(err, fs.ErrNotExist) {
		return Migration{}, nil
	}
	if err != nil {
		return Migration{}, err
	}
	var old legacySession
	if err := json.Unmarshal(raw, &old); err != nil {
		return Migration{}, &InvalidFileError{Path: path, Err: err}
	}
	if old.APIURL == "" || old.Tenant == "" {
		return Migration{}, &InvalidFileError{Path: path, Err: errors.New("it names no api_url or no tenant")}
	}
	// The profile keeps its credential in a file, as the session did: the
	// credential first, then the profile, as a login stores them.
	p := Profile{APIURL: old.APIURL, Tenant: old.Tenant, TokenURL: old.TokenURL}
	c := Credential{APIKey: old.Credential, Token: old.Token, TokenExpiresAt: old.TokenExpiresAt}
	if err := s.putFile(DefaultName, c); err != nil {
		return Migration{}, err
	}
	if err := s.write(s.ConfigPath(), Config{Profiles: map[string]Profile{DefaultName: p}}); err != nil {
		return Migration{}, err
	}
	if err := os.Remove(path); err != nil {
		return Migration{}, err
	}
	// The directory goes too when nothing else is in it.
	_ = os.Remove(filepath.Dir(path))
	return Migration{From: path, Profile: DefaultName}, nil
}
