package profile

import (
	"context"
	"fmt"
	"sort"
)

// Get returns the profile name and its credential, and whether the profile
// exists.
func (s *Store) Get(ctx context.Context, name string) (Profile, Credential, bool, error) {
	p, ok, err := s.Profile(name)
	if err != nil || !ok {
		return Profile{}, Credential{}, false, err
	}
	c, err := s.Credential(ctx, name, p)
	if err != nil {
		return Profile{}, Credential{}, false, err
	}
	return p, c, true, nil
}

// Credential returns the credential of the profile name, p, from the store
// p keeps it in; an empty one when it has none.
func (s *Store) Credential(ctx context.Context, name string, p Profile) (Credential, error) {
	v, err := s.vault(p)
	if err != nil {
		return Credential{}, err
	}
	c, _, err := v.get(ctx, name)
	return c, err
}

// Load returns what the two files hold, with the credentials of the
// profiles of the keychain, and the names of the profiles, sorted.
func (s *Store) Load(ctx context.Context) (Config, Credentials, []string, error) {
	cfg, err := s.readConfig()
	if err != nil {
		return cfg, Credentials{}, nil, err
	}
	creds, err := s.readCredentials()
	if err != nil {
		return cfg, creds, nil, err
	}
	names := make([]string, 0, len(cfg.Profiles))
	for name := range cfg.Profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if p := cfg.Profiles[name]; p.KeptIn() != FileStore {
			c, err := s.Credential(ctx, name, p)
			if err != nil {
				return cfg, creds, nil, fmt.Errorf("profile %s: %w", name, err)
			}
			creds.Profiles[name] = c
		}
	}
	return cfg, creds, names, nil
}

// Save stores the profile name with its credential, as a login does: the
// credential first, in the store p names, so that a profile is never left
// with the credential of an earlier login. A profile that moves to another
// store leaves nothing in the one it moved from: a LeftoverError says that
// the earlier credential could not be removed from there, once the profile
// is saved.
func (s *Store) Save(ctx context.Context, name string, p Profile, c Credential) error {
	cfg, err := s.readConfig()
	if err != nil {
		return err
	}
	if p.KeptIn() == FileStore {
		// config.json names the store of a profile of the keychain only.
		p.CredentialStore = ""
	}
	to, err := s.vault(p)
	if err != nil {
		return err
	}
	if err := to.put(ctx, name, c); err != nil {
		return err
	}
	before, existed := cfg.Profiles[name]
	cfg.Profiles[name] = p
	if err := s.write(s.ConfigPath(), cfg); err != nil {
		return err
	}
	var from vault
	switch {
	case p.KeptIn() == KeychainStore:
		// Once the keychain holds the credential, the file holds none.
		from = fileVault{s: s, dropEmpty: true}
	case existed && before.KeptIn() == KeychainStore:
		from, err = s.vault(before)
		if err != nil {
			return &LeftoverError{Profile: name, Where: s.Location(name, before), Err: err}
		}
	default:
		return nil
	}
	if _, err := from.remove(ctx, name); err != nil {
		return &LeftoverError{Profile: name, Where: from.where(name), Err: err}
	}
	return nil
}

// SaveCredential stores the credential of the profile name in the store of
// the profile, as the renewal of a token does.
func (s *Store) SaveCredential(ctx context.Context, name string, c Credential) error {
	p, _, err := s.Profile(name)
	if err != nil {
		return err
	}
	v, err := s.vault(p)
	if err != nil {
		return err
	}
	return v.put(ctx, name, c)
}

// Logout removes the credential of the profile name and keeps where it
// sends its requests, and its store, for the next login. It reports whether
// there was a credential to remove.
func (s *Store) Logout(ctx context.Context, name string) (bool, error) {
	p, _, err := s.Profile(name)
	if err != nil {
		return false, err
	}
	v, err := s.vault(p)
	if err != nil {
		return false, err
	}
	removed, err := v.remove(ctx, name)
	if err != nil || p.KeptIn() == FileStore {
		return removed, err
	}
	// What a move to the keychain could not remove from the file goes too.
	stale, err := fileVault{s: s, dropEmpty: true}.remove(ctx, name)
	return removed || stale, err
}

// putFile stores the credential of the profile name in credentials.json.
func (s *Store) putFile(name string, c Credential) error {
	creds, err := s.readCredentials()
	if err != nil {
		return err
	}
	creds.Profiles[name] = c
	return s.write(s.CredentialsPath(), creds)
}
