package profile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// CredentialStore is where a profile keeps its credential.
type CredentialStore string

// The credential stores.
const (
	// FileStore is credentials.json, which only its user can read: the store
	// of a profile that names none.
	FileStore CredentialStore = "file"
	// KeychainStore is the keychain of the system, which keeps the
	// credential encrypted, out of every file of cs.
	KeychainStore CredentialStore = "keychain"
)

// The errors of the credential stores.
var (
	// ErrUnknownStore is a credential store that cs does not have.
	ErrUnknownStore = errors.New("unknown credential store")
	// ErrNoKeychain is a profile of the keychain in a store that has none.
	ErrNoKeychain = errors.New("no keychain: this cs keeps credentials in credentials.json only")
	// ErrInvalidKeychainItem is an item of the keychain that holds no
	// credential of cs.
	ErrInvalidKeychainItem = errors.New("the item of the keychain is not a credential of cs")
)

// ParseCredentialStore reads the name of a credential store; "" stays "",
// for a profile that keeps the store it has.
func ParseCredentialStore(name string) (CredentialStore, error) {
	switch s := CredentialStore(name); s {
	case "", FileStore, KeychainStore:
		return s, nil
	}
	return "", fmt.Errorf("%w %q: use file or keychain", ErrUnknownStore, name)
}

// KeptIn is where the profile keeps its credential: FileStore unless it
// names another store.
func (p Profile) KeptIn() CredentialStore {
	if p.CredentialStore == "" {
		return FileStore
	}
	return p.CredentialStore
}

// Keychain keeps secrets in the keychain of the system, one for each
// account; package keychain is the one of cs. A Store keeps the credential
// of a profile of KeychainStore there, in JSON, with the name of the profile
// as its account.
type Keychain interface {
	// Get returns the secret of account, and whether there is one.
	Get(ctx context.Context, account string) (secret string, found bool, err error)
	// Set stores secret as the one of account.
	Set(ctx context.Context, account, secret string) error
	// Delete removes the secret of account, and reports whether there was
	// one.
	Delete(ctx context.Context, account string) (removed bool, err error)
	// Name names the keychain in messages.
	Name() string
	// Where names the item of account in messages.
	Where(account string) string
}

// WithKeychain gives the store the keychain of the profiles of
// KeychainStore; a store without one cannot use them.
func WithKeychain(k Keychain) Option {
	return func(s *Store) { s.keychain = k }
}

// Location names where the profile name, p, keeps its credential: the path
// of credentials.json, or its item of the keychain.
func (s *Store) Location(name string, p Profile) string {
	if v, err := s.vault(p); err == nil {
		return v.where(name)
	}
	if p.KeptIn() == KeychainStore {
		return "the keychain"
	}
	return string(p.KeptIn())
}

// LeftoverError is a credential left in the store a profile moved from: the
// profile was saved where it is now, and the earlier credential is still
// at Where.
type LeftoverError struct {
	Profile string
	Where   string
	Err     error
}

func (e *LeftoverError) Error() string {
	return fmt.Sprintf("the earlier credential of profile %s is still in %s: %v", e.Profile, e.Where, e.Err)
}

func (e *LeftoverError) Unwrap() error { return e.Err }

// vault is a credential store, with the credentials of the profiles by name.
type vault interface {
	get(ctx context.Context, name string) (Credential, bool, error)
	put(ctx context.Context, name string, c Credential) error
	remove(ctx context.Context, name string) (bool, error)
	where(name string) string
}

// vault returns the credential store of p.
func (s *Store) vault(p Profile) (vault, error) {
	switch p.KeptIn() {
	case FileStore:
		return fileVault{s: s}, nil
	case KeychainStore:
		if s.keychain == nil {
			return nil, ErrNoKeychain
		}
		return keychainVault{k: s.keychain}, nil
	default:
		return nil, fmt.Errorf("%w %q: use file or keychain", ErrUnknownStore, p.CredentialStore)
	}
}

// fileVault is credentials.json. With dropEmpty, a removal that leaves no
// credential in the file removes the file.
type fileVault struct {
	s         *Store
	dropEmpty bool
}

func (v fileVault) where(string) string { return v.s.CredentialsPath() }

func (v fileVault) get(_ context.Context, name string) (Credential, bool, error) {
	creds, err := v.s.readCredentials()
	if err != nil {
		return Credential{}, false, err
	}
	c, ok := creds.Profiles[name]
	return c, ok, nil
}

func (v fileVault) put(_ context.Context, name string, c Credential) error {
	return v.s.putFile(name, c)
}

func (v fileVault) remove(_ context.Context, name string) (bool, error) {
	creds, err := v.s.readCredentials()
	if err != nil {
		return false, err
	}
	if _, ok := creds.Profiles[name]; !ok {
		return false, nil
	}
	delete(creds.Profiles, name)
	if v.dropEmpty && len(creds.Profiles) == 0 {
		if err := os.Remove(v.s.CredentialsPath()); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
		return true, nil
	}
	return true, v.s.write(v.s.CredentialsPath(), creds)
}

// keychainVault is the keychain, with the credential of a profile in JSON.
type keychainVault struct{ k Keychain }

func (v keychainVault) where(name string) string { return v.k.Where(name) }

func (v keychainVault) get(ctx context.Context, name string) (Credential, bool, error) {
	secret, found, err := v.k.Get(ctx, name)
	if err != nil || !found {
		return Credential{}, false, err
	}
	var c Credential
	if err := json.Unmarshal([]byte(secret), &c); err != nil {
		return Credential{}, false, fmt.Errorf("%s: %w", v.k.Where(name), ErrInvalidKeychainItem)
	}
	return c, true, nil
}

func (v keychainVault) put(ctx context.Context, name string, c Credential) error {
	raw, err := json.Marshal(c) //nolint:gosec // G117: the keychain is where the credential is meant to go
	if err != nil {
		return err
	}
	return v.k.Set(ctx, name, string(raw))
}

func (v keychainVault) remove(ctx context.Context, name string) (bool, error) {
	return v.k.Delete(ctx, name)
}
