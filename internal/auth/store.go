package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"golang.org/x/oauth2"
)

const (
	ProviderGDrive   = "gdrive"
	ProviderOneDrive = "onedrive"
)

// ErrProfileNotFound is returned when a named account profile does not exist.
var ErrProfileNotFound = errors.New("auth profile not found")

// Profile stores OAuth client configuration and tokens for one named cloud account.
type Profile struct {
	Name         string        `json:"name"`
	Provider     string        `json:"provider"`
	ClientID     string        `json:"client_id"`
	ClientSecret string        `json:"client_secret,omitempty"`
	TenantID     string        `json:"tenant_id,omitempty"`
	Token        *oauth2.Token `json:"token"`
}

// TokenStore manages persistent OAuth profiles with strict 0600 file permissions.
type TokenStore struct {
	mu       sync.Mutex
	path     string
	profiles map[string]Profile
}

// NewTokenStore loads existing profiles from path or initializes an empty store.
func NewTokenStore(path string) (*TokenStore, error) {
	if path == "" {
		return nil, errors.New("token store path must not be empty")
	}
	ts := &TokenStore{
		path:     path,
		profiles: make(map[string]Profile),
	}
	if err := ts.load(); err != nil {
		return nil, err
	}
	return ts, nil
}

func (s *TokenStore) load() error {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read token store %q: %w", s.path, err)
	}
	if len(data) == 0 {
		return nil
	}
	var loaded map[string]Profile
	if err := json.Unmarshal(data, &loaded); err != nil {
		return fmt.Errorf("decode token store %q: %w", s.path, err)
	}
	if loaded != nil {
		s.profiles = loaded
	}
	return nil
}

func (s *TokenStore) saveLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create token dir: %w", err)
	}
	data, err := json.MarshalIndent(s.profiles, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal token store: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".tokens-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp token file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp token file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp token file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp token file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replace token store: %w", err)
	}
	cleanup = false
	return os.Chmod(s.path, 0o600)
}

// Put saves or replaces a named profile and persists it to disk.
func (s *TokenStore) Put(p Profile) error {
	if p.Name == "" {
		return errors.New("profile name must not be empty")
	}
	if p.Provider != ProviderGDrive && p.Provider != ProviderOneDrive {
		return fmt.Errorf("unsupported provider %q", p.Provider)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.profiles[p.Name] = p
	return s.saveLocked()
}

// Get retrieves a profile by name.
func (s *TokenStore) Get(name string) (Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.profiles[name]
	if !ok {
		return Profile{}, fmt.Errorf("profile %q: %w", name, ErrProfileNotFound)
	}
	return p, nil
}

// List returns all profiles sorted by name.
func (s *TokenStore) List() []Profile {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Profile, 0, len(s.profiles))
	for _, p := range s.profiles {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// Remove deletes a named profile and persists the change.
func (s *TokenStore) Remove(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.profiles[name]; !ok {
		return fmt.Errorf("profile %q: %w", name, ErrProfileNotFound)
	}
	delete(s.profiles, name)
	return s.saveLocked()
}

// PersistTokenSource wraps an oauth2.TokenSource and writes refreshed tokens back to TokenStore.
type PersistTokenSource struct {
	mu          sync.Mutex
	store       *TokenStore
	profileName string
	lastAccess  string
	src         oauth2.TokenSource
}

// NewPersistTokenSource wraps base with ReuseTokenSource and persists refreshed tokens.
func NewPersistTokenSource(store *TokenStore, profileName string, initial *oauth2.Token, base oauth2.TokenSource) oauth2.TokenSource {
	last := ""
	if initial != nil {
		last = initial.AccessToken
	}
	return &PersistTokenSource{
		store:       store,
		profileName: profileName,
		lastAccess:  last,
		src:         oauth2.ReuseTokenSource(initial, base),
	}
}

// Token returns a valid token, persisting it if refreshed.
func (p *PersistTokenSource) Token() (*oauth2.Token, error) {
	tok, err := p.src.Token()
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if tok.AccessToken != p.lastAccess && p.store != nil {
		prof, getErr := p.store.Get(p.profileName)
		if getErr == nil {
			prof.Token = tok
			if putErr := p.store.Put(prof); putErr != nil {
				return nil, fmt.Errorf("persist refreshed token: %w", putErr)
			}
		}
		p.lastAccess = tok.AccessToken
	}
	return tok, nil
}
