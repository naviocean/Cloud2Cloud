package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

func TestTokenStorePermissionsAndCRUD(t *testing.T) {
	t.Parallel()

	tokenPath := filepath.Join(t.TempDir(), "nested", "tokens.json")
	ts, err := NewTokenStore(tokenPath)
	if err != nil {
		t.Fatalf("NewTokenStore() error = %v", err)
	}

	prof := Profile{
		Name:     "gd-main",
		Provider: ProviderGDrive,
		ClientID: "cid",
		Token: &oauth2.Token{
			AccessToken:  "secret-access-token",
			RefreshToken: "secret-refresh-token",
			TokenType:    "Bearer",
			Expiry:       time.Now().Add(time.Hour),
		},
	}
	if err := ts.Put(prof); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("Stat(%q) error = %v", tokenPath, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("token file perm = %o, want 0600", perm)
	}

	tsReloaded, err := NewTokenStore(tokenPath)
	if err != nil {
		t.Fatalf("NewTokenStore(reload) error = %v", err)
	}
	got, err := tsReloaded.Get("gd-main")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Token.AccessToken != "secret-access-token" {
		t.Fatalf("unexpected token: %+v", got.Token)
	}

	if len(tsReloaded.List()) != 1 {
		t.Fatalf("List() len = %d, want 1", len(tsReloaded.List()))
	}

	if err := tsReloaded.Remove("gd-main"); err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	_, err = tsReloaded.Get("gd-main")
	if !errors.Is(err, ErrProfileNotFound) {
		t.Fatalf("Get(removed) err = %v, want ErrProfileNotFound", err)
	}
}

type staticRefreshSource struct {
	tok *oauth2.Token
}

func (s staticRefreshSource) Token() (*oauth2.Token, error) {
	return s.tok, nil
}

func TestPersistTokenSourceSavesRefreshedToken(t *testing.T) {
	t.Parallel()

	tokenPath := filepath.Join(t.TempDir(), "tokens.json")
	ts, err := NewTokenStore(tokenPath)
	if err != nil {
		t.Fatalf("NewTokenStore() error = %v", err)
	}
	expired := &oauth2.Token{
		AccessToken:  "old-access",
		RefreshToken: "refresh-1",
		Expiry:       time.Now().Add(-time.Minute),
	}
	if err := ts.Put(Profile{
		Name:     "od",
		Provider: ProviderOneDrive,
		ClientID: "c1",
		Token:    expired,
	}); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	fresh := &oauth2.Token{
		AccessToken:  "new-access",
		RefreshToken: "refresh-2",
		Expiry:       time.Now().Add(time.Hour),
	}
	pts := NewPersistTokenSource(ts, "od", expired, staticRefreshSource{tok: fresh})
	got, err := pts.Token()
	if err != nil {
		t.Fatalf("Token() error = %v", err)
	}
	if got.AccessToken != "new-access" {
		t.Fatalf("AccessToken = %q, want new-access", got.AccessToken)
	}

	reloaded, err := ts.Get("od")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if reloaded.Token.AccessToken != "new-access" {
		t.Fatalf("persisted AccessToken = %q, want new-access", reloaded.Token.AccessToken)
	}
}

func TestExtractAuthCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		state   string
		want    string
		wantErr bool
	}{
		{name: "raw code", input: "4/0AfJohX\n", state: "s1", want: "4/0AfJohX"},
		{name: "full redirect url", input: "http://localhost:8085/callback?state=s1&code=abc123", state: "s1", want: "abc123"},
		{name: "state mismatch", input: "http://localhost:8085/callback?state=wrong&code=abc123", state: "s1", wantErr: true},
		{name: "missing code", input: "http://localhost:8085/callback?state=s1", state: "s1", wantErr: true},
		{name: "empty", input: "   ", state: "s1", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ExtractAuthCode(tc.input, tc.state)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("got = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuthenticateOneDriveDeviceCode(t *testing.T) {
	t.Parallel()

	var pollCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/common/oauth2/v2.0/devicecode":
			_ = json.NewEncoder(w).Encode(DeviceCodeResponse{
				DeviceCode:      "dc-123",
				UserCode:        "USER-CODE",
				VerificationURI: "https://microsoft.com/devicelogin",
				ExpiresIn:       60,
				Interval:        1,
				Message:         "Enter USER-CODE",
			})
		case "/common/oauth2/v2.0/token":
			n := pollCount.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "authorization_pending"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "od-access",
				"refresh_token": "od-refresh",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var out bytes.Buffer
	dc := DeviceFlowClient{
		HTTPClient: srv.Client(),
		BaseURL:    srv.URL,
	}
	tok, err := AuthenticateOneDriveDeviceCode(context.Background(), dc, "client-1", "common", &out)
	if err != nil {
		t.Fatalf("AuthenticateOneDriveDeviceCode() error = %v", err)
	}
	if tok.AccessToken != "od-access" || tok.RefreshToken != "od-refresh" {
		t.Fatalf("unexpected token: %+v", tok)
	}
}
