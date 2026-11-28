package ui

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/naviocean/cloud2cloud/internal/auth"
	"github.com/naviocean/cloud2cloud/internal/config"
	"golang.org/x/oauth2"
)

func TestLocalSourceCLIValidation(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	tokensPath := filepath.Join(tmpDir, "tokens.json")
	dbPath := filepath.Join(tmpDir, "c2c.db")

	ts, err := auth.NewTokenStore(tokensPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.Put(auth.Profile{
		Name:     "gd-main",
		Provider: auth.ProviderGDrive,
		ClientID: "cid",
		Token:    &oauth2.Token{AccessToken: "tok"},
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("auth add rejects reserved local profile", func(t *testing.T) {
		t.Parallel()
		cfg, err := config.DefaultConfig()
		if err != nil {
			t.Fatal(err)
		}
		cfg.TokenFilePath = tokensPath
		cfg.DBPath = dbPath
		cmd := NewRootCmd(&cfg)
		cmd.SetArgs([]string{"auth", "add", "local", "--provider", "gdrive", "--client-id", "cid"})
		err = cmd.Execute()
		if err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("expected reserved profile error, got %v", err)
		}
	})

	t.Run("sync rejects local as destination", func(t *testing.T) {
		t.Parallel()
		cfg, err := config.DefaultConfig()
		if err != nil {
			t.Fatal(err)
		}
		cfg.TokenFilePath = tokensPath
		cfg.DBPath = dbPath
		cmd := NewRootCmd(&cfg)
		cmd.SetArgs([]string{"sync", "gd-main:/Backups", "local:/tmp/out"})
		err = cmd.Execute()
		if err == nil || !strings.Contains(err.Error(), "local destination is not supported") {
			t.Fatalf("expected local destination error, got %v", err)
		}
	})

	t.Run("buildProviders accepts local source without oauth token", func(t *testing.T) {
		t.Parallel()
		srcProf, err := resolveSourceProfile(ts, "local")
		if err != nil {
			t.Fatalf("resolveSourceProfile(local) err = %v", err)
		}
		dstProf, err := ts.Get("gd-main")
		if err != nil {
			t.Fatal(err)
		}
		src, dst, err := buildProviders(context.Background(), ts, srcProf, dstProf, "", "")
		if err != nil {
			t.Fatalf("buildProviders() err = %v", err)
		}
		if src == nil || dst == nil {
			t.Fatalf("expected non-nil src and dst")
		}
	})
}
