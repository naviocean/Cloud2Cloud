package local

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/naviocean/cloud2cloud/internal/provider"
)

func TestResolvePath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := NewClient()

	root := t.TempDir()
	entry, err := c.ResolvePath(ctx, root)
	if err != nil {
		t.Fatalf("ResolvePath(dir) err = %v", err)
	}
	if !entry.IsDir || entry.ID != root {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	// Non-existent path returns ErrNotFound.
	_, err = c.ResolvePath(ctx, filepath.Join(root, "missing"))
	if !errors.Is(err, provider.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Regular file is rejected because source must be a directory.
	filePath := filepath.Join(root, "file.txt")
	if err := os.WriteFile(filePath, []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ResolvePath(ctx, filePath); err == nil {
		t.Fatal("expected error when resolving a regular file")
	}

	// Symlink directory is rejected.
	targetDir := filepath.Join(root, "real")
	if err := os.Mkdir(targetDir, 0o755); err != nil {
		t.Fatal(err)
	}
	symDir := filepath.Join(root, "link")
	if err := os.Symlink(targetDir, symDir); err != nil {
		t.Skipf("symlink unsupported in environment: %v", err)
	}
	if _, err := c.ResolvePath(ctx, symDir); err == nil {
		t.Fatal("expected error when resolving a symlink directory")
	}
}

func TestListFolderSkipsSymlinksAndKeepsDotfiles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := NewClient()

	root := t.TempDir()
	subDir := filepath.Join(root, "sub")
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "data.bin"), []byte("12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".env"), []byte("SECRET=1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "data.bin"), filepath.Join(root, "link.bin")); err != nil {
		t.Skipf("symlink unsupported in environment: %v", err)
	}

	entries, err := c.ListFolder(ctx, root)
	if err != nil {
		t.Fatalf("ListFolder() err = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries (sub, data.bin, .env), got %d: %+v", len(entries), entries)
	}

	names := make(map[string]provider.Entry, len(entries))
	for _, e := range entries {
		names[e.Name] = e
	}
	if !names["sub"].IsDir {
		t.Fatalf("expected sub to be a directory")
	}
	if names["data.bin"].Size != 5 {
		t.Fatalf("expected data.bin size 5, got %d", names["data.bin"].Size)
	}
	if _, ok := names[".env"]; !ok {
		t.Fatalf("expected dotfile .env to be included")
	}
	if _, ok := names["link.bin"]; ok {
		t.Fatalf("expected symlink link.bin to be skipped")
	}
}

func TestReadRangeAndDetectsModifiedFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := NewClient()

	root := t.TempDir()
	p := filepath.Join(root, "chunked.txt")
	if err := os.WriteFile(p, []byte("0123456789"), 0o600); err != nil {
		t.Fatal(err)
	}

	entry := provider.Entry{ID: p, Name: "chunked.txt", Size: 10}
	rc, err := c.ReadRange(ctx, entry, 3, 4)
	if err != nil {
		t.Fatalf("ReadRange() err = %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "3456" {
		t.Fatalf("expected %q, got %q", "3456", string(got))
	}

	// Simulate file growing mid-transfer.
	if err := os.WriteFile(p, []byte("0123456789ABCDEF"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = c.ReadRange(ctx, entry, 0, 10)
	if !errors.Is(err, provider.ErrSourceModified) {
		t.Fatalf("expected ErrSourceModified, got %v", err)
	}
}
