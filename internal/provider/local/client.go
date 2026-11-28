package local

import (
	"context"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strings"

	"github.com/naviocean/cloud2cloud/internal/provider"
)

// Client implements provider.Source for reading from an existing local directory on disk.
type Client struct{}

// NewClient creates a local filesystem source provider.
func NewClient() *Client {
	return &Client{}
}

// ResolvePath validates that path exists, is not a symlink, and is a directory.
func (c *Client) ResolvePath(ctx context.Context, path string) (provider.Entry, error) {
	if err := ctx.Err(); err != nil {
		return provider.Entry{}, err
	}
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return provider.Entry{}, fmt.Errorf("local source path cannot be empty")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return provider.Entry{}, fmt.Errorf("resolve local path %q: %w", path, err)
	}
	info, err := os.Lstat(abs)
	if err != nil {
		if os.IsNotExist(err) {
			return provider.Entry{}, fmt.Errorf("%w: %s", provider.ErrNotFound, abs)
		}
		return provider.Entry{}, fmt.Errorf("stat local path %q: %w", abs, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return provider.Entry{}, fmt.Errorf("symlinks are not supported as local source: %s", abs)
	}
	if !info.IsDir() {
		return provider.Entry{}, fmt.Errorf("local source path must be a directory: %s", abs)
	}
	return provider.Entry{
		ID:    abs,
		Name:  filepath.Base(abs),
		IsDir: true,
	}, nil
}

// ListFolder lists regular files and subdirectories under folderID, skipping symlinks and special files.
func (c *Client) ListFolder(ctx context.Context, folderID string) ([]provider.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dirEntries, err := os.ReadDir(folderID)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", provider.ErrNotFound, folderID)
		}
		return nil, fmt.Errorf("read local directory %q: %w", folderID, err)
	}

	out := make([]provider.Entry, 0, len(dirEntries))
	for _, de := range dirEntries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Skip symlinks to prevent directory loops or escaping the root tree.
		if de.Type()&os.ModeSymlink != 0 {
			continue
		}
		fullPath := filepath.Join(folderID, de.Name())
		if de.IsDir() {
			out = append(out, provider.Entry{
				ID:       fullPath,
				Name:     de.Name(),
				ParentID: folderID,
				IsDir:    true,
			})
			continue
		}
		if !de.Type().IsRegular() {
			continue
		}
		info, err := de.Info()
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("stat local file %q: %w", fullPath, err)
		}
		mimeType := mime.TypeByExtension(filepath.Ext(de.Name()))
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
		out = append(out, provider.Entry{
			ID:       fullPath,
			Name:     de.Name(),
			ParentID: folderID,
			Size:     info.Size(),
			MimeType: mimeType,
		})
	}
	return out, nil
}

// ReadRange opens a local file, verifies its size has not changed since discovery, and returns a bounded reader.
func (c *Client) ReadRange(ctx context.Context, file provider.Entry, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(file.ID)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", provider.ErrNotFound, file.ID)
		}
		return nil, fmt.Errorf("open local file %q: %w", file.ID, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat local file %q: %w", file.ID, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("local path is not a regular file: %s", file.ID)
	}
	if info.Size() != file.Size {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %s (expected=%d actual=%d)", provider.ErrSourceModified, file.ID, file.Size, info.Size())
	}
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("seek local file %q to %d: %w", file.ID, offset, err)
		}
	}
	return &limitedFileReader{f: f, r: io.LimitReader(f, length)}, nil
}

// ExportFile is unsupported for local filesystem sources.
func (c *Client) ExportFile(_ context.Context, file provider.Entry, _ string) (io.ReadCloser, error) {
	return nil, fmt.Errorf("export is not supported for local file %q", file.Name)
}

type limitedFileReader struct {
	f *os.File
	r io.Reader
}

func (l *limitedFileReader) Read(p []byte) (int, error) {
	return l.r.Read(p)
}

func (l *limitedFileReader) Close() error {
	return l.f.Close()
}
