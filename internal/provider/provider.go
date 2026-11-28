package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"
)

var (
	// ErrRateLimited indicates a transient API rate limit (HTTP 429 / 403 rateLimitExceeded).
	ErrRateLimited = errors.New("provider rate limited")
	// ErrQuotaExceeded indicates a hard daily quota limit (e.g. Google Drive 750GB/day).
	ErrQuotaExceeded = errors.New("provider daily quota exceeded")
	// ErrUploadExpired indicates a resumable upload URI is no longer valid (404/410).
	ErrUploadExpired = errors.New("resumable upload session expired")
	// ErrNotFound indicates a remote item or path does not exist.
	ErrNotFound = errors.New("remote item not found")
	// ErrUnauthorized indicates invalid or expired credentials/download URL.
	ErrUnauthorized = errors.New("provider unauthorized")
	// ErrSourceModified indicates a source file changed size during transfer.
	ErrSourceModified = errors.New("source file modified during transfer")
)

// RateLimitError wraps ErrRateLimited with an optional server-provided Retry-After duration.
type RateLimitError struct {
	RetryAfter time.Duration
	Message    string
}

func (e *RateLimitError) Error() string {
	if e.RetryAfter > 0 {
		return fmt.Sprintf("%s (retry after %s): %s", ErrRateLimited.Error(), e.RetryAfter, e.Message)
	}
	return fmt.Sprintf("%s: %s", ErrRateLimited.Error(), e.Message)
}

func (e *RateLimitError) Unwrap() error {
	return ErrRateLimited
}

// Entry represents a file or folder returned by a cloud provider.
type Entry struct {
	ID           string
	Name         string
	ParentID     string
	IsDir        bool
	Size         int64
	MimeType     string
	MD5          string
	QuickXorHash string
	DownloadURL  string
	IsGoogleDoc  bool
}

// UploadMeta describes a destination file to be uploaded.
type UploadMeta struct {
	ParentID string
	Name     string
	MimeType string
	Size     int64
}

// UploadResult holds destination metadata returned after upload completion.
type UploadResult struct {
	FileID string
	Name   string
	Size   int64
	MD5    string
}

// Source abstracts read-only listing and streaming from OneDrive or Google Drive.
type Source interface {
	ResolvePath(ctx context.Context, path string) (Entry, error)
	ListFolder(ctx context.Context, folderID string) ([]Entry, error)
	ReadRange(ctx context.Context, file Entry, offset, length int64) (io.ReadCloser, error)
	ExportFile(ctx context.Context, file Entry, targetMime string) (io.ReadCloser, error)
}

// Dest abstracts folder creation, collision lookup, and zero-disk uploads to Google Drive or OneDrive.
type Dest interface {
	ResolvePath(ctx context.Context, path string) (Entry, error)
	ListFolder(ctx context.Context, folderID string) ([]Entry, error)
	EnsureFolder(ctx context.Context, parentID, name string) (string, error)
	FindFile(ctx context.Context, parentID, name string) (*Entry, error)
	UploadMultipart(ctx context.Context, meta UploadMeta, body io.Reader) (UploadResult, error)
	InitResumableUpload(ctx context.Context, meta UploadMeta) (string, error)
	UploadChunk(ctx context.Context, uploadURI string, offset, total int64, chunk io.Reader, chunkLen int64) (nextOffset int64, result *UploadResult, err error)
	QueryUploadOffset(ctx context.Context, uploadURI string, total int64) (int64, error)
}
