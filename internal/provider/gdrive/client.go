package gdrive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/naviocean/cloud2cloud/internal/provider"
)

const (
	defaultAPIBase    = "https://www.googleapis.com/drive/v3"
	defaultUploadBase = "https://www.googleapis.com/upload/drive/v3"
	folderMimeType    = "application/vnd.google-apps.folder"
	googleAppsPrefix  = "application/vnd.google-apps."
)

// Client implements provider.Source and provider.Dest for Google Drive API v3.
type Client struct {
	httpClient *http.Client
	apiBase    string
	uploadBase string
	driveID    string

	folderLocksMu sync.Mutex
	folderLocks   map[string]*sync.Mutex
}

// Option customizes a Google Drive Client.
type Option func(*Client)

// WithBaseURL overrides the Google Drive API v3 base URL (useful for tests).
func WithBaseURL(base string) Option {
	return func(c *Client) {
		c.apiBase = strings.TrimRight(base, "/")
	}
}

// WithUploadBaseURL overrides the Google Drive upload API v3 base URL (useful for tests).
func WithUploadBaseURL(base string) Option {
	return func(c *Client) {
		c.uploadBase = strings.TrimRight(base, "/")
	}
}

// WithDriveID scopes path resolution and listings to a specific Google Shared Drive ID.
func WithDriveID(driveID string) Option {
	return func(c *Client) {
		c.driveID = strings.TrimSpace(driveID)
	}
}

// SharedDrive represents a Google Workspace Shared Drive.
type SharedDrive struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// NewClient creates a Google Drive v3 client backed by httpClient (typically oauth2-wrapped).
func NewClient(httpClient *http.Client, opts ...Option) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	c := &Client{
		httpClient:  httpClient,
		apiBase:     defaultAPIBase,
		uploadBase:  defaultUploadBase,
		folderLocks: make(map[string]*sync.Mutex),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

type driveFile struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Parents     []string `json:"parents"`
	MimeType    string   `json:"mimeType"`
	Size        string   `json:"size"`
	MD5Checksum string   `json:"md5Checksum"`
}

func (f driveFile) toEntry(fallbackParent string) (provider.Entry, error) {
	var sz int64
	if f.Size != "" {
		parsed, err := strconv.ParseInt(f.Size, 10, 64)
		if err != nil {
			return provider.Entry{}, fmt.Errorf("parse size %q for %s: %w", f.Size, f.ID, err)
		}
		sz = parsed
	}
	parent := fallbackParent
	if len(f.Parents) > 0 {
		parent = f.Parents[0]
	}
	isDir := f.MimeType == folderMimeType
	isGDoc := strings.HasPrefix(f.MimeType, googleAppsPrefix) && !isDir
	return provider.Entry{
		ID:          f.ID,
		Name:        f.Name,
		ParentID:    parent,
		IsDir:       isDir,
		Size:        sz,
		MimeType:    f.MimeType,
		MD5:         f.MD5Checksum,
		IsGoogleDoc: isGDoc,
	}, nil
}

func (c *Client) rootID() string {
	if c.driveID != "" {
		return c.driveID
	}
	return "root"
}

func (c *Client) driveScopeParams() string {
	if c.driveID == "" {
		return ""
	}
	return "&corpora=drive&driveId=" + url.QueryEscape(c.driveID)
}

// ListSharedDrives lists all Google Shared Drives accessible to the authenticated account.
func (c *Client) ListSharedDrives(ctx context.Context) ([]SharedDrive, error) {
	var drives []SharedDrive
	pageToken := ""
	for {
		u := fmt.Sprintf("%s/drives?pageSize=100", c.apiBase)
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, fmt.Errorf("build drives request: %w", err)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("list shared drives: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read drives response: %w", readErr)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, classifyHTTPError(resp.StatusCode, resp.Header, body)
		}
		var page struct {
			NextPageToken string        `json:"nextPageToken"`
			Drives        []SharedDrive `json:"drives"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("decode drives response: %w", err)
		}
		drives = append(drives, page.Drives...)
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	return drives, nil
}

// ResolvePath walks path segments starting at My Drive "root" or the configured Shared Drive ID.
func (c *Client) ResolvePath(ctx context.Context, path string) (provider.Entry, error) {
	root := c.rootID()
	trimmed := strings.Trim(strings.TrimSpace(path), "/")
	if trimmed == "" || trimmed == "root" {
		return provider.Entry{
			ID:       root,
			Name:     root,
			IsDir:    true,
			MimeType: folderMimeType,
		}, nil
	}

	parts := strings.Split(trimmed, "/")
	currentParent := root
	var current provider.Entry
	for _, part := range parts {
		if part == "" {
			continue
		}
		item, err := c.findItem(ctx, currentParent, part, false, false)
		if err != nil {
			return provider.Entry{}, err
		}
		if item == nil {
			return provider.Entry{}, fmt.Errorf("path segment %q under %q: %w", part, currentParent, provider.ErrNotFound)
		}
		current = *item
		currentParent = item.ID
	}
	return current, nil
}

// ListFolder lists all non-trashed children of folderID across all pages.
func (c *Client) ListFolder(ctx context.Context, folderID string) ([]provider.Entry, error) {
	if folderID == "" || folderID == "root" {
		folderID = c.rootID()
	}
	var entries []provider.Entry
	pageToken := ""
	query := fmt.Sprintf("'%s' in parents and trashed = false", escapeDriveQuery(folderID))

	for {
		u := fmt.Sprintf("%s/files?q=%s&pageSize=1000&fields=%s&supportsAllDrives=true&includeItemsFromAllDrives=true%s",
			c.apiBase,
			url.QueryEscape(query),
			url.QueryEscape("nextPageToken,files(id,name,parents,mimeType,size,md5Checksum)"),
			c.driveScopeParams(),
		)
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, fmt.Errorf("build list request: %w", err)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("list folder %s: %w", folderID, err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read list response: %w", readErr)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, classifyHTTPError(resp.StatusCode, resp.Header, body)
		}

		var page struct {
			NextPageToken string      `json:"nextPageToken"`
			Files         []driveFile `json:"files"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("decode list response: %w", err)
		}
		for _, f := range page.Files {
			entry, err := f.toEntry(folderID)
			if err != nil {
				return nil, err
			}
			entries = append(entries, entry)
		}
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	return entries, nil
}

// ReadRange streams a byte range [offset, offset+length) directly from Google Drive.
func (c *Client) ReadRange(ctx context.Context, file provider.Entry, offset, length int64) (io.ReadCloser, error) {
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	u := fmt.Sprintf("%s/files/%s?alt=media&supportsAllDrives=true", c.apiBase, url.PathEscape(file.ID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("build range request: %w", err)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("read range %s: %w", file.ID, err)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		return nil, classifyHTTPError(resp.StatusCode, resp.Header, body)
	}
	return resp.Body, nil
}

// ExportFile exports a Google Workspace document to targetMime (defaults to Office formats).
func (c *Client) ExportFile(ctx context.Context, file provider.Entry, targetMime string) (io.ReadCloser, error) {
	if targetMime == "" {
		targetMime = defaultExportMime(file.MimeType)
	}
	u := fmt.Sprintf("%s/files/%s/export?mimeType=%s",
		c.apiBase, url.PathEscape(file.ID), url.QueryEscape(targetMime),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("build export request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("export file %s: %w", file.ID, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		return nil, classifyHTTPError(resp.StatusCode, resp.Header, body)
	}
	return resp.Body, nil
}

// EnsureFolder returns the existing folder ID under parentID or creates one safely under a per-folder mutex.
func (c *Client) EnsureFolder(ctx context.Context, parentID, name string) (string, error) {
	lock := c.getFolderLock(parentID + "\x00" + name)
	lock.Lock()
	defer lock.Unlock()

	existing, err := c.findItem(ctx, parentID, name, true, true)
	if err != nil {
		return "", err
	}
	if existing != nil {
		return existing.ID, nil
	}

	payload := map[string]any{
		"name":     name,
		"mimeType": folderMimeType,
		"parents":  []string{parentID},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal folder payload: %w", err)
	}

	u := fmt.Sprintf("%s/files?fields=id&supportsAllDrives=true", c.apiBase)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("build create folder request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("create folder %q: %w", name, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return "", fmt.Errorf("read create folder response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", classifyHTTPError(resp.StatusCode, resp.Header, body)
	}

	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &created); err != nil {
		return "", fmt.Errorf("decode created folder: %w", err)
	}
	return created.ID, nil
}

// FindFile looks up a non-folder file by exact name in parentID.
func (c *Client) FindFile(ctx context.Context, parentID, name string) (*provider.Entry, error) {
	return c.findItem(ctx, parentID, name, true, false)
}

func (c *Client) findItem(ctx context.Context, parentID, name string, filterKind, wantFolder bool) (*provider.Entry, error) {
	var q string
	if filterKind {
		if wantFolder {
			q = fmt.Sprintf("'%s' in parents and name = '%s' and mimeType = '%s' and trashed = false",
				escapeDriveQuery(parentID), escapeDriveQuery(name), folderMimeType)
		} else {
			q = fmt.Sprintf("'%s' in parents and name = '%s' and mimeType != '%s' and trashed = false",
				escapeDriveQuery(parentID), escapeDriveQuery(name), folderMimeType)
		}
	} else {
		q = fmt.Sprintf("'%s' in parents and name = '%s' and trashed = false",
			escapeDriveQuery(parentID), escapeDriveQuery(name))
	}

	u := fmt.Sprintf("%s/files?q=%s&pageSize=1&fields=%s&supportsAllDrives=true&includeItemsFromAllDrives=true%s",
		c.apiBase, url.QueryEscape(q), url.QueryEscape("files(id,name,parents,mimeType,size,md5Checksum)"), c.driveScopeParams(),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("build find request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("find item %q: %w", name, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, fmt.Errorf("read find response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, classifyHTTPError(resp.StatusCode, resp.Header, body)
	}

	var res struct {
		Files []driveFile `json:"files"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("decode find response: %w", err)
	}
	if len(res.Files) == 0 {
		return nil, nil
	}
	entry, err := res.Files[0].toEntry(parentID)
	if err != nil {
		return nil, err
	}
	return &entry, nil
}

// UploadMultipart streams a small file in a single multipart/related request without buffering the whole file.
func (c *Client) UploadMultipart(ctx context.Context, meta provider.UploadMeta, body io.Reader) (provider.UploadResult, error) {
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)

	metaBytes, err := json.Marshal(map[string]any{
		"name":    meta.Name,
		"parents": []string{meta.ParentID},
	})
	if err != nil {
		return provider.UploadResult{}, fmt.Errorf("marshal multipart meta: %w", err)
	}

	mimeType := meta.MimeType
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}

	go func() {
		defer pw.Close()
		metaHdr := make(textproto.MIMEHeader)
		metaHdr.Set("Content-Type", "application/json; charset=UTF-8")
		part, err := mw.CreatePart(metaHdr)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		if _, err := part.Write(metaBytes); err != nil {
			_ = pw.CloseWithError(err)
			return
		}

		mediaHdr := make(textproto.MIMEHeader)
		mediaHdr.Set("Content-Type", mimeType)
		mediaPart, err := mw.CreatePart(mediaHdr)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		if body != nil {
			if _, err := io.Copy(mediaPart, body); err != nil {
				_ = pw.CloseWithError(err)
				return
			}
		}
		if err := mw.Close(); err != nil {
			_ = pw.CloseWithError(err)
		}
	}()

	u := fmt.Sprintf("%s/files?uploadType=multipart&fields=id,name,size,md5Checksum&supportsAllDrives=true", c.uploadBase)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, pr)
	if err != nil {
		_ = pr.Close()
		return provider.UploadResult{}, fmt.Errorf("build multipart request: %w", err)
	}
	req.Header.Set("Content-Type", "multipart/related; boundary="+mw.Boundary())

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return provider.UploadResult{}, fmt.Errorf("multipart upload %q: %w", meta.Name, err)
	}
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return provider.UploadResult{}, fmt.Errorf("read multipart response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return provider.UploadResult{}, classifyHTTPError(resp.StatusCode, resp.Header, respBody)
	}

	return parseUploadResult(respBody)
}

// InitResumableUpload initiates a Google Drive resumable session and returns the session URI.
func (c *Client) InitResumableUpload(ctx context.Context, meta provider.UploadMeta) (string, error) {
	payload := map[string]any{
		"name":    meta.Name,
		"parents": []string{meta.ParentID},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal resumable metadata: %w", err)
	}

	u := fmt.Sprintf("%s/files?uploadType=resumable&fields=id,name,size,md5Checksum&supportsAllDrives=true", c.uploadBase)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("build resumable init request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=UTF-8")
	if meta.Size >= 0 {
		req.Header.Set("X-Upload-Content-Length", strconv.FormatInt(meta.Size, 10))
	}
	if meta.MimeType != "" {
		req.Header.Set("X-Upload-Content-Type", meta.MimeType)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("init resumable upload %q: %w", meta.Name, err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", classifyHTTPError(resp.StatusCode, resp.Header, body)
	}

	loc := resp.Header.Get("Location")
	if loc == "" {
		return "", fmt.Errorf("resumable init missing Location header")
	}
	return loc, nil
}

// UploadChunk uploads one chunk at [offset, offset+chunkLen) to uploadURI.
func (c *Client) UploadChunk(ctx context.Context, uploadURI string, offset, total int64, chunk io.Reader, chunkLen int64) (int64, *provider.UploadResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURI, chunk)
	if err != nil {
		return offset, nil, fmt.Errorf("build upload chunk request: %w", err)
	}
	req.ContentLength = chunkLen
	if total == 0 {
		req.Header.Set("Content-Range", "bytes */0")
	} else {
		req.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+chunkLen-1, total))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return offset, nil, fmt.Errorf("upload chunk at %d: %w", offset, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return offset, nil, fmt.Errorf("read chunk response: %w", readErr)
	}

	switch resp.StatusCode {
	case http.StatusPermanentRedirect: // 308 Resume Incomplete
		next, parseErr := parseRangeHeader(resp.Header.Get("Range"))
		if parseErr != nil {
			return offset + chunkLen, nil, nil
		}
		return next, nil, nil
	case http.StatusOK, http.StatusCreated:
		res, parseErr := parseUploadResult(body)
		if parseErr != nil {
			return offset, nil, parseErr
		}
		return total, &res, nil
	default:
		return offset, nil, classifyHTTPError(resp.StatusCode, resp.Header, body)
	}
}

// QueryUploadOffset asks Google Drive how many bytes have already been committed for uploadURI.
func (c *Client) QueryUploadOffset(ctx context.Context, uploadURI string, total int64) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURI, http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("build offset query request: %w", err)
	}
	req.ContentLength = 0
	req.Header.Set("Content-Range", fmt.Sprintf("bytes */%d", total))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("query upload offset: %w", err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusPermanentRedirect:
		rangeHeader := resp.Header.Get("Range")
		if rangeHeader == "" {
			return 0, nil
		}
		return parseRangeHeader(rangeHeader)
	case http.StatusOK, http.StatusCreated:
		return total, nil
	default:
		return 0, classifyHTTPError(resp.StatusCode, resp.Header, body)
	}
}

func (c *Client) getFolderLock(key string) *sync.Mutex {
	c.folderLocksMu.Lock()
	defer c.folderLocksMu.Unlock()
	m, ok := c.folderLocks[key]
	if !ok {
		m = &sync.Mutex{}
		c.folderLocks[key] = m
	}
	return m
}

func parseRangeHeader(h string) (int64, error) {
	// Format: bytes=0-8388607
	trimmed := strings.TrimPrefix(strings.TrimSpace(h), "bytes=")
	parts := strings.Split(trimmed, "-")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid Range header %q", h)
	}
	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse Range end %q: %w", h, err)
	}
	return end + 1, nil
}

func parseUploadResult(body []byte) (provider.UploadResult, error) {
	var df driveFile
	if err := json.Unmarshal(body, &df); err != nil {
		return provider.UploadResult{}, fmt.Errorf("decode upload result: %w", err)
	}
	var sz int64
	if df.Size != "" {
		parsed, err := strconv.ParseInt(df.Size, 10, 64)
		if err != nil {
			return provider.UploadResult{}, fmt.Errorf("parse uploaded size %q: %w", df.Size, err)
		}
		sz = parsed
	}
	return provider.UploadResult{
		FileID: df.ID,
		Name:   df.Name,
		Size:   sz,
		MD5:    df.MD5Checksum,
	}, nil
}

func classifyHTTPError(status int, headers http.Header, body []byte) error {
	msg := strings.TrimSpace(string(body))
	retryAfter := parseRetryAfter(headers.Get("Retry-After"))

	switch status {
	case http.StatusNotFound, http.StatusGone:
		if strings.Contains(msg, "upload") || status == http.StatusGone {
			return fmt.Errorf("%w: %s", provider.ErrUploadExpired, msg)
		}
		return fmt.Errorf("%w: %s", provider.ErrNotFound, msg)
	case http.StatusUnauthorized:
		return fmt.Errorf("%w: %s", provider.ErrUnauthorized, msg)
	case http.StatusTooManyRequests:
		return &provider.RateLimitError{RetryAfter: retryAfter, Message: msg}
	case http.StatusForbidden:
		if strings.Contains(msg, "dailyLimitExceeded") || strings.Contains(msg, "storageQuotaExceeded") || strings.Contains(msg, "teamDriveFileLimitExceeded") {
			return fmt.Errorf("%w: %s", provider.ErrQuotaExceeded, msg)
		}
		if strings.Contains(msg, "rateLimitExceeded") || strings.Contains(msg, "userRateLimitExceeded") {
			return &provider.RateLimitError{RetryAfter: retryAfter, Message: msg}
		}
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return &provider.RateLimitError{RetryAfter: retryAfter, Message: msg}
	}
	return fmt.Errorf("gdrive api status %d: %s", status, msg)
}

func parseRetryAfter(val string) time.Duration {
	if val == "" {
		return 0
	}
	secs, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil || secs <= 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}

func escapeDriveQuery(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `\'`)
}

func defaultExportMime(googleMime string) string {
	switch googleMime {
	case "application/vnd.google-apps.document":
		return "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	case "application/vnd.google-apps.spreadsheet":
		return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case "application/vnd.google-apps.presentation":
		return "application/vnd.openxmlformats-officedocument.presentationml.presentation"
	default:
		return "application/pdf"
	}
}
