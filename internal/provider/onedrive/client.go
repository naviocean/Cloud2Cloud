package onedrive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/naviocean/cloud2cloud/internal/provider"
)

const (
	defaultGraphBase        = "https://graph.microsoft.com/v1.0"
	simpleUploadMaxBytes    = 4 * 1024 * 1024
	fallbackUploadChunkSize = 5 * 1024 * 1024 // exact multiple of 320 KiB
)

// Client implements provider.Source and provider.Dest for Microsoft Graph OneDrive API v1.0.
type Client struct {
	httpClient *http.Client
	dlClient   *http.Client
	baseURL    string

	urlMu    sync.RWMutex
	urlCache map[string]string

	folderLocksMu sync.Mutex
	folderLocks   map[string]*sync.Mutex
}

// Option customizes an OneDrive Client.
type Option func(*Client)

// WithBaseURL overrides the Microsoft Graph base URL (useful for tests).
func WithBaseURL(base string) Option {
	return func(c *Client) {
		c.baseURL = strings.TrimRight(base, "/")
	}
}

// NewClient constructs a OneDrive Source client.
// httpClient should carry OAuth2 credentials for Graph API calls; download URLs are pre-signed.
func NewClient(httpClient *http.Client, opts ...Option) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	c := &Client{
		httpClient:  httpClient,
		dlClient:    &http.Client{Timeout: 120 * time.Second},
		baseURL:     defaultGraphBase,
		urlCache:    make(map[string]string),
		folderLocks: make(map[string]*sync.Mutex),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

type graphItem struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Size        int64  `json:"size"`
	DownloadURL string `json:"@microsoft.graph.downloadUrl"`
	Folder      *struct {
		ChildCount int `json:"childCount"`
	} `json:"folder"`
	File *struct {
		MimeType string `json:"mimeType"`
		Hashes   struct {
			QuickXorHash string `json:"quickXorHash"`
		} `json:"hashes"`
	} `json:"file"`
	ParentReference struct {
		ID string `json:"id"`
	} `json:"parentReference"`
}

func (g graphItem) toEntry(fallbackParent string) provider.Entry {
	parent := g.ParentReference.ID
	if parent == "" {
		parent = fallbackParent
	}
	mimeType := ""
	quickXor := ""
	if g.File != nil {
		mimeType = g.File.MimeType
		quickXor = g.File.Hashes.QuickXorHash
	}
	return provider.Entry{
		ID:           g.ID,
		Name:         g.Name,
		ParentID:     parent,
		IsDir:        g.Folder != nil,
		Size:         g.Size,
		MimeType:     mimeType,
		QuickXorHash: quickXor,
		DownloadURL:  g.DownloadURL,
	}
}

// ResolvePath resolves an OneDrive path (or "root") into an Entry.
func (c *Client) ResolvePath(ctx context.Context, path string) (provider.Entry, error) {
	trimmed := strings.Trim(strings.TrimSpace(path), "/")
	var endpoint string
	if trimmed == "" || trimmed == "root" {
		endpoint = c.baseURL + "/me/drive/root"
	} else {
		segments := strings.Split(trimmed, "/")
		for i, seg := range segments {
			if seg == "." || seg == ".." || seg == "" {
				return provider.Entry{}, fmt.Errorf("invalid path segment %q in %q", seg, path)
			}
			segments[i] = url.PathEscape(seg)
		}
		endpoint = fmt.Sprintf("%s/me/drive/root:/%s", c.baseURL, strings.Join(segments, "/"))
	}

	item, err := c.fetchItem(ctx, endpoint)
	if err != nil {
		return provider.Entry{}, err
	}
	if item.DownloadURL != "" {
		c.setCachedURL(item.ID, item.DownloadURL)
	}
	return item.toEntry("root"), nil
}

// ListFolder lists all children in folderID following @odata.nextLink pagination.
func (c *Client) ListFolder(ctx context.Context, folderID string) ([]provider.Entry, error) {
	var nextURL string
	if folderID == "" || folderID == "root" {
		nextURL = c.baseURL + "/me/drive/root/children"
	} else {
		nextURL = fmt.Sprintf("%s/me/drive/items/%s/children", c.baseURL, url.PathEscape(folderID))
	}

	var entries []provider.Entry
	for nextURL != "" {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, nextURL, nil)
		if err != nil {
			return nil, fmt.Errorf("build onedrive list request: %w", err)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("list onedrive folder %s: %w", folderID, err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read onedrive list response: %w", readErr)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, classifyGraphError(resp.StatusCode, resp.Header, body)
		}

		var page struct {
			Value    []graphItem `json:"value"`
			NextLink string      `json:"@odata.nextLink"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("decode onedrive list response: %w", err)
		}
		for _, item := range page.Value {
			if item.DownloadURL != "" {
				c.setCachedURL(item.ID, item.DownloadURL)
			}
			entries = append(entries, item.toEntry(folderID))
		}
		nextURL = page.NextLink
	}
	return entries, nil
}

// ReadRange downloads bytes [offset, offset+length), automatically refreshing expired pre-signed downloadUrls on 401/403.
func (c *Client) ReadRange(ctx context.Context, file provider.Entry, offset, length int64) (io.ReadCloser, error) {
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	dlURL := c.getCachedURL(file.ID)
	if dlURL == "" {
		dlURL = file.DownloadURL
	}
	if dlURL == "" {
		var err error
		dlURL, err = c.refreshDownloadURL(ctx, file.ID)
		if err != nil {
			return nil, err
		}
	}

	body, status, headers, errBody, err := c.doRangeRequest(ctx, dlURL, offset, length)
	if err == nil {
		return body, nil
	}

	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		freshURL, refreshErr := c.refreshDownloadURL(ctx, file.ID)
		if refreshErr != nil {
			return nil, refreshErr
		}
		body, status, headers, errBody, err = c.doRangeRequest(ctx, freshURL, offset, length)
		if err == nil {
			return body, nil
		}
	}

	if status != 0 {
		return nil, classifyGraphError(status, headers, errBody)
	}
	return nil, err
}

// ExportFile is unsupported for OneDrive items.
func (c *Client) ExportFile(_ context.Context, file provider.Entry, _ string) (io.ReadCloser, error) {
	return nil, fmt.Errorf("onedrive does not support export for %q", file.Name)
}

// EnsureFolder returns an existing folder ID under parentID or creates one safely under a per-folder mutex.
func (c *Client) EnsureFolder(ctx context.Context, parentID, name string) (string, error) {
	lock := c.getFolderLock(parentID + "\x00" + name)
	lock.Lock()
	defer lock.Unlock()

	if existing, err := c.lookupChild(ctx, parentID, name); err != nil {
		return "", err
	} else if existing != nil {
		if !existing.IsDir {
			return "", fmt.Errorf("destination %q exists as a file, not a folder", name)
		}
		return existing.ID, nil
	}

	var endpoint string
	if parentID == "" || parentID == "root" {
		endpoint = c.baseURL + "/me/drive/root/children"
	} else {
		endpoint = fmt.Sprintf("%s/me/drive/items/%s/children", c.baseURL, url.PathEscape(parentID))
	}

	payload, err := json.Marshal(map[string]any{
		"name":                              name,
		"folder":                            map[string]any{},
		"@microsoft.graph.conflictBehavior": "fail",
	})
	if err != nil {
		return "", fmt.Errorf("marshal folder payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("build create folder request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("create onedrive folder %q: %w", name, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return "", fmt.Errorf("read create folder response: %w", readErr)
	}
	if resp.StatusCode == http.StatusConflict {
		existing, lookupErr := c.lookupChild(ctx, parentID, name)
		if lookupErr != nil {
			return "", lookupErr
		}
		if existing != nil && existing.IsDir {
			return existing.ID, nil
		}
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", classifyGraphError(resp.StatusCode, resp.Header, body)
	}

	var created graphItem
	if err := json.Unmarshal(body, &created); err != nil {
		return "", fmt.Errorf("decode created folder: %w", err)
	}
	return created.ID, nil
}

// FindFile looks up a non-folder file by exact name under parentID.
func (c *Client) FindFile(ctx context.Context, parentID, name string) (*provider.Entry, error) {
	entry, err := c.lookupChild(ctx, parentID, name)
	if err != nil || entry == nil || entry.IsDir {
		return nil, err
	}
	return entry, nil
}

func (c *Client) lookupChild(ctx context.Context, parentID, name string) (*provider.Entry, error) {
	endpoint := c.itemColonEndpoint(parentID, name, "")
	item, err := c.fetchItem(ctx, endpoint)
	if err != nil {
		if strings.Contains(err.Error(), provider.ErrNotFound.Error()) {
			return nil, nil
		}
		return nil, err
	}
	entry := item.toEntry(parentID)
	return &entry, nil
}

// UploadMultipart uploads small files directly via PUT :/content and falls back to upload sessions for >4MiB streams.
func (c *Client) UploadMultipart(ctx context.Context, meta provider.UploadMeta, body io.Reader) (provider.UploadResult, error) {
	if meta.Size > simpleUploadMaxBytes {
		return c.uploadViaSession(ctx, meta, body, meta.Size)
	}
	if meta.Size < 0 {
		// Unknown size (e.g. exported Google Workspace doc): read up to 4MiB+1 to decide simple vs session.
		prefix, err := io.ReadAll(io.LimitReader(body, simpleUploadMaxBytes+1))
		if err != nil {
			return provider.UploadResult{}, fmt.Errorf("read stream %q: %w", meta.Name, err)
		}
		if int64(len(prefix)) <= simpleUploadMaxBytes {
			return c.uploadSimple(ctx, meta, bytes.NewReader(prefix), int64(len(prefix)))
		}
		rest, err := io.ReadAll(body)
		if err != nil {
			return provider.UploadResult{}, fmt.Errorf("read remaining stream %q: %w", meta.Name, err)
		}
		combined := append(prefix, rest...)
		return c.uploadViaSession(ctx, meta, bytes.NewReader(combined), int64(len(combined)))
	}
	return c.uploadSimple(ctx, meta, body, meta.Size)
}

func (c *Client) uploadSimple(ctx context.Context, meta provider.UploadMeta, body io.Reader, size int64) (provider.UploadResult, error) {
	endpoint := c.itemColonEndpoint(meta.ParentID, meta.Name, ":/content")
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, body)
	if err != nil {
		return provider.UploadResult{}, fmt.Errorf("build simple upload request: %w", err)
	}
	req.ContentLength = size
	if meta.MimeType != "" {
		req.Header.Set("Content-Type", meta.MimeType)
	} else {
		req.Header.Set("Content-Type", "application/octet-stream")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return provider.UploadResult{}, fmt.Errorf("onedrive simple upload %q: %w", meta.Name, err)
	}
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return provider.UploadResult{}, fmt.Errorf("read simple upload response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return provider.UploadResult{}, classifyGraphError(resp.StatusCode, resp.Header, respBody)
	}

	var item graphItem
	if err := json.Unmarshal(respBody, &item); err != nil {
		return provider.UploadResult{}, fmt.Errorf("decode simple upload result: %w", err)
	}
	return provider.UploadResult{
		FileID: item.ID,
		Name:   item.Name,
		Size:   item.Size,
	}, nil
}

func (c *Client) uploadViaSession(ctx context.Context, meta provider.UploadMeta, body io.Reader, total int64) (provider.UploadResult, error) {
	uploadURI, err := c.InitResumableUpload(ctx, meta)
	if err != nil {
		return provider.UploadResult{}, err
	}
	buf := make([]byte, fallbackUploadChunkSize)
	var offset int64
	for offset < total {
		n, readErr := io.ReadFull(body, buf)
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return provider.UploadResult{}, fmt.Errorf("read upload stream %q: %w", meta.Name, readErr)
		}
		if n == 0 {
			break
		}
		next, res, upErr := c.UploadChunk(ctx, uploadURI, offset, total, bytes.NewReader(buf[:n]), int64(n))
		if upErr != nil {
			return provider.UploadResult{}, upErr
		}
		offset = next
		if res != nil {
			return *res, nil
		}
	}
	return provider.UploadResult{}, fmt.Errorf("upload session ended before completion for %q", meta.Name)
}

// InitResumableUpload creates a Microsoft Graph upload session and returns its pre-signed uploadUrl.
func (c *Client) InitResumableUpload(ctx context.Context, meta provider.UploadMeta) (string, error) {
	endpoint := c.itemColonEndpoint(meta.ParentID, meta.Name, ":/createUploadSession")
	raw, err := json.Marshal(map[string]any{
		"item": map[string]any{
			"@microsoft.graph.conflictBehavior": "replace",
		},
	})
	if err != nil {
		return "", fmt.Errorf("marshal createUploadSession payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("build createUploadSession request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("init onedrive upload session %q: %w", meta.Name, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return "", fmt.Errorf("read createUploadSession response: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", classifyGraphError(resp.StatusCode, resp.Header, body)
	}

	var res struct {
		UploadURL string `json:"uploadUrl"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return "", fmt.Errorf("decode uploadUrl: %w", err)
	}
	if res.UploadURL == "" {
		return "", fmt.Errorf("createUploadSession missing uploadUrl")
	}
	return res.UploadURL, nil
}

// UploadChunk uploads one chunk at [offset, offset+chunkLen) to a OneDrive upload session URL.
func (c *Client) UploadChunk(ctx context.Context, uploadURI string, offset, total int64, chunk io.Reader, chunkLen int64) (int64, *provider.UploadResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURI, chunk)
	if err != nil {
		return offset, nil, fmt.Errorf("build onedrive chunk request: %w", err)
	}
	req.ContentLength = chunkLen
	req.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+chunkLen-1, total))

	resp, err := c.dlClient.Do(req)
	if err != nil {
		return offset, nil, fmt.Errorf("upload onedrive chunk at %d: %w", offset, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return offset, nil, fmt.Errorf("read onedrive chunk response: %w", readErr)
	}

	switch resp.StatusCode {
	case http.StatusAccepted: // 202 Accepted
		next, parseErr := parseNextExpectedRange(body)
		if parseErr != nil {
			return offset + chunkLen, nil, nil
		}
		return next, nil, nil
	case http.StatusOK, http.StatusCreated:
		var item graphItem
		if err := json.Unmarshal(body, &item); err != nil {
			return offset, nil, fmt.Errorf("decode completed upload item: %w", err)
		}
		return total, &provider.UploadResult{
			FileID: item.ID,
			Name:   item.Name,
			Size:   item.Size,
		}, nil
	case http.StatusNotFound, http.StatusGone:
		return offset, nil, fmt.Errorf("%w: %s", provider.ErrUploadExpired, strings.TrimSpace(string(body)))
	default:
		return offset, nil, classifyGraphError(resp.StatusCode, resp.Header, body)
	}
}

// QueryUploadOffset queries a OneDrive upload session for the next expected byte offset.
func (c *Client) QueryUploadOffset(ctx context.Context, uploadURI string, total int64) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uploadURI, nil)
	if err != nil {
		return 0, fmt.Errorf("build onedrive offset query: %w", err)
	}
	resp, err := c.dlClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("query onedrive upload offset: %w", err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return 0, fmt.Errorf("read onedrive offset query: %w", readErr)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		next, parseErr := parseNextExpectedRange(body)
		if parseErr != nil {
			return 0, nil
		}
		return next, nil
	case http.StatusNotFound, http.StatusGone:
		return 0, fmt.Errorf("%w: %s", provider.ErrUploadExpired, strings.TrimSpace(string(body)))
	default:
		return 0, classifyGraphError(resp.StatusCode, resp.Header, body)
	}
}

func (c *Client) itemColonEndpoint(parentID, name, suffix string) string {
	escapedName := url.PathEscape(name)
	if parentID == "" || parentID == "root" {
		return fmt.Sprintf("%s/me/drive/root:/%s%s", c.baseURL, escapedName, suffix)
	}
	return fmt.Sprintf("%s/me/drive/items/%s:/%s%s", c.baseURL, url.PathEscape(parentID), escapedName, suffix)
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

func parseNextExpectedRange(body []byte) (int64, error) {
	var payload struct {
		NextExpectedRanges []string `json:"nextExpectedRanges"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, err
	}
	if len(payload.NextExpectedRanges) == 0 {
		return 0, fmt.Errorf("missing nextExpectedRanges")
	}
	rangeSpec := strings.TrimSpace(payload.NextExpectedRanges[0])
	startStr, _, _ := strings.Cut(rangeSpec, "-")
	return strconv.ParseInt(startStr, 10, 64)
}

func (c *Client) doRangeRequest(ctx context.Context, dlURL string, offset, length int64) (io.ReadCloser, int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return nil, 0, nil, nil, fmt.Errorf("build range request: %w", err)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))

	resp, err := c.dlClient.Do(req)
	if err != nil {
		return nil, 0, nil, nil, fmt.Errorf("onedrive range download: %w", err)
	}
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusPartialContent {
		return resp.Body, resp.StatusCode, resp.Header, nil, nil
	}
	errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	return nil, resp.StatusCode, resp.Header, errBody, fmt.Errorf("onedrive download status %d", resp.StatusCode)
}

func (c *Client) refreshDownloadURL(ctx context.Context, itemID string) (string, error) {
	endpoint := fmt.Sprintf("%s/me/drive/items/%s", c.baseURL, url.PathEscape(itemID))
	item, err := c.fetchItem(ctx, endpoint)
	if err != nil {
		return "", err
	}
	if item.DownloadURL == "" {
		return "", fmt.Errorf("onedrive item %s missing downloadUrl", itemID)
	}
	c.setCachedURL(itemID, item.DownloadURL)
	return item.DownloadURL, nil
}

func (c *Client) fetchItem(ctx context.Context, endpoint string) (graphItem, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return graphItem{}, fmt.Errorf("build item request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return graphItem{}, fmt.Errorf("fetch onedrive item: %w", err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return graphItem{}, fmt.Errorf("read onedrive item: %w", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		return graphItem{}, classifyGraphError(resp.StatusCode, resp.Header, body)
	}
	var item graphItem
	if err := json.Unmarshal(body, &item); err != nil {
		return graphItem{}, fmt.Errorf("decode onedrive item: %w", err)
	}
	return item, nil
}

func (c *Client) getCachedURL(id string) string {
	c.urlMu.RLock()
	defer c.urlMu.RUnlock()
	return c.urlCache[id]
}

func (c *Client) setCachedURL(id, dlURL string) {
	c.urlMu.Lock()
	defer c.urlMu.Unlock()
	c.urlCache[id] = dlURL
}

func classifyGraphError(status int, headers http.Header, body []byte) error {
	msg := strings.TrimSpace(string(body))
	retryAfter := parseRetryAfter(headers.Get("Retry-After"))

	switch status {
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s", provider.ErrNotFound, msg)
	case http.StatusUnauthorized:
		return fmt.Errorf("%w: %s", provider.ErrUnauthorized, msg)
	case http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusBadGateway, http.StatusInternalServerError:
		return &provider.RateLimitError{RetryAfter: retryAfter, Message: msg}
	}
	return fmt.Errorf("onedrive api status %d: %s", status, msg)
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
