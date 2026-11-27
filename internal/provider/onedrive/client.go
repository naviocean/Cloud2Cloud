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

const defaultGraphBase = "https://graph.microsoft.com/v1.0"

// Client implements provider.Source for Microsoft Graph OneDrive API v1.0.
type Client struct {
	httpClient *http.Client
	dlClient   *http.Client
	baseURL    string

	urlMu    sync.RWMutex
	urlCache map[string]string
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
		httpClient: httpClient,
		dlClient:   &http.Client{Timeout: 120 * time.Second},
		baseURL:    defaultGraphBase,
		urlCache:   make(map[string]string),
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
