package gdrive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naviocean/cloud2cloud/internal/provider"
)

func TestEnsureFolderDeduplication(t *testing.T) {
	t.Parallel()

	var createCalls atomic.Int32
	var createdOnce atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/files":
			if createdOnce.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []driveFile{{ID: "folder-1", Name: "Backups", MimeType: folderMimeType}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"files": []driveFile{}})
		case r.Method == http.MethodPost && r.URL.Path == "/files":
			createCalls.Add(1)
			createdOnce.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]string{"id": "folder-1"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithBaseURL(srv.URL))
	var wg sync.WaitGroup
	ids := make([]string, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id, err := client.EnsureFolder(context.Background(), "root", "Backups")
			if err != nil {
				t.Errorf("EnsureFolder() err = %v", err)
				return
			}
			ids[idx] = id
		}(i)
	}
	wg.Wait()

	if createCalls.Load() != 1 {
		t.Fatalf("createCalls = %d, want 1", createCalls.Load())
	}
	for i, id := range ids {
		if id != "folder-1" {
			t.Fatalf("ids[%d] = %q, want folder-1", i, id)
		}
	}
}

func TestResumableUploadAndOffsetQuery(t *testing.T) {
	t.Parallel()

	payload := []byte("0123456789ABCDEF")
	var uploaded bytes.Buffer

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/files":
			w.Header().Set("Location", srv.URL+"/upload-session/1")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && r.URL.Path == "/upload-session/1":
			cr := r.Header.Get("Content-Range")
			if cr == fmt.Sprintf("bytes */%d", len(payload)) {
				w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", uploaded.Len()-1))
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}
			chunk, _ := io.ReadAll(r.Body)
			uploaded.Write(chunk)
			if uploaded.Len() < len(payload) {
				w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", uploaded.Len()-1))
				w.WriteHeader(http.StatusPermanentRedirect)
				return
			}
			_ = json.NewEncoder(w).Encode(driveFile{
				ID:          "file-99",
				Name:        "test.bin",
				Size:        fmt.Sprintf("%d", len(payload)),
				MD5Checksum: "deadbeef",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithUploadBaseURL(srv.URL))
	uri, err := client.InitResumableUpload(context.Background(), provider.UploadMeta{
		ParentID: "root",
		Name:     "test.bin",
		Size:     int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("InitResumableUpload() err = %v", err)
	}

	next, res, err := client.UploadChunk(context.Background(), uri, 0, int64(len(payload)), bytes.NewReader(payload[:8]), 8)
	if err != nil || res != nil || next != 8 {
		t.Fatalf("chunk 1 got next=%d res=%v err=%v", next, res, err)
	}

	queried, err := client.QueryUploadOffset(context.Background(), uri, int64(len(payload)))
	if err != nil || queried != 8 {
		t.Fatalf("QueryUploadOffset() = %d, err = %v", queried, err)
	}

	next, res, err = client.UploadChunk(context.Background(), uri, 8, int64(len(payload)), bytes.NewReader(payload[8:]), 8)
	if err != nil || res == nil || res.FileID != "file-99" || next != int64(len(payload)) {
		t.Fatalf("chunk 2 got next=%d res=%+v err=%v", next, res, err)
	}
	if !bytes.Equal(uploaded.Bytes(), payload) {
		t.Fatalf("uploaded bytes mismatch")
	}
}

func TestClassifyErrorsAndListPagination(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files":
			if strings.Contains(r.URL.RawQuery, "pageToken=p2") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []driveFile{{ID: "2", Name: "b.doc", MimeType: "application/vnd.google-apps.document"}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "p2",
				"files":         []driveFile{{ID: "1", Name: "a.bin", MimeType: "application/octet-stream", Size: "123", MD5Checksum: "abc"}},
			})
		case "/rate-limit":
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rateLimitExceeded"}`))
		case "/daily-quota":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"dailyLimitExceeded"}`))
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithBaseURL(srv.URL))
	items, err := client.ListFolder(context.Background(), "root")
	if err != nil {
		t.Fatalf("ListFolder() err = %v", err)
	}
	if len(items) != 2 || items[0].Size != 123 || !items[1].IsGoogleDoc {
		t.Fatalf("unexpected items: %+v", items)
	}

	err = classifyHTTPError(http.StatusTooManyRequests, http.Header{"Retry-After": []string{"7"}}, []byte("slow down"))
	if !errors.Is(err, provider.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
	var rlErr *provider.RateLimitError
	if !errors.As(err, &rlErr) || rlErr.RetryAfter != 7*time.Second {
		t.Fatalf("expected RetryAfter=7s, got %+v", rlErr)
	}

	err = classifyHTTPError(http.StatusForbidden, nil, []byte(`{"reason":"dailyLimitExceeded"}`))
	if !errors.Is(err, provider.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded, got %v", err)
	}
}

func TestSharedDriveSupport(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/drives":
			if strings.Contains(r.URL.RawQuery, "pageToken=d2") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"drives": []SharedDrive{{ID: "0AM-drive-2", Name: "Media Archive"}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "d2",
				"drives":        []SharedDrive{{ID: "0AM-drive-1", Name: "Team Docs"}},
			})
		case "/files":
			q := r.URL.Query()
			if q.Get("corpora") != "drive" || q.Get("driveId") != "0AM-drive-1" {
				t.Fatalf("missing Shared Drive query params: %s", r.URL.RawQuery)
			}
			if strings.Contains(q.Get("q"), "'0AM-drive-1' in parents") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []driveFile{{ID: "sd-sub", Name: "Backups", MimeType: folderMimeType}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []driveFile{{ID: "sd-file", Name: "video.mp4", MimeType: "video/mp4", Size: "42"}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithBaseURL(srv.URL), WithDriveID("0AM-drive-1"))

	drives, err := client.ListSharedDrives(context.Background())
	if err != nil {
		t.Fatalf("ListSharedDrives() err = %v", err)
	}
	if len(drives) != 2 || drives[0].ID != "0AM-drive-1" || drives[1].Name != "Media Archive" {
		t.Fatalf("unexpected shared drives: %+v", drives)
	}

	rootEntry, err := client.ResolvePath(context.Background(), "root")
	if err != nil || rootEntry.ID != "0AM-drive-1" {
		t.Fatalf("ResolvePath(root) = %+v, err = %v", rootEntry, err)
	}

	subEntry, err := client.ResolvePath(context.Background(), "/Backups")
	if err != nil || subEntry.ID != "sd-sub" {
		t.Fatalf("ResolvePath(/Backups) = %+v, err = %v", subEntry, err)
	}

	items, err := client.ListFolder(context.Background(), "sd-sub")
	if err != nil || len(items) != 1 || items[0].ID != "sd-file" {
		t.Fatalf("ListFolder(sd-sub) = %+v, err = %v", items, err)
	}
}
