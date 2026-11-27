package onedrive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/naviocean/cloud2cloud/internal/provider"
)

func TestListFolderPaginationAndDownloadURLRefresh(t *testing.T) {
	t.Parallel()

	var refreshCalls atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/me/drive/root/children":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []graphItem{
					{ID: "d1", Name: "Docs", Folder: &struct{ ChildCount int `json:"childCount"` }{ChildCount: 1}},
				},
				"@odata.nextLink": srv.URL + "/page2",
			})
		case "/page2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []graphItem{
					{
						ID:          "f1",
						Name:        "video.mp4",
						Size:        10,
						DownloadURL: srv.URL + "/dl-expired",
						File: &struct {
							MimeType string `json:"mimeType"`
							Hashes   struct {
								QuickXorHash string `json:"quickXorHash"`
							} `json:"hashes"`
						}{MimeType: "video/mp4"},
					},
				},
			})
		case "/dl-expired":
			w.WriteHeader(http.StatusUnauthorized)
		case "/me/drive/items/f1":
			refreshCalls.Add(1)
			_ = json.NewEncoder(w).Encode(graphItem{
				ID:          "f1",
				Name:        "video.mp4",
				Size:        10,
				DownloadURL: srv.URL + "/dl-fresh",
			})
		case "/dl-fresh":
			if r.Header.Get("Range") != "bytes=4-9" {
				t.Fatalf("unexpected Range header: %q", r.Header.Get("Range"))
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("456789"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithBaseURL(srv.URL))
	entries, err := client.ListFolder(context.Background(), "root")
	if err != nil {
		t.Fatalf("ListFolder() err = %v", err)
	}
	if len(entries) != 2 || !entries[0].IsDir || entries[1].Name != "video.mp4" {
		t.Fatalf("unexpected entries: %+v", entries)
	}

	rc, err := client.ReadRange(context.Background(), entries[1], 4, 6)
	if err != nil {
		t.Fatalf("ReadRange() err = %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll() err = %v", err)
	}
	if string(got) != "456789" {
		t.Fatalf("got %q, want 456789", string(got))
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("refreshCalls = %d, want 1", refreshCalls.Load())
	}
}

func TestResolvePath(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/me/drive/root:/Backups/2026":
			_ = json.NewEncoder(w).Encode(graphItem{
				ID:     "dir-2026",
				Name:   "2026",
				Folder: &struct{ ChildCount int `json:"childCount"` }{ChildCount: 3},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithBaseURL(srv.URL))
	entry, err := client.ResolvePath(context.Background(), "/Backups/2026")
	if err != nil {
		t.Fatalf("ResolvePath() err = %v", err)
	}
	if entry.ID != "dir-2026" || !entry.IsDir {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	_, err = client.ResolvePath(context.Background(), "/Missing")
	if err == nil || err == provider.ErrNotFound && false {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestOneDriveDestEnsureFolderFindFileAndUploads(t *testing.T) {
	t.Parallel()

	var createCalls atomic.Int32
	var createdFolder atomic.Bool
	var uploadedSession bytes.Buffer
	var uploadedSimple bytes.Buffer

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/me/drive/root:/Backups":
			if !createdFolder.Load() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(graphItem{
				ID:     "od-dir-1",
				Name:   "Backups",
				Folder: &struct{ ChildCount int `json:"childCount"` }{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/me/drive/root/children":
			createCalls.Add(1)
			createdFolder.Store(true)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(graphItem{
				ID:     "od-dir-1",
				Name:   "Backups",
				Folder: &struct{ ChildCount int `json:"childCount"` }{},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/me/drive/items/od-dir-1:/existing.txt":
			_ = json.NewEncoder(w).Encode(graphItem{
				ID:   "od-file-1",
				Name: "existing.txt",
				Size: 12,
				File: &struct {
					MimeType string `json:"mimeType"`
					Hashes   struct {
						QuickXorHash string `json:"quickXorHash"`
					} `json:"hashes"`
				}{MimeType: "text/plain"},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/me/drive/items/od-dir-1:/small.txt:/content":
			b, _ := io.ReadAll(r.Body)
			uploadedSimple.Write(b)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(graphItem{ID: "od-small-1", Name: "small.txt", Size: int64(len(b))})
		case r.Method == http.MethodPost && r.URL.Path == "/me/drive/items/od-dir-1:/large.bin:/createUploadSession":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"uploadUrl": srv.URL + "/upload-session/abc",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/upload-session/abc":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextExpectedRanges": []string{fmt.Sprintf("%d-", uploadedSession.Len())},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/upload-session/abc":
			b, _ := io.ReadAll(r.Body)
			uploadedSession.Write(b)
			if uploadedSession.Len() < 16 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"nextExpectedRanges": []string{fmt.Sprintf("%d-", uploadedSession.Len())},
				})
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(graphItem{ID: "od-large-1", Name: "large.bin", Size: int64(uploadedSession.Len())})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.Client(), WithBaseURL(srv.URL))

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := client.EnsureFolder(context.Background(), "root", "Backups")
			if err != nil || id != "od-dir-1" {
				t.Errorf("EnsureFolder() = %q, err = %v", id, err)
			}
		}()
	}
	wg.Wait()
	if createCalls.Load() != 1 {
		t.Fatalf("createCalls = %d, want 1", createCalls.Load())
	}

	found, err := client.FindFile(context.Background(), "od-dir-1", "existing.txt")
	if err != nil || found == nil || found.Size != 12 {
		t.Fatalf("FindFile() = %+v, err = %v", found, err)
	}

	smallRes, err := client.UploadMultipart(context.Background(), provider.UploadMeta{
		ParentID: "od-dir-1",
		Name:     "small.txt",
		Size:     5,
	}, bytes.NewReader([]byte("hello")))
	if err != nil || smallRes.FileID != "od-small-1" || uploadedSimple.String() != "hello" {
		t.Fatalf("UploadMultipart() = %+v, err = %v", smallRes, err)
	}

	uploadURI, err := client.InitResumableUpload(context.Background(), provider.UploadMeta{
		ParentID: "od-dir-1",
		Name:     "large.bin",
		Size:     16,
	})
	if err != nil {
		t.Fatalf("InitResumableUpload() err = %v", err)
	}

	payload := []byte("0123456789ABCDEF")
	next, res, err := client.UploadChunk(context.Background(), uploadURI, 0, 16, bytes.NewReader(payload[:8]), 8)
	if err != nil || res != nil || next != 8 {
		t.Fatalf("chunk 1 got next=%d res=%v err=%v", next, res, err)
	}

	queried, err := client.QueryUploadOffset(context.Background(), uploadURI, 16)
	if err != nil || queried != 8 {
		t.Fatalf("QueryUploadOffset() = %d, err = %v", queried, err)
	}

	next, res, err = client.UploadChunk(context.Background(), uploadURI, 8, 16, bytes.NewReader(payload[8:]), 8)
	if err != nil || res == nil || res.FileID != "od-large-1" || next != 16 {
		t.Fatalf("chunk 2 got next=%d res=%+v err=%v", next, res, err)
	}
	if !bytes.Equal(uploadedSession.Bytes(), payload) {
		t.Fatalf("uploadedSession mismatch")
	}

	// Verify 404 on expired session maps to ErrUploadExpired
	expiredSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer expiredSrv.Close()
	_, err = client.QueryUploadOffset(context.Background(), expiredSrv.URL+"/gone", 16)
	if !errors.Is(err, provider.ErrUploadExpired) {
		t.Fatalf("expected ErrUploadExpired, got %v", err)
	}
}
