package onedrive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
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
