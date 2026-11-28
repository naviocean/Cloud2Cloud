package engine

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/provider"
	"github.com/naviocean/cloud2cloud/internal/store"
)

type memSource struct {
	mu      sync.RWMutex
	folders map[string][]provider.Entry
	data    map[string][]byte
}

func (m *memSource) ResolvePath(_ context.Context, path string) (provider.Entry, error) {
	return provider.Entry{ID: "src-root", Name: path, IsDir: true}, nil
}

func (m *memSource) ListFolder(_ context.Context, folderID string) ([]provider.Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]provider.Entry(nil), m.folders[folderID]...), nil
}

func (m *memSource) ReadRange(_ context.Context, file provider.Entry, offset, length int64) (io.ReadCloser, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.data[file.ID]
	if !ok {
		return nil, provider.ErrNotFound
	}
	end := offset + length
	if end > int64(len(b)) {
		end = int64(len(b))
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), b[offset:end]...))), nil
}

func (m *memSource) ExportFile(_ context.Context, file provider.Entry, _ string) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader([]byte("exported-" + file.Name))), nil
}

type memDest struct {
	mu           sync.Mutex
	folders      map[string]string
	files        map[string][]byte
	existing     map[string]*provider.Entry
	sessions     map[string]*bytes.Buffer
	sessionMeta  map[string]provider.UploadMeta
	failAfter    int
	chunkCount   int
	rateLimitN   int
	quotaOnChunk int
	forceBadMD5  bool
	nextSeq      atomic.Int64
}

func newMemDest() *memDest {
	return &memDest{
		folders:     make(map[string]string),
		files:       make(map[string][]byte),
		existing:    make(map[string]*provider.Entry),
		sessions:    make(map[string]*bytes.Buffer),
		sessionMeta: make(map[string]provider.UploadMeta),
	}
}

func (d *memDest) ResolvePath(_ context.Context, path string) (provider.Entry, error) {
	return provider.Entry{ID: "dst-root", Name: path, IsDir: true}, nil
}

func (d *memDest) ListFolder(_ context.Context, folderID string) ([]provider.Entry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	prefix := folderID + "/"
	var out []provider.Entry
	for k, e := range d.existing {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			out = append(out, *e)
		}
	}
	for k, id := range d.folders {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			name := k[len(prefix):]
			out = append(out, provider.Entry{ID: id, Name: name, ParentID: folderID, IsDir: true})
		}
	}
	return out, nil
}

func (d *memDest) EnsureFolder(_ context.Context, parentID, name string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := parentID + "/" + name
	if id, ok := d.folders[key]; ok {
		return id, nil
	}
	id := fmt.Sprintf("dir-%d", d.nextSeq.Add(1))
	d.folders[key] = id
	return id, nil
}

func (d *memDest) FindFile(_ context.Context, parentID, name string) (*provider.Entry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if e, ok := d.existing[parentID+"/"+name]; ok {
		cp := *e
		return &cp, nil
	}
	return nil, nil
}

func (d *memDest) UploadMultipart(_ context.Context, meta provider.UploadMeta, body io.Reader) (provider.UploadResult, error) {
	b, err := io.ReadAll(body)
	if err != nil {
		return provider.UploadResult{}, err
	}
	sum := md5.Sum(b)
	md5Hex := hex.EncodeToString(sum[:])

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.rateLimitN > 0 {
		d.rateLimitN--
		return provider.UploadResult{}, &provider.RateLimitError{Message: "slow down"}
	}
	d.files[meta.ParentID+"/"+meta.Name] = b
	if d.forceBadMD5 {
		md5Hex = "00000000000000000000000000000000"
	}
	return provider.UploadResult{
		FileID: fmt.Sprintf("file-%d", d.nextSeq.Add(1)),
		Name:   meta.Name,
		Size:   int64(len(b)),
		MD5:    md5Hex,
	}, nil
}

func (d *memDest) InitResumableUpload(_ context.Context, meta provider.UploadMeta) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	uri := fmt.Sprintf("session-%d", d.nextSeq.Add(1))
	d.sessions[uri] = &bytes.Buffer{}
	d.sessionMeta[uri] = meta
	return uri, nil
}

func (d *memDest) UploadChunk(ctx context.Context, uploadURI string, offset, total int64, chunk io.Reader, chunkLen int64) (int64, *provider.UploadResult, error) {
	b, err := io.ReadAll(chunk)
	if err != nil {
		return offset, nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.chunkCount++
	if d.quotaOnChunk > 0 && d.chunkCount >= d.quotaOnChunk {
		return offset, nil, provider.ErrQuotaExceeded
	}
	if d.failAfter > 0 && d.chunkCount > d.failAfter {
		return offset, nil, context.Canceled
	}
	buf, ok := d.sessions[uploadURI]
	if !ok {
		return offset, nil, provider.ErrUploadExpired
	}
	if int64(buf.Len()) != offset {
		return int64(buf.Len()), nil, fmt.Errorf("unexpected offset %d, have %d", offset, buf.Len())
	}
	buf.Write(b)
	next := int64(buf.Len())
	if next < total {
		return next, nil, nil
	}
	meta := d.sessionMeta[uploadURI]
	full := append([]byte(nil), buf.Bytes()...)
	d.files[meta.ParentID+"/"+meta.Name] = full
	sum := md5.Sum(full)
	md5Hex := hex.EncodeToString(sum[:])
	if d.forceBadMD5 {
		md5Hex = "00000000000000000000000000000000"
	}
	return next, &provider.UploadResult{
		FileID: "large-1",
		Name:   meta.Name,
		Size:   int64(len(full)),
		MD5:    md5Hex,
	}, nil
}

func (d *memDest) QueryUploadOffset(_ context.Context, uploadURI string, _ int64) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	buf, ok := d.sessions[uploadURI]
	if !ok {
		return 0, provider.ErrUploadExpired
	}
	return int64(buf.Len()), nil
}

func testEngineConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{
		LargeLaneWorkers: 2,
		SmallLaneWorkers: 3,
		ChunkSize:        512 * 1024,  // 512KB (valid 256KB multiple)
		LargeThreshold:   1024 * 1024, // 1MB
		TokenFilePath:    filepath.Join(t.TempDir(), "tokens.json"),
		DBPath:           filepath.Join(t.TempDir(), "c2c.db"),
		MaxRetries:       3,
	}
}

func TestOrchestratorSyncAndResumeMidFile(t *testing.T) {
	t.Parallel()

	cfg := testEngineConfig(t)
	st, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("store.Open() err = %v", err)
	}
	defer st.Close()

	largeBytes := bytes.Repeat([]byte("A"), 2*1024*1024+123) // > 2MB (5 chunks)
	largeSum := md5.Sum(largeBytes)
	smallBytes := []byte("hello-small-file")

	src := &memSource{
		folders: map[string][]provider.Entry{
			"src-root": {
				{ID: "f-large", Name: "archive.bin", Size: int64(len(largeBytes)), MimeType: "application/octet-stream", MD5: hex.EncodeToString(largeSum[:])},
				{ID: "f-small", Name: "note.txt", Size: int64(len(smallBytes)), MimeType: "text/plain"},
				{ID: "f-gdoc", Name: "Spec", MimeType: "application/vnd.google-apps.document", IsGoogleDoc: true},
				{ID: "f-dup", Name: "existing.txt", Size: 5, MimeType: "text/plain"},
			},
		},
		data: map[string][]byte{
			"f-large": largeBytes,
			"f-small": smallBytes,
		},
	}

	dst := newMemDest()
	dst.existing["dst-root/existing.txt"] = &provider.Entry{ID: "ex-1", Name: "existing.txt", Size: 5}

	orch := NewOrchestrator(cfg, st, src, dst)
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan Event, 32)
	go func() {
		var largeChunks int
		for ev := range events {
			if ev.Kind == EventProgress && ev.IsLarge {
				largeChunks++
				if largeChunks == 2 {
					cancel()
					return
				}
			}
		}
	}()

	jobID, err := orch.StartSync(ctx, "od", "onedrive", "/root", "gd", "gdrive", "/backup", events)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on first run, got %v", err)
	}

	pending, err := st.ListPendingOrRunningFiles(context.Background(), jobID)
	if err != nil || len(pending) == 0 {
		t.Fatalf("expected pending files after interrupt, got %+v err=%v", pending, err)
	}

	if err := orch.ResumeJob(context.Background(), jobID, nil); err != nil {
		t.Fatalf("ResumeJob() err = %v", err)
	}

	if got := dst.files["dst-root/archive.bin"]; !bytes.Equal(got, largeBytes) {
		t.Fatalf("archive.bin mismatch: got len=%d want len=%d", len(got), len(largeBytes))
	}
	if got := dst.files["dst-root/note.txt"]; !bytes.Equal(got, smallBytes) {
		t.Fatalf("note.txt mismatch: got %q want %q", got, smallBytes)
	}
	counts, err := st.GetJobFileCounts(context.Background(), jobID)
	if err != nil {
		t.Fatalf("GetJobFileCounts() err = %v", err)
	}
	if counts.Done != 2 || counts.Skipped != 2 || counts.Failed != 0 {
		t.Fatalf("unexpected counts after resume: %+v", counts)
	}
}

func TestEngineMD5MismatchRateLimitAndQuotaPause(t *testing.T) {
	t.Parallel()

	t.Run("rate limit backoff succeeds", func(t *testing.T) {
		t.Parallel()
		cfg := testEngineConfig(t)
		st, err := store.Open(context.Background(), cfg.DBPath)
		if err != nil {
			t.Fatalf("store.Open() err = %v", err)
		}
		defer st.Close()

		src := &memSource{
			folders: map[string][]provider.Entry{"src-root": {{ID: "s1", Name: "a.txt", Size: 5, MimeType: "text/plain"}}},
			data:    map[string][]byte{"s1": []byte("hello")},
		}
		dst := newMemDest()
		dst.rateLimitN = 1

		orch := NewOrchestrator(cfg, st, src, dst)
		jobID, err := orch.StartSync(context.Background(), "od", "onedrive", "/", "gd", "gdrive", "/", nil)
		if err != nil {
			t.Fatalf("StartSync() err = %v", err)
		}
		job, _ := st.GetJob(context.Background(), jobID)
		if job.Status != store.JobStatusCompleted {
			t.Fatalf("job status = %q, want completed", job.Status)
		}
	})

	t.Run("md5 mismatch fails file", func(t *testing.T) {
		t.Parallel()
		cfg := testEngineConfig(t)
		st, err := store.Open(context.Background(), cfg.DBPath)
		if err != nil {
			t.Fatalf("store.Open() err = %v", err)
		}
		defer st.Close()

		src := &memSource{
			folders: map[string][]provider.Entry{"src-root": {{ID: "s1", Name: "a.txt", Size: 5, MimeType: "text/plain"}}},
			data:    map[string][]byte{"s1": []byte("hello")},
		}
		dst := newMemDest()
		dst.forceBadMD5 = true

		orch := NewOrchestrator(cfg, st, src, dst)
		jobID, err := orch.StartSync(context.Background(), "od", "onedrive", "/", "gd", "gdrive", "/", nil)
		if err == nil {
			t.Fatalf("expected MD5 mismatch error, got nil")
		}
		counts, _ := st.GetJobFileCounts(context.Background(), jobID)
		if counts.Failed != 1 {
			t.Fatalf("expected 1 failed file, got %+v", counts)
		}
	})

	t.Run("daily quota pauses job cleanly", func(t *testing.T) {
		t.Parallel()
		cfg := testEngineConfig(t)
		st, err := store.Open(context.Background(), cfg.DBPath)
		if err != nil {
			t.Fatalf("store.Open() err = %v", err)
		}
		defer st.Close()

		data := bytes.Repeat([]byte("Q"), 2*1024*1024)
		src := &memSource{
			folders: map[string][]provider.Entry{"src-root": {{ID: "q1", Name: "q.bin", Size: int64(len(data)), MimeType: "application/octet-stream"}}},
			data:    map[string][]byte{"q1": data},
		}
		dst := newMemDest()
		dst.quotaOnChunk = 2

		orch := NewOrchestrator(cfg, st, src, dst)
		jobID, err := orch.StartSync(context.Background(), "od", "onedrive", "/", "gd", "gdrive", "/", nil)
		if !errors.Is(err, provider.ErrQuotaExceeded) {
			t.Fatalf("expected ErrQuotaExceeded, got %v", err)
		}
		job, _ := st.GetJob(context.Background(), jobID)
		if job.Status != store.JobStatusPausedQuota {
			t.Fatalf("job status = %q, want paused_quota", job.Status)
		}
	})

	t.Run("modified local source file is skipped without failing job", func(t *testing.T) {
		t.Parallel()
		cfg := testEngineConfig(t)
		st, err := store.Open(context.Background(), cfg.DBPath)
		if err != nil {
			t.Fatalf("store.Open() err = %v", err)
		}
		defer st.Close()

		src := &modifiedSource{
			memSource: &memSource{
				folders: map[string][]provider.Entry{
					"src-root": {
						{ID: "mod-1", Name: "growing.log", Size: 10, MimeType: "text/plain"},
						{ID: "ok-1", Name: "ok.txt", Size: 2, MimeType: "text/plain"},
					},
				},
				data: map[string][]byte{"ok-1": []byte("ok")},
			},
			modifiedID: "mod-1",
		}
		dst := newMemDest()
		orch := NewOrchestrator(cfg, st, src, dst)
		jobID, err := orch.StartSync(context.Background(), "local", "local", "/tmp/src", "gd", "gdrive", "/", nil)
		if err != nil {
			t.Fatalf("StartSync() err = %v, want nil", err)
		}
		counts, _ := st.GetJobFileCounts(context.Background(), jobID)
		if counts.Done != 1 || counts.Skipped != 1 || counts.Failed != 0 {
			t.Fatalf("unexpected counts: %+v", counts)
		}
	})
}

type modifiedSource struct {
	*memSource
	modifiedID string
}

func (m *modifiedSource) ReadRange(ctx context.Context, file provider.Entry, offset, length int64) (io.ReadCloser, error) {
	if file.ID == m.modifiedID {
		return nil, provider.ErrSourceModified
	}
	return m.memSource.ReadRange(ctx, file, offset, length)
}

func TestParallelDiscoveryUsesListFolderNotFindFile(t *testing.T) {
	t.Parallel()

	cfg := testEngineConfig(t)
	st, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("store.Open() err = %v", err)
	}
	defer st.Close()

	src := &memSource{
		folders: map[string][]provider.Entry{
			"src-root": {
				{ID: "d1", Name: "sub1", IsDir: true},
				{ID: "d2", Name: "sub2", IsDir: true},
				{ID: "f1", Name: "root-dup.txt", Size: 3, MimeType: "text/plain"},
			},
			"d1": {
				{ID: "f2", Name: "a.txt", Size: 2, MimeType: "text/plain"},
				{ID: "f3", Name: "b.txt", Size: 2, MimeType: "text/plain"},
			},
			"d2": {
				{ID: "f4", Name: "c.txt", Size: 2, MimeType: "text/plain"},
			},
		},
		data: map[string][]byte{
			"f2": []byte("aa"),
			"f3": []byte("bb"),
			"f4": []byte("cc"),
		},
	}

	dst := &noFindFileDest{memDest: newMemDest()}
	dst.existing["dst-root/root-dup.txt"] = &provider.Entry{ID: "ex-dup", Name: "root-dup.txt", Size: 3}

	orch := NewOrchestrator(cfg, st, src, dst)
	jobID, err := orch.StartSync(context.Background(), "od", "onedrive", "/", "gd", "gdrive", "/", nil)
	if err != nil {
		t.Fatalf("StartSync() err = %v", err)
	}
	if dst.findCalls.Load() != 0 {
		t.Fatalf("expected 0 FindFile calls during folder discovery, got %d", dst.findCalls.Load())
	}
	counts, _ := st.GetJobFileCounts(context.Background(), jobID)
	if counts.Done != 3 || counts.Skipped != 1 || counts.Failed != 0 {
		t.Fatalf("unexpected counts: %+v", counts)
	}
}

type noFindFileDest struct {
	*memDest
	findCalls atomic.Int64
}

func (d *noFindFileDest) FindFile(ctx context.Context, parentID, name string) (*provider.Entry, error) {
	d.findCalls.Add(1)
	return d.memDest.FindFile(ctx, parentID, name)
}

func TestAIMDLimiterAndPrefetchStreaming(t *testing.T) {
	t.Parallel()

	lim := NewAIMDLimiter(4)
	if lim.Limit() != 4 {
		t.Fatalf("initial limit = %d, want 4", lim.Limit())
	}
	lim.OnRateLimit(10 * time.Millisecond)
	if lim.Limit() != 2 {
		t.Fatalf("expected halved limit 2 after 429, got %d", lim.Limit())
	}
	for i := 0; i < 4; i++ {
		lim.OnSuccess()
	}
	if lim.Limit() != 3 {
		t.Fatalf("expected AIMD recovery to 3, got %d", lim.Limit())
	}

	cfg := testEngineConfig(t)
	cfg.PrefetchChunks = true
	st, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	largeBytes := bytes.Repeat([]byte("P"), 2*1024*1024+777)
	sum := md5.Sum(largeBytes)
	src := &memSource{
		folders: map[string][]provider.Entry{
			"src-root": {{ID: "p1", Name: "prefetch.bin", Size: int64(len(largeBytes)), MimeType: "application/octet-stream", MD5: hex.EncodeToString(sum[:])}},
		},
		data: map[string][]byte{"p1": largeBytes},
	}
	dst := newMemDest()
	orch := NewOrchestrator(cfg, st, src, dst)
	jobID, err := orch.StartSync(context.Background(), "od", "onedrive", "/", "gd", "gdrive", "/", nil)
	if err != nil {
		t.Fatalf("StartSync with prefetch err = %v", err)
	}
	counts, _ := st.GetJobFileCounts(context.Background(), jobID)
	if counts.Done != 1 || counts.Failed != 0 {
		t.Fatalf("unexpected counts: %+v", counts)
	}
	if !bytes.Equal(dst.files["dst-root/prefetch.bin"], largeBytes) {
		t.Fatalf("uploaded bytes mismatch with prefetch enabled")
	}
}
