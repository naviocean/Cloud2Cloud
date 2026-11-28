package ui

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/naviocean/cloud2cloud/internal/auth"
	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/engine"
	"github.com/naviocean/cloud2cloud/internal/store"
	"golang.org/x/oauth2"
)

func TestParseRemoteRef(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		input       string
		wantProfile string
		wantPath    string
		wantErr     bool
	}{
		{name: "standard path", input: "od:/Backups/2026", wantProfile: "od", wantPath: "/Backups/2026"},
		{name: "empty path defaults to root", input: "gd:", wantProfile: "gd", wantPath: "root"},
		{name: "missing colon", input: "od/Backups", wantErr: true},
		{name: "empty profile", input: ":/Backups", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prof, p, err := ParseRemoteRef(tc.input)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if prof != tc.wantProfile || p != tc.wantPath {
				t.Fatalf("got (%q, %q), want (%q, %q)", prof, p, tc.wantProfile, tc.wantPath)
			}
		})
	}
}

func TestDashboardModelAndPlainLogger(t *testing.T) {
	t.Parallel()

	events := make(chan engine.Event, 4)
	events <- engine.Event{Kind: engine.EventDiscovered, JobID: "job-1", Status: "running", TotalFiles: 2, TotalBytes: 2048}
	events <- engine.Event{Kind: engine.EventProgress, JobID: "job-1", FileName: "movie.mkv", IsLarge: true, BytesDelta: 1024, DoneBytes: 1024, TotalBytes: 2048}
	events <- engine.Event{Kind: engine.EventFinished, JobID: "job-1", Status: "completed", DoneFiles: 2, TotalFiles: 2, DoneBytes: 2048, TotalBytes: 2048, Message: "Migration completed"}
	close(events)

	var out bytes.Buffer
	RunPlainLogger(events, &out)
	text := out.String()
	if !strings.Contains(text, "movie.mkv") || !strings.Contains(text, "Migration completed") {
		t.Fatalf("unexpected plain logger output: %s", text)
	}

	m := NewDashboardModel(nil, nil)
	updated, _ := m.Update(eventMsg(engine.Event{
		Kind:       engine.EventProgress,
		JobID:      "job-9",
		Status:     "running",
		FileName:   "backup.tar",
		IsLarge:    true,
		TotalFiles: 1,
		TotalBytes: 1024,
		DoneBytes:  512,
	}))
	view := updated.(DashboardModel).View()
	if !strings.Contains(view, "job-9") || !strings.Contains(view, "[LARGE] backup.tar") {
		t.Fatalf("unexpected dashboard view:\n%s", view)
	}
}

func TestCLIStatusAndAuthListEmpty(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cfg := config.Config{
		LargeLaneWorkers: 2,
		SmallLaneWorkers: 4,
		ChunkSize:        8 * 1024 * 1024,
		LargeThreshold:   16 * 1024 * 1024,
		TokenFilePath:    filepath.Join(dir, "tokens.json"),
		DBPath:           filepath.Join(dir, "c2c.db"),
		MaxRetries:       5,
	}

	// Seed a job in SQLite so status outputs real data.
	st, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("store.Open() err = %v", err)
	}
	if err := st.CreateJob(context.Background(), store.Job{
		ID:          "job-abc",
		SrcProfile:  "od",
		SrcProvider: "onedrive",
		SrcRootID:   "root",
		DstProfile:  "gd",
		DstProvider: "gdrive",
		DstRootID:   "root",
		Status:      store.JobStatusPausedQuota,
		TotalFiles:  10,
		DoneFiles:   4,
		TotalBytes:  4096,
		DoneBytes:   2048,
	}); err != nil {
		t.Fatalf("CreateJob() err = %v", err)
	}
	_ = st.Close()

	var out bytes.Buffer
	cmd := NewRootCmd(&cfg)
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"status", "job-abc"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("status Execute() err = %v", err)
	}
	if !strings.Contains(out.String(), "paused_quota") || !strings.Contains(out.String(), "job-abc") {
		t.Fatalf("unexpected status output: %s", out.String())
	}

	out.Reset()
	cmd2 := NewRootCmd(&cfg)
	cmd2.SetOut(&out)
	cmd2.SetArgs([]string{"auth", "list"})
	if err := cmd2.Execute(); err != nil {
		t.Fatalf("auth list Execute() err = %v", err)
	}
	if !strings.Contains(out.String(), "No profiles configured") {
		t.Fatalf("unexpected auth list output: %s", out.String())
	}
}

func TestSharedDriveCLIFlagsAndDrivesCommand(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cfg := config.Config{
		LargeLaneWorkers: 2,
		SmallLaneWorkers: 4,
		ChunkSize:        8 * 1024 * 1024,
		LargeThreshold:   16 * 1024 * 1024,
		TokenFilePath:    filepath.Join(dir, "tokens.json"),
		DBPath:           filepath.Join(dir, "c2c.db"),
		MaxRetries:       5,
	}

	root := NewRootCmd(&cfg)
	syncCmd, _, err := root.Find([]string{"sync"})
	if err != nil {
		t.Fatalf("Find(sync) err = %v", err)
	}
	if syncCmd.Flags().Lookup("src-drive-id") == nil || syncCmd.Flags().Lookup("dst-drive-id") == nil {
		t.Fatalf("expected --src-drive-id and --dst-drive-id flags on sync command")
	}

	drivesCmd, _, err := root.Find([]string{"drives"})
	if err != nil || drivesCmd.Name() != "drives" {
		t.Fatalf("Find(drives) err = %v", err)
	}

	// Verify bidirectional provider construction (GDrive -> OneDrive) and 320KiB alignment check.
	ts, err := auth.NewTokenStore(cfg.TokenFilePath)
	if err != nil {
		t.Fatalf("NewTokenStore() err = %v", err)
	}
	gdProf := auth.Profile{Name: "gd", Provider: auth.ProviderGDrive, ClientID: "c1", Token: &oauth2.Token{AccessToken: "t1"}}
	odProf := auth.Profile{Name: "od", Provider: auth.ProviderOneDrive, ClientID: "c2", Token: &oauth2.Token{AccessToken: "t2"}}
	if err := ts.Put(gdProf); err != nil {
		t.Fatalf("Put(gd) err = %v", err)
	}
	if err := ts.Put(odProf); err != nil {
		t.Fatalf("Put(od) err = %v", err)
	}
	src, dst, err := buildProviders(context.Background(), ts, gdProf, odProf, "", "")
	if err != nil || src == nil || dst == nil {
		t.Fatalf("buildProviders(gdrive -> onedrive) failed: src=%v dst=%v err=%v", src, dst, err)
	}
	odProf2 := auth.Profile{Name: "od2", Provider: auth.ProviderOneDrive, ClientID: "c3", Token: &oauth2.Token{AccessToken: "t3"}}
	if err := ts.Put(odProf2); err != nil {
		t.Fatalf("Put(od2) err = %v", err)
	}
	src2, dst2, err := buildProviders(context.Background(), ts, odProf, odProf2, "", "")
	if err != nil || src2 == nil || dst2 == nil {
		t.Fatalf("buildProviders(onedrive -> onedrive) failed: src=%v dst=%v err=%v", src2, dst2, err)
	}
	if err := validateProviderChunkAlignment(config.Config{ChunkSize: config.DefaultChunkSize}, auth.ProviderOneDrive); err != nil {
		t.Fatalf("DefaultChunkSize should align with OneDrive 320KiB: %v", err)
	}
	if err := validateProviderChunkAlignment(config.Config{ChunkSize: 8 * 1024 * 1024}, auth.ProviderOneDrive); err == nil {
		t.Fatalf("expected error for 8MiB chunk size with OneDrive destination")
	}
}

func TestDashboardScanningAndWorkers(t *testing.T) {
	t.Parallel()

	m := NewDashboardModel(nil, nil)
	updated, _ := m.Update(eventMsg(engine.Event{
		Kind:        engine.EventScanning,
		JobID:       "job-scan",
		Status:      "scanning",
		SrcLabel:    "od-main:/xxx",
		DstLabel:    "gd-toefl:/xxx",
		ScanFolders: 12,
		ScanPhase:   "checking",
		FileName:    "lesson1.mp4",
		TotalFiles:  145,
		TotalBytes:  4 * 1024 * 1024 * 1024,
		Message:     "/xxx/module-1",
	}))
	scanView := updated.(DashboardModel).View()
	if !strings.Contains(scanView, "12 folders") || !strings.Contains(scanView, "checking") || !strings.Contains(scanView, "lesson1.mp4") {
		t.Fatalf("expected live scanning details in view:\n%s", scanView)
	}

	updated, _ = updated.(DashboardModel).Update(eventMsg(engine.Event{
		Kind:        engine.EventProgress,
		JobID:       "job-scan",
		Status:      "running",
		WorkerID:    "L1",
		WorkerState: "transferring",
		FileName:    "video.mkv",
		IsLarge:     true,
		BytesDelta:  512 * 1024 * 1024,
		FileBytes:   512 * 1024 * 1024,
		FileSize:    1024 * 1024 * 1024,
		DoneFiles:   3,
		TotalFiles:  145,
		DoneBytes:   512 * 1024 * 1024,
		TotalBytes:  4 * 1024 * 1024 * 1024,
	}))
	runView := updated.(DashboardModel).View()
	if !strings.Contains(runView, "[L1] video.mkv") || !strings.Contains(runView, "3/145") || !strings.Contains(runView, "Recent Activity") {
		t.Fatalf("expected worker slot and activity log in view:\n%s", runView)
	}
}
