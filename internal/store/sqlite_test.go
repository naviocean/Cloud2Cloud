package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
	return st
}

func TestStoreWALAndJobLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := openTestStore(t)

	mode, err := st.JournalMode(ctx)
	if err != nil {
		t.Fatalf("JournalMode() error = %v", err)
	}
	if mode != "wal" {
		t.Fatalf("JournalMode() = %q, want %q", mode, "wal")
	}

	job := Job{
		ID:          "job-1",
		SrcProfile:  "od-personal",
		SrcProvider: "onedrive",
		SrcRootID:   "root",
		DstProfile:  "gd-work",
		DstProvider: "gdrive",
		DstRootID:   "dest-root",
		Status:      JobStatusScanning,
		ExportGDocs: true,
	}
	if err := st.CreateJob(ctx, job); err != nil {
		t.Fatalf("CreateJob() error = %v", err)
	}

	got, err := st.GetJob(ctx, "job-1")
	if err != nil {
		t.Fatalf("GetJob() error = %v", err)
	}
	if !got.ExportGDocs || got.SrcProvider != "onedrive" {
		t.Fatalf("unexpected job fields: %+v", got)
	}

	if err := st.UpdateJobTotals(ctx, "job-1", 2, 1024); err != nil {
		t.Fatalf("UpdateJobTotals() error = %v", err)
	}
	if err := st.UpdateJobStatus(ctx, "job-1", JobStatusRunning); err != nil {
		t.Fatalf("UpdateJobStatus() error = %v", err)
	}
	if err := st.IncrementJobDone(ctx, "job-1", 1, 512); err != nil {
		t.Fatalf("IncrementJobDone() error = %v", err)
	}

	jobs, err := st.ListJobs(ctx)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ListJobs() len=%d err=%v", len(jobs), err)
	}
	if jobs[0].DoneFiles != 1 || jobs[0].DoneBytes != 512 || jobs[0].Status != JobStatusRunning {
		t.Fatalf("unexpected updated job: %+v", jobs[0])
	}

	_, err = st.GetJob(ctx, "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetJob(missing) err = %v, want ErrNotFound", err)
	}
}

func TestStoreFoldersAndFilesCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateJob(ctx, Job{
		ID:          "job-2",
		SrcProfile:  "s",
		SrcProvider: "gdrive",
		SrcRootID:   "r1",
		DstProfile:  "d",
		DstProvider: "gdrive",
		DstRootID:   "r2",
		Status:      JobStatusRunning,
	}); err != nil {
		t.Fatalf("CreateJob() error = %v", err)
	}

	err := st.UpsertFolder(ctx, Folder{
		JobID:        "job-2",
		SourceID:     "sf-1",
		SourceParent: "r1",
		DestID:       "df-1",
		DestParent:   "r2",
		Name:         "Videos",
	})
	if err != nil {
		t.Fatalf("UpsertFolder() error = %v", err)
	}
	folder, err := st.GetFolderBySourceID(ctx, "job-2", "sf-1")
	if err != nil || folder.DestID != "df-1" {
		t.Fatalf("GetFolderBySourceID() folder=%+v err=%v", folder, err)
	}

	files := []FileRecord{
		{
			JobID:        "job-2",
			SourceID:     "f1",
			DestParentID: "df-1",
			Name:         "movie.mkv",
			MimeType:     "video/x-matroska",
			Size:         32 * 1024 * 1024,
			Status:       FileStatusPending,
		},
		{
			JobID:        "job-2",
			SourceID:     "f2",
			DestParentID: "df-1",
			Name:         "notes.txt",
			MimeType:     "text/plain",
			Size:         1024,
			Status:       FileStatusPending,
		},
		{
			JobID:        "job-2",
			SourceID:     "f3",
			DestParentID: "df-1",
			Name:         "doc.gdoc",
			MimeType:     "application/vnd.google-apps.document",
			Size:         0,
			Status:       FileStatusPending,
		},
	}
	for _, f := range files {
		if err := st.UpsertFile(ctx, f); err != nil {
			t.Fatalf("UpsertFile(%s) error = %v", f.SourceID, err)
		}
	}

	if err := st.MarkFileRunning(ctx, "job-2", "f1"); err != nil {
		t.Fatalf("MarkFileRunning() error = %v", err)
	}
	if err := st.UpdateFileProgress(ctx, "job-2", "f1", "https://upload.example/u1", 8*1024*1024); err != nil {
		t.Fatalf("UpdateFileProgress() error = %v", err)
	}
	if err := st.MarkFileDone(ctx, "job-2", "f2", "abc123"); err != nil {
		t.Fatalf("MarkFileDone() error = %v", err)
	}
	if err := st.MarkFileSkipped(ctx, "job-2", "f3", "google workspace doc"); err != nil {
		t.Fatalf("MarkFileSkipped() error = %v", err)
	}

	if err := st.ResetRunningToPending(ctx, "job-2"); err != nil {
		t.Fatalf("ResetRunningToPending() error = %v", err)
	}
	pending, err := st.ListPendingOrRunningFiles(ctx, "job-2")
	if err != nil {
		t.Fatalf("ListPendingOrRunningFiles() error = %v", err)
	}
	if len(pending) != 1 || pending[0].SourceID != "f1" || pending[0].UploadedBytes != 8*1024*1024 || pending[0].UploadURI != "https://upload.example/u1" {
		t.Fatalf("unexpected pending list after reset: %+v", pending)
	}

	counts, err := st.GetJobFileCounts(ctx, "job-2")
	if err != nil {
		t.Fatalf("GetJobFileCounts() error = %v", err)
	}
	if counts.Pending != 1 || counts.Done != 1 || counts.Skipped != 1 || counts.Failed != 0 {
		t.Fatalf("unexpected counts: %+v", counts)
	}
}
