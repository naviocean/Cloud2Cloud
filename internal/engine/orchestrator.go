package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/provider"
	"github.com/naviocean/cloud2cloud/internal/store"
)

// EventKind identifies lifecycle updates emitted for CLI/TUI reporting.
type EventKind string

const (
	EventScanning   EventKind = "scanning"
	EventDiscovered EventKind = "discovered"
	EventProgress   EventKind = "progress"
	EventFinished   EventKind = "finished"
)

// Event carries live migration metrics without blocking worker execution.
type Event struct {
	Kind         EventKind
	JobID        string
	Status       string
	SrcLabel     string
	DstLabel     string
	WorkerID     string
	WorkerState  string
	FileName     string
	IsLarge      bool
	BytesDelta   int64
	FileBytes    int64
	FileSize     int64
	TotalFiles   int64
	DoneFiles    int64
	SkippedFiles int64
	FailedFiles  int64
	TotalBytes   int64
	DoneBytes    int64
	ScanFolders  int64
	ScanPhase    string
	Message      string
}

// Orchestrator coordinates folder discovery, collision checks, worker execution, and resume.
type Orchestrator struct {
	cfg        config.Config
	st         *store.Store
	src        provider.Source
	dst        provider.Dest
	srcDriveID string
	dstDriveID string
}

// NewOrchestrator creates a migration orchestrator.
func NewOrchestrator(cfg config.Config, st *store.Store, src provider.Source, dst provider.Dest) *Orchestrator {
	return &Orchestrator{
		cfg: cfg,
		st:  st,
		src: src,
		dst: dst,
	}
}

// SetDriveIDs records optional Google Shared Drive IDs for job persistence and resume.
func (o *Orchestrator) SetDriveIDs(srcDriveID, dstDriveID string) {
	o.srcDriveID = srcDriveID
	o.dstDriveID = dstDriveID
}

// StartSync discovers the source tree, persists checkpoints, and streams files to dst.
func (o *Orchestrator) StartSync(
	ctx context.Context,
	srcProfile, srcProvider, srcPath string,
	dstProfile, dstProvider, dstPath string,
	events chan<- Event,
) (string, error) {
	srcRoot, err := o.src.ResolvePath(ctx, srcPath)
	if err != nil {
		return "", fmt.Errorf("resolve source path %q: %w", srcPath, err)
	}
	dstRoot, err := o.resolveOrCreateDestRoot(ctx, dstPath)
	if err != nil {
		return "", fmt.Errorf("resolve destination path %q: %w", dstPath, err)
	}

	jobID, err := newJobID()
	if err != nil {
		return "", fmt.Errorf("generate job id: %w", err)
	}

	job := store.Job{
		ID:          jobID,
		SrcProfile:  srcProfile,
		SrcProvider: srcProvider,
		SrcRootID:   srcRoot.ID,
		SrcDriveID:  o.srcDriveID,
		DstProfile:  dstProfile,
		DstProvider: dstProvider,
		DstRootID:   dstRoot.ID,
		DstDriveID:  o.dstDriveID,
		Status:      store.JobStatusScanning,
		ExportGDocs: o.cfg.ExportGDocs,
		Overwrite:   o.cfg.Overwrite,
	}
	if err := o.st.CreateJob(ctx, job); err != nil {
		return "", err
	}

	srcLabel := srcProfile + ":" + srcPath
	dstLabel := dstProfile + ":" + dstPath
	emitEvent(events, Event{
		Kind:     EventScanning,
		JobID:    jobID,
		Status:   store.JobStatusScanning,
		SrcLabel: srcLabel,
		DstLabel: dstLabel,
		ScanPhase: "listing",
		Message:  srcPath,
	})

	totalFiles, totalBytes, skippedFiles, err := o.discoverTree(ctx, jobID, srcRoot, dstRoot, srcPath, events)
	if err != nil {
		_ = o.st.UpdateJobStatus(context.Background(), jobID, store.JobStatusFailed)
		return jobID, fmt.Errorf("discover source tree: %w", err)
	}
	if err := o.st.UpdateJobTotals(ctx, jobID, totalFiles, totalBytes); err != nil {
		return jobID, err
	}
	job.TotalFiles = totalFiles
	job.TotalBytes = totalBytes

	emitEvent(events, Event{
		Kind:         EventDiscovered,
		JobID:        jobID,
		Status:       store.JobStatusRunning,
		SrcLabel:     srcLabel,
		DstLabel:     dstLabel,
		TotalFiles:   totalFiles,
		SkippedFiles: skippedFiles,
		TotalBytes:   totalBytes,
	})

	return jobID, o.runJob(ctx, job, events)
}

// ResumeJob resumes an interrupted or quota-paused job from its SQLite checkpoint.
func (o *Orchestrator) ResumeJob(ctx context.Context, jobID string, events chan<- Event) error {
	job, err := o.st.GetJob(ctx, jobID)
	if err != nil {
		return err
	}
	if job.Status == store.JobStatusCompleted {
		emitEvent(events, Event{
			Kind:       EventFinished,
			JobID:      jobID,
			Status:     job.Status,
			TotalFiles: job.TotalFiles,
			DoneFiles:  job.DoneFiles,
			TotalBytes: job.TotalBytes,
			DoneBytes:  job.DoneBytes,
			Message:    "Job already completed",
		})
		return nil
	}
	if err := o.st.ResetRunningToPending(ctx, jobID); err != nil {
		return err
	}
	return o.runJob(ctx, job, events)
}

func (o *Orchestrator) runJob(ctx context.Context, job store.Job, events chan<- Event) error {
	if err := o.st.UpdateJobStatus(ctx, job.ID, store.JobStatusRunning); err != nil {
		return err
	}

	files, err := o.st.ListPendingOrRunningFiles(ctx, job.ID)
	if err != nil {
		return err
	}

	var doneBytes atomic.Int64
	doneBytes.Store(job.DoneBytes)
	var doneFiles atomic.Int64
	doneFiles.Store(job.DoneFiles)
	var skippedFiles atomic.Int64
	var failedFiles atomic.Int64
	if counts, err := o.st.GetJobFileCounts(ctx, job.ID); err == nil {
		doneFiles.Store(counts.Done)
		skippedFiles.Store(counts.Skipped)
		failedFiles.Store(counts.Failed)
	}

	srcLabel := job.SrcProfile + ":" + job.SrcRootID
	dstLabel := job.DstProfile + ":" + job.DstRootID

	wp := NewWorkerPool(o.cfg, o.st, o.src, o.dst, job.ID, func(u ProgressUpdate) {
		curBytes := doneBytes.Add(u.DeltaBytes)
		switch u.WorkerState {
		case "done":
			doneFiles.Add(1)
		case "skipped":
			skippedFiles.Add(1)
		case "failed":
			failedFiles.Add(1)
		}
		emitEvent(events, Event{
			Kind:         EventProgress,
			JobID:        job.ID,
			Status:       store.JobStatusRunning,
			SrcLabel:     srcLabel,
			DstLabel:     dstLabel,
			WorkerID:     u.WorkerID,
			WorkerState:  u.WorkerState,
			FileName:     u.FileName,
			IsLarge:      u.IsLarge,
			BytesDelta:   u.DeltaBytes,
			FileBytes:    u.FileBytes,
			FileSize:     u.FileSize,
			TotalFiles:   job.TotalFiles,
			DoneFiles:    doneFiles.Load(),
			SkippedFiles: skippedFiles.Load(),
			FailedFiles:  failedFiles.Load(),
			TotalBytes:   job.TotalBytes,
			DoneBytes:    curBytes,
			Message:      u.Message,
		})
	})

	res := wp.Run(ctx, files)
	if ctx.Err() != nil {
		_ = o.st.ResetRunningToPending(context.Background(), job.ID)
		return ctx.Err()
	}

	finalStatus := store.JobStatusCompleted
	msg := "Migration completed"
	if res.QuotaExceeded {
		finalStatus = store.JobStatusPausedQuota
		msg = fmt.Sprintf("Google Drive daily quota reached; resume later with: c2c resume %s", job.ID)
	} else if res.FailedFiles > 0 {
		finalStatus = store.JobStatusFailed
		msg = fmt.Sprintf("%d file(s) failed", res.FailedFiles)
	}

	if err := o.st.UpdateJobStatus(context.Background(), job.ID, finalStatus); err != nil {
		return err
	}

	updated, _ := o.st.GetJob(context.Background(), job.ID)
	emitEvent(events, Event{
		Kind:       EventFinished,
		JobID:      job.ID,
		Status:     finalStatus,
		TotalFiles: updated.TotalFiles,
		DoneFiles:  updated.DoneFiles,
		TotalBytes: updated.TotalBytes,
		DoneBytes:  updated.DoneBytes,
		Message:    msg,
	})

	if res.QuotaExceeded {
		return provider.ErrQuotaExceeded
	}
	if res.FailedFiles > 0 && res.FirstErr != nil {
		return res.FirstErr
	}
	return nil
}

const discoveryWorkers = 4

func (o *Orchestrator) discoverTree(ctx context.Context, jobID string, srcRoot, dstRoot provider.Entry, rootPath string, events chan<- Event) (int64, int64, int64, error) {
	if !srcRoot.IsDir {
		var existing *provider.Entry
		if !o.cfg.Overwrite && !srcRoot.IsGoogleDoc {
			var err error
			existing, err = o.dst.FindFile(ctx, dstRoot.ID, srcRoot.Name)
			if err != nil {
				return 0, 0, 0, fmt.Errorf("check collision %q: %w", srcRoot.Name, err)
			}
		}
		rec, addedBytes, skipped := buildDiscoveredFileRecord(jobID, dstRoot.ID, srcRoot, existing, o.cfg)
		if err := o.st.UpsertFile(ctx, rec); err != nil {
			return 0, 0, 0, err
		}
		if skipped {
			return 1, 0, 1, nil
		}
		return 1, addedBytes, 0, nil
	}

	type dirPair struct {
		srcID    string
		dstID    string
		path     string
		dstIsNew bool
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, discoveryWorkers)
	var wg sync.WaitGroup
	var totalFiles, totalBytes, skippedFiles, scanFolders atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr error
	var emitMu sync.Mutex
	lastEmit := time.Time{}

	setErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancel()
	}

	maybeEmitScan := func(phase, folderPath, fileName string, force bool) {
		emitMu.Lock()
		defer emitMu.Unlock()
		if !force && time.Since(lastEmit) < 150*time.Millisecond {
			return
		}
		lastEmit = time.Now()
		emitEvent(events, Event{
			Kind:         EventScanning,
			JobID:        jobID,
			Status:       store.JobStatusScanning,
			ScanFolders:  scanFolders.Load(),
			ScanPhase:    phase,
			FileName:     fileName,
			TotalFiles:   totalFiles.Load(),
			SkippedFiles: skippedFiles.Load(),
			TotalBytes:   totalBytes.Load(),
			Message:      folderPath,
		})
	}

	var processDir func(cur dirPair)
	processDir = func(cur dirPair) {
		defer wg.Done()

		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-runCtx.Done():
			return
		}

		scanFolders.Add(1)
		maybeEmitScan("listing", cur.path, "", true)

		var srcEntries []provider.Entry
		var dstEntries []provider.Entry
		var srcErr, dstErr error

		var listWG sync.WaitGroup
		listWG.Add(1)
		go func() {
			defer listWG.Done()
			srcEntries, srcErr = o.src.ListFolder(runCtx, cur.srcID)
		}()
		if !cur.dstIsNew {
			listWG.Add(1)
			go func() {
				defer listWG.Done()
				dstEntries, dstErr = o.dst.ListFolder(runCtx, cur.dstID)
			}()
		}
		listWG.Wait()

		if srcErr != nil {
			setErr(fmt.Errorf("list folder %s: %w", cur.srcID, srcErr))
			return
		}
		if dstErr != nil {
			setErr(fmt.Errorf("list destination folder %s: %w", cur.dstID, dstErr))
			return
		}

		dstFiles := make(map[string]provider.Entry, len(dstEntries))
		dstFolders := make(map[string]string)
		for _, de := range dstEntries {
			if de.IsDir {
				dstFolders[de.Name] = de.ID
			} else {
				dstFiles[de.Name] = de
			}
		}

		batch := make([]store.FileRecord, 0, len(srcEntries))
		var folderAddedBytes int64
		var folderSkipped int64

		for _, entry := range srcEntries {
			if runCtx.Err() != nil {
				return
			}
			if entry.IsDir {
				destDirID, exists := dstFolders[entry.Name]
				dstIsNew := !exists
				if !exists {
					var err error
					destDirID, err = o.dst.EnsureFolder(runCtx, cur.dstID, entry.Name)
					if err != nil {
						setErr(fmt.Errorf("ensure folder %q: %w", entry.Name, err))
						return
					}
				}
				if err := o.st.UpsertFolder(runCtx, store.Folder{
					JobID:        jobID,
					SourceID:     entry.ID,
					SourceParent: cur.srcID,
					DestID:       destDirID,
					DestParent:   cur.dstID,
					Name:         entry.Name,
				}); err != nil {
					setErr(err)
					return
				}
				wg.Add(1)
				go processDir(dirPair{
					srcID:    entry.ID,
					dstID:    destDirID,
					path:     filepath.Join(cur.path, entry.Name),
					dstIsNew: dstIsNew,
				})
				continue
			}

			var existingPtr *provider.Entry
			if !o.cfg.Overwrite && !entry.IsGoogleDoc {
				if ex, ok := dstFiles[entry.Name]; ok {
					existingPtr = &ex
				}
			}
			rec, addedBytes, skipped := buildDiscoveredFileRecord(jobID, cur.dstID, entry, existingPtr, o.cfg)
			batch = append(batch, rec)
			if skipped {
				folderSkipped++
			} else {
				folderAddedBytes += addedBytes
			}
		}

		if err := o.st.UpsertFilesBatch(runCtx, batch); err != nil {
			setErr(err)
			return
		}
		if len(batch) > 0 {
			totalFiles.Add(int64(len(batch)))
			skippedFiles.Add(folderSkipped)
			totalBytes.Add(folderAddedBytes)
			phase := "indexed"
			if !o.cfg.Overwrite {
				phase = "checked"
			}
			maybeEmitScan(phase, cur.path, batch[len(batch)-1].Name, false)
		}
	}

	wg.Add(1)
	go processDir(dirPair{srcID: srcRoot.ID, dstID: dstRoot.ID, path: rootPath, dstIsNew: false})
	wg.Wait()

	if firstErr != nil {
		return 0, 0, 0, firstErr
	}
	if ctx.Err() != nil {
		return 0, 0, 0, ctx.Err()
	}
	return totalFiles.Load(), totalBytes.Load(), skippedFiles.Load(), nil
}

func buildDiscoveredFileRecord(
	jobID, destParentID string,
	entry provider.Entry,
	existing *provider.Entry,
	cfg config.Config,
) (store.FileRecord, int64, bool) {
	if entry.IsGoogleDoc && !cfg.ExportGDocs {
		return store.FileRecord{
			JobID:        jobID,
			SourceID:     entry.ID,
			DestParentID: destParentID,
			Name:         entry.Name,
			MimeType:     entry.MimeType,
			Size:         entry.Size,
			Status:       store.FileStatusSkipped,
			LastError:    "google workspace doc skipped",
		}, 0, true
	}

	if !cfg.Overwrite && !entry.IsGoogleDoc && existing != nil && existing.Size == entry.Size {
		return store.FileRecord{
			JobID:        jobID,
			SourceID:     entry.ID,
			DestParentID: destParentID,
			Name:         entry.Name,
			MimeType:     entry.MimeType,
			Size:         entry.Size,
			Checksum:     entry.MD5,
			Status:       store.FileStatusSkipped,
			LastError:    "already exists with matching size",
		}, 0, true
	}

	return store.FileRecord{
		JobID:        jobID,
		SourceID:     entry.ID,
		DestParentID: destParentID,
		Name:         entry.Name,
		MimeType:     entry.MimeType,
		Size:         entry.Size,
		Checksum:     entry.MD5,
		Status:       store.FileStatusPending,
	}, entry.Size, false
}

func (o *Orchestrator) resolveOrCreateDestRoot(ctx context.Context, dstPath string) (provider.Entry, error) {
	entry, err := o.dst.ResolvePath(ctx, dstPath)
	if err == nil {
		return entry, nil
	}
	if !errors.Is(err, provider.ErrNotFound) {
		return provider.Entry{}, err
	}

	// Create missing path segments under the destination root (My Drive or Shared Drive).
	rootEntry, rootErr := o.dst.ResolvePath(ctx, "root")
	parentID := "root"
	if rootErr == nil && rootEntry.ID != "" {
		parentID = rootEntry.ID
	}
	for _, seg := range splitPath(dstPath) {
		id, ensureErr := o.dst.EnsureFolder(ctx, parentID, seg)
		if ensureErr != nil {
			return provider.Entry{}, ensureErr
		}
		parentID = id
	}
	return provider.Entry{ID: parentID, IsDir: true}, nil
}

func splitPath(p string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(p); i++ {
		if i == len(p) || p[i] == '/' {
			if i > start {
				seg := p[start:i]
				if seg != "root" {
					out = append(out, seg)
				}
			}
			start = i + 1
		}
	}
	return out
}

func emitEvent(events chan<- Event, ev Event) {
	if events == nil {
		return
	}
	select {
	case events <- ev:
	default:
	}
}

func newJobID() (string, error) {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "job-" + hex.EncodeToString(b), nil
}
