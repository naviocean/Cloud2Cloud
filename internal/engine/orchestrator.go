package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"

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
	Kind       EventKind
	JobID      string
	Status     string
	FileName   string
	IsLarge    bool
	BytesDelta int64
	TotalFiles int64
	DoneFiles  int64
	TotalBytes int64
	DoneBytes  int64
	Message    string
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

	emitEvent(events, Event{Kind: EventScanning, JobID: jobID, Status: store.JobStatusScanning, Message: "Discovering source tree..."})

	totalFiles, totalBytes, err := o.discoverTree(ctx, jobID, srcRoot, dstRoot)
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
		Kind:       EventDiscovered,
		JobID:      jobID,
		Status:     store.JobStatusRunning,
		TotalFiles: totalFiles,
		TotalBytes: totalBytes,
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

	wp := NewWorkerPool(o.cfg, o.st, o.src, o.dst, job.ID, func(fileName string, isLarge bool, delta int64) {
		curBytes := doneBytes.Add(delta)
		emitEvent(events, Event{
			Kind:       EventProgress,
			JobID:      job.ID,
			Status:     store.JobStatusRunning,
			FileName:   fileName,
			IsLarge:    isLarge,
			BytesDelta: delta,
			TotalFiles: job.TotalFiles,
			TotalBytes: job.TotalBytes,
			DoneBytes:  curBytes,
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

func (o *Orchestrator) discoverTree(ctx context.Context, jobID string, srcRoot, dstRoot provider.Entry) (int64, int64, error) {
	if !srcRoot.IsDir {
		addedBytes, skipped, err := o.enqueueFile(ctx, jobID, dstRoot.ID, srcRoot)
		if err != nil {
			return 0, 0, err
		}
		if skipped {
			return 1, 0, nil
		}
		return 1, addedBytes, nil
	}

	type dirPair struct {
		srcID string
		dstID string
	}
	queue := []dirPair{{srcID: srcRoot.ID, dstID: dstRoot.ID}}

	var totalFiles int64
	var totalBytes int64

	for len(queue) > 0 {
		if ctx.Err() != nil {
			return 0, 0, ctx.Err()
		}
		cur := queue[0]
		queue = queue[1:]

		entries, err := o.src.ListFolder(ctx, cur.srcID)
		if err != nil {
			return 0, 0, fmt.Errorf("list folder %s: %w", cur.srcID, err)
		}

		for _, entry := range entries {
			if entry.IsDir {
				destDirID, err := o.dst.EnsureFolder(ctx, cur.dstID, entry.Name)
				if err != nil {
					return 0, 0, fmt.Errorf("ensure folder %q: %w", entry.Name, err)
				}
				if err := o.st.UpsertFolder(ctx, store.Folder{
					JobID:        jobID,
					SourceID:     entry.ID,
					SourceParent: cur.srcID,
					DestID:       destDirID,
					DestParent:   cur.dstID,
					Name:         entry.Name,
				}); err != nil {
					return 0, 0, err
				}
				queue = append(queue, dirPair{srcID: entry.ID, dstID: destDirID})
				continue
			}

			addedBytes, skipped, err := o.enqueueFile(ctx, jobID, cur.dstID, entry)
			if err != nil {
				return 0, 0, err
			}
			totalFiles++
			if !skipped {
				totalBytes += addedBytes
			}
		}
	}

	return totalFiles, totalBytes, nil
}

func (o *Orchestrator) enqueueFile(ctx context.Context, jobID, destParentID string, entry provider.Entry) (int64, bool, error) {
	if entry.IsGoogleDoc && !o.cfg.ExportGDocs {
		err := o.st.UpsertFile(ctx, store.FileRecord{
			JobID:        jobID,
			SourceID:     entry.ID,
			DestParentID: destParentID,
			Name:         entry.Name,
			MimeType:     entry.MimeType,
			Size:         entry.Size,
			Status:       store.FileStatusSkipped,
			LastError:    "google workspace doc skipped",
		})
		return 0, true, err
	}

	if !o.cfg.Overwrite && !entry.IsGoogleDoc {
		existing, err := o.dst.FindFile(ctx, destParentID, entry.Name)
		if err != nil {
			return 0, false, fmt.Errorf("check collision %q: %w", entry.Name, err)
		}
		if existing != nil && existing.Size == entry.Size {
			err := o.st.UpsertFile(ctx, store.FileRecord{
				JobID:        jobID,
				SourceID:     entry.ID,
				DestParentID: destParentID,
				Name:         entry.Name,
				MimeType:     entry.MimeType,
				Size:         entry.Size,
				Checksum:     entry.MD5,
				Status:       store.FileStatusSkipped,
				LastError:    "already exists with matching size",
			})
			return 0, true, err
		}
	}

	err := o.st.UpsertFile(ctx, store.FileRecord{
		JobID:        jobID,
		SourceID:     entry.ID,
		DestParentID: destParentID,
		Name:         entry.Name,
		MimeType:     entry.MimeType,
		Size:         entry.Size,
		Checksum:     entry.MD5,
		Status:       store.FileStatusPending,
	})
	return entry.Size, false, err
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
