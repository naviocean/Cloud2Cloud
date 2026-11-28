package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schemaSQL string

// ErrNotFound is returned when a job, folder, or file record does not exist.
var ErrNotFound = errors.New("record not found")

const (
	JobStatusScanning    = "scanning"
	JobStatusRunning     = "running"
	JobStatusPausedQuota = "paused_quota"
	JobStatusCompleted   = "completed"
	JobStatusFailed      = "failed"

	FileStatusPending = "pending"
	FileStatusRunning = "running"
	FileStatusDone    = "done"
	FileStatusFailed  = "failed"
	FileStatusSkipped = "skipped"
)

// Job represents a migration job stored in SQLite.
type Job struct {
	ID          string
	SrcProfile  string
	SrcProvider string
	SrcRootID   string
	SrcDriveID  string
	DstProfile  string
	DstProvider string
	DstRootID   string
	DstDriveID  string
	Status      string
	ExportGDocs bool
	Overwrite   bool
	TotalFiles  int64
	DoneFiles   int64
	TotalBytes  int64
	DoneBytes   int64
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// Folder maps a source folder ID to a destination folder ID for a job.
type Folder struct {
	ID           int64
	JobID        string
	SourceID     string
	SourceParent string
	DestID       string
	DestParent   string
	Name         string
}

// FileRecord tracks per-file transfer state and resumable upload checkpoints.
type FileRecord struct {
	ID            int64
	JobID         string
	SourceID      string
	DestParentID  string
	Name          string
	MimeType      string
	Size          int64
	Checksum      string
	Status        string
	UploadURI     string
	UploadedBytes int64
	RetryCount    int
	LastError     string
	UpdatedAt     time.Time
}

// JobFileCounts summarizes file statuses for a job.
type JobFileCounts struct {
	Pending int64
	Running int64
	Done    int64
	Failed  int64
	Skipped int64
}

// Store wraps the SQLite checkpoint database.
type Store struct {
	db *sql.DB
}

// Open initializes the SQLite database in WAL mode and applies the embedded schema.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return nil, fmt.Errorf("create db directory: %w", err)
		}
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", dbPath, err)
	}
	// Single open connection prevents SQLITE_BUSY across concurrent worker goroutines.
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode = WAL;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA foreign_keys = ON;",
	}
	for _, pragma := range pragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %q: %w", pragma, err)
		}
	}

	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	if dbPath != ":memory:" {
		if err := os.Chmod(dbPath, 0o600); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("chmod db file: %w", err)
		}
	}

	return &Store{db: db}, nil
}

// Close closes the underlying database connection.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// JournalMode returns the active SQLite journal_mode PRAGMA value.
func (s *Store) JournalMode(ctx context.Context) (string, error) {
	var mode string
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&mode); err != nil {
		return "", fmt.Errorf("query journal_mode: %w", err)
	}
	return mode, nil
}

// CreateJob inserts a new migration job.
func (s *Store) CreateJob(ctx context.Context, job Job) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO jobs (
			id, src_profile, src_provider, src_root_id, src_drive_id,
			dst_profile, dst_provider, dst_root_id, dst_drive_id,
			status, export_gdocs, overwrite,
			total_files, done_files, total_bytes, done_bytes
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		job.ID, job.SrcProfile, job.SrcProvider, job.SrcRootID, job.SrcDriveID,
		job.DstProfile, job.DstProvider, job.DstRootID, job.DstDriveID,
		job.Status, boolToInt(job.ExportGDocs), boolToInt(job.Overwrite),
		job.TotalFiles, job.DoneFiles, job.TotalBytes, job.DoneBytes,
	)
	if err != nil {
		return fmt.Errorf("insert job %s: %w", job.ID, err)
	}
	return nil
}

// GetJob fetches a job by ID.
func (s *Store) GetJob(ctx context.Context, id string) (Job, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, src_profile, src_provider, src_root_id, src_drive_id,
		       dst_profile, dst_provider, dst_root_id, dst_drive_id,
		       status, export_gdocs, overwrite,
		       total_files, done_files, total_bytes, done_bytes,
		       created_at, updated_at
		FROM jobs WHERE id = ?`, id)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, fmt.Errorf("job %s: %w", id, ErrNotFound)
	}
	if err != nil {
		return Job{}, fmt.Errorf("get job %s: %w", id, err)
	}
	return job, nil
}

// ListJobs returns all jobs ordered from newest to oldest.
func (s *Store) ListJobs(ctx context.Context) ([]Job, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, src_profile, src_provider, src_root_id, src_drive_id,
		       dst_profile, dst_provider, dst_root_id, dst_drive_id,
		       status, export_gdocs, overwrite,
		       total_files, done_files, total_bytes, done_bytes,
		       created_at, updated_at
		FROM jobs ORDER BY created_at DESC, rowid DESC`)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	var jobs []Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate jobs: %w", err)
	}
	return jobs, nil
}

// UpdateJobStatus updates a job's status and timestamp.
func (s *Store) UpdateJobStatus(ctx context.Context, id, status string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`,
		status, id,
	)
	if err != nil {
		return fmt.Errorf("update job %s status: %w", id, err)
	}
	return ensureAffected(res, "job", id)
}

// UpdateJobTotals updates total file and byte counts after discovery.
func (s *Store) UpdateJobTotals(ctx context.Context, id string, totalFiles, totalBytes int64) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET total_files = ?, total_bytes = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`,
		totalFiles, totalBytes, id,
	)
	if err != nil {
		return fmt.Errorf("update job %s totals: %w", id, err)
	}
	return ensureAffected(res, "job", id)
}

// IncrementJobDone atomically increments completed file and byte counters.
func (s *Store) IncrementJobDone(ctx context.Context, id string, filesDelta, bytesDelta int64) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET done_files = done_files + ?, done_bytes = done_bytes + ?, updated_at = CURRENT_TIMESTAMP
		WHERE id = ?`,
		filesDelta, bytesDelta, id,
	)
	if err != nil {
		return fmt.Errorf("increment job %s done: %w", id, err)
	}
	return ensureAffected(res, "job", id)
}

// UpsertFolder stores or updates a source->dest folder mapping.
func (s *Store) UpsertFolder(ctx context.Context, folder Folder) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO folders (job_id, source_id, source_parent, dest_id, dest_parent, name)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, source_id) DO UPDATE SET
			source_parent = excluded.source_parent,
			dest_id = excluded.dest_id,
			dest_parent = excluded.dest_parent,
			name = excluded.name`,
		folder.JobID, folder.SourceID, folder.SourceParent,
		folder.DestID, folder.DestParent, folder.Name,
	)
	if err != nil {
		return fmt.Errorf("upsert folder %s: %w", folder.SourceID, err)
	}
	return nil
}

// GetFolderBySourceID fetches a folder mapping for a job and source folder ID.
func (s *Store) GetFolderBySourceID(ctx context.Context, jobID, sourceID string) (Folder, error) {
	var f Folder
	err := s.db.QueryRowContext(ctx, `
		SELECT id, job_id, source_id, source_parent, dest_id, dest_parent, name
		FROM folders WHERE job_id = ? AND source_id = ?`,
		jobID, sourceID,
	).Scan(&f.ID, &f.JobID, &f.SourceID, &f.SourceParent, &f.DestID, &f.DestParent, &f.Name)
	if errors.Is(err, sql.ErrNoRows) {
		return Folder{}, fmt.Errorf("folder %s/%s: %w", jobID, sourceID, ErrNotFound)
	}
	if err != nil {
		return Folder{}, fmt.Errorf("get folder %s/%s: %w", jobID, sourceID, err)
	}
	return f, nil
}

// UpsertFile inserts a discovered file or updates metadata while preserving existing checkpoint progress.
func (s *Store) UpsertFile(ctx context.Context, file FileRecord) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO files (
			job_id, source_id, dest_parent_id, name, mime_type, size,
			checksum, status, upload_uri, uploaded_bytes, retry_count, last_error
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, source_id) DO UPDATE SET
			dest_parent_id = excluded.dest_parent_id,
			name = excluded.name,
			mime_type = excluded.mime_type,
			size = excluded.size,
			updated_at = CURRENT_TIMESTAMP`,
		file.JobID, file.SourceID, file.DestParentID, file.Name, file.MimeType, file.Size,
		file.Checksum, file.Status, file.UploadURI, file.UploadedBytes, file.RetryCount, file.LastError,
	)
	if err != nil {
		return fmt.Errorf("upsert file %s: %w", file.SourceID, err)
	}
	return nil
}

// UpsertFilesBatch inserts or updates a slice of discovered files in a single SQLite transaction.
func (s *Store) UpsertFilesBatch(ctx context.Context, files []FileRecord) error {
	if len(files) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin batch upsert tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO files (
			job_id, source_id, dest_parent_id, name, mime_type, size,
			checksum, status, upload_uri, uploaded_bytes, retry_count, last_error
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, source_id) DO UPDATE SET
			dest_parent_id = excluded.dest_parent_id,
			name = excluded.name,
			mime_type = excluded.mime_type,
			size = excluded.size,
			updated_at = CURRENT_TIMESTAMP`)
	if err != nil {
		return fmt.Errorf("prepare batch upsert: %w", err)
	}
	defer stmt.Close()

	for _, file := range files {
		if _, err := stmt.ExecContext(ctx,
			file.JobID, file.SourceID, file.DestParentID, file.Name, file.MimeType, file.Size,
			file.Checksum, file.Status, file.UploadURI, file.UploadedBytes, file.RetryCount, file.LastError,
		); err != nil {
			return fmt.Errorf("batch upsert file %s: %w", file.SourceID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit batch upsert: %w", err)
	}
	return nil
}

// ListPendingOrRunningFiles returns files eligible for execution or resume.
func (s *Store) ListPendingOrRunningFiles(ctx context.Context, jobID string) ([]FileRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, job_id, source_id, dest_parent_id, name, mime_type, size,
		       checksum, status, upload_uri, uploaded_bytes, retry_count, last_error, updated_at
		FROM files
		WHERE job_id = ? AND status IN (?, ?)
		ORDER BY id ASC`,
		jobID, FileStatusPending, FileStatusRunning,
	)
	if err != nil {
		return nil, fmt.Errorf("list pending/running files for %s: %w", jobID, err)
	}
	defer rows.Close()

	var out []FileRecord
	for rows.Next() {
		var f FileRecord
		if err := rows.Scan(
			&f.ID, &f.JobID, &f.SourceID, &f.DestParentID, &f.Name, &f.MimeType, &f.Size,
			&f.Checksum, &f.Status, &f.UploadURI, &f.UploadedBytes, &f.RetryCount, &f.LastError, &f.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan file record: %w", err)
		}
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate file records: %w", err)
	}
	return out, nil
}

// ResetRunningToPending resets interrupted running files to pending before resume.
func (s *Store) ResetRunningToPending(ctx context.Context, jobID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE files SET status = ?, updated_at = CURRENT_TIMESTAMP
		WHERE job_id = ? AND status = ?`,
		FileStatusPending, jobID, FileStatusRunning,
	)
	if err != nil {
		return fmt.Errorf("reset running files for %s: %w", jobID, err)
	}
	return nil
}

// MarkFileRunning sets a file's status to running.
func (s *Store) MarkFileRunning(ctx context.Context, jobID, sourceID string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE files SET status = ?, updated_at = CURRENT_TIMESTAMP
		WHERE job_id = ? AND source_id = ?`,
		FileStatusRunning, jobID, sourceID,
	)
	if err != nil {
		return fmt.Errorf("mark file %s running: %w", sourceID, err)
	}
	return ensureAffected(res, "file", sourceID)
}

// UpdateFileProgress persists resumable upload URI and committed byte offset.
func (s *Store) UpdateFileProgress(ctx context.Context, jobID, sourceID, uploadURI string, uploadedBytes int64) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE files
		SET upload_uri = ?, uploaded_bytes = ?, updated_at = CURRENT_TIMESTAMP
		WHERE job_id = ? AND source_id = ?`,
		uploadURI, uploadedBytes, jobID, sourceID,
	)
	if err != nil {
		return fmt.Errorf("update file %s progress: %w", sourceID, err)
	}
	return ensureAffected(res, "file", sourceID)
}

// MarkFileDone marks a file as completed and stores its verified checksum.
func (s *Store) MarkFileDone(ctx context.Context, jobID, sourceID, checksum string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE files
		SET status = ?, checksum = ?, uploaded_bytes = size, last_error = '', updated_at = CURRENT_TIMESTAMP
		WHERE job_id = ? AND source_id = ?`,
		FileStatusDone, checksum, jobID, sourceID,
	)
	if err != nil {
		return fmt.Errorf("mark file %s done: %w", sourceID, err)
	}
	return ensureAffected(res, "file", sourceID)
}

// MarkFileSkipped marks a file as skipped with an explanatory note.
func (s *Store) MarkFileSkipped(ctx context.Context, jobID, sourceID, reason string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE files
		SET status = ?, last_error = ?, updated_at = CURRENT_TIMESTAMP
		WHERE job_id = ? AND source_id = ?`,
		FileStatusSkipped, reason, jobID, sourceID,
	)
	if err != nil {
		return fmt.Errorf("mark file %s skipped: %w", sourceID, err)
	}
	return ensureAffected(res, "file", sourceID)
}

// MarkFileFailed records a terminal failure or increments retry metadata.
func (s *Store) MarkFileFailed(ctx context.Context, jobID, sourceID string, retryCount int, lastErr string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE files
		SET status = ?, retry_count = ?, last_error = ?, updated_at = CURRENT_TIMESTAMP
		WHERE job_id = ? AND source_id = ?`,
		FileStatusFailed, retryCount, lastErr, jobID, sourceID,
	)
	if err != nil {
		return fmt.Errorf("mark file %s failed: %w", sourceID, err)
	}
	return ensureAffected(res, "file", sourceID)
}

// GetJobFileCounts aggregates counts by status for a job.
func (s *Store) GetJobFileCounts(ctx context.Context, jobID string) (JobFileCounts, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT status, COUNT(*) FROM files WHERE job_id = ? GROUP BY status`, jobID)
	if err != nil {
		return JobFileCounts{}, fmt.Errorf("count files for %s: %w", jobID, err)
	}
	defer rows.Close()

	var counts JobFileCounts
	for rows.Next() {
		var status string
		var cnt int64
		if err := rows.Scan(&status, &cnt); err != nil {
			return JobFileCounts{}, fmt.Errorf("scan status count: %w", err)
		}
		switch status {
		case FileStatusPending:
			counts.Pending = cnt
		case FileStatusRunning:
			counts.Running = cnt
		case FileStatusDone:
			counts.Done = cnt
		case FileStatusFailed:
			counts.Failed = cnt
		case FileStatusSkipped:
			counts.Skipped = cnt
		}
	}
	if err := rows.Err(); err != nil {
		return JobFileCounts{}, fmt.Errorf("iterate status counts: %w", err)
	}
	return counts, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(scanner rowScanner) (Job, error) {
	var j Job
	var exportGDocs, overwrite int
	err := scanner.Scan(
		&j.ID, &j.SrcProfile, &j.SrcProvider, &j.SrcRootID, &j.SrcDriveID,
		&j.DstProfile, &j.DstProvider, &j.DstRootID, &j.DstDriveID,
		&j.Status, &exportGDocs, &overwrite,
		&j.TotalFiles, &j.DoneFiles, &j.TotalBytes, &j.DoneBytes,
		&j.CreatedAt, &j.UpdatedAt,
	)
	if err != nil {
		return Job{}, err
	}
	j.ExportGDocs = exportGDocs != 0
	j.Overwrite = overwrite != 0
	return j, nil
}

func ensureAffected(res sql.Result, entity, id string) error {
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected for %s %s: %w", entity, id, err)
	}
	if affected == 0 {
		return fmt.Errorf("%s %s: %w", entity, id, ErrNotFound)
	}
	return nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
