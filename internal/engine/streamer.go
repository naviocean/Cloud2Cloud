package engine

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/provider"
	"github.com/naviocean/cloud2cloud/internal/store"
)

const googleAppsMimePrefix = "application/vnd.google-apps."

// ChunkPool reuses fixed-size RAM buffers to eliminate GC churn on low-memory VPSes.
type ChunkPool struct {
	chunkSize int64
	pool      sync.Pool
}

// NewChunkPool creates a buffer pool where every buffer has exact length chunkSize.
func NewChunkPool(chunkSize int64) *ChunkPool {
	cp := &ChunkPool{chunkSize: chunkSize}
	cp.pool = sync.Pool{
		New: func() any {
			buf := make([]byte, chunkSize)
			return &buf
		},
	}
	return cp
}

// Get borrows a chunk buffer pointer from the pool.
func (p *ChunkPool) Get() *[]byte {
	return p.pool.Get().(*[]byte)
}

// Put returns a chunk buffer pointer to the pool.
func (p *ChunkPool) Put(buf *[]byte) {
	if buf == nil {
		return
	}
	p.pool.Put(buf)
}

// ProgressFunc reports byte-level transfer progress.
type ProgressFunc func(fileName string, isLarge bool, deltaBytes int64)

// StreamFile transfers one file from src to dst with zero disk buffering.
func StreamFile(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	pool *ChunkPool,
	jobID string,
	rec store.FileRecord,
	onProgress ProgressFunc,
) error {
	if err := st.MarkFileRunning(ctx, jobID, rec.SourceID); err != nil {
		return fmt.Errorf("mark running: %w", err)
	}

	entry := provider.Entry{
		ID:          rec.SourceID,
		Name:        rec.Name,
		ParentID:    rec.DestParentID,
		Size:        rec.Size,
		MimeType:    rec.MimeType,
		MD5:         rec.Checksum,
		IsGoogleDoc: strings.HasPrefix(rec.MimeType, googleAppsMimePrefix) && rec.MimeType != "application/vnd.google-apps.folder",
	}

	if entry.IsGoogleDoc && cfg.ExportGDocs {
		return streamGoogleDocExport(ctx, cfg, st, src, dst, jobID, rec, entry, onProgress)
	}

	isLarge := rec.Size >= cfg.LargeThreshold || rec.UploadURI != ""
	if !isLarge {
		return streamSmallFile(ctx, cfg, st, src, dst, jobID, rec, entry, onProgress)
	}
	return streamLargeFile(ctx, cfg, st, src, dst, pool, jobID, rec, entry, onProgress)
}

func streamGoogleDocExport(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	jobID string,
	rec store.FileRecord,
	entry provider.Entry,
	onProgress ProgressFunc,
) error {
	exportName, exportMime := exportSpec(entry.Name, entry.MimeType)
	var result provider.UploadResult

	err := withBackoff(ctx, cfg.MaxRetries, func() error {
		rc, err := src.ExportFile(ctx, entry, exportMime)
		if err != nil {
			return err
		}
		defer rc.Close()

		hasher := md5.New()
		tee := io.TeeReader(rc, hasher)
		res, err := dst.UploadMultipart(ctx, provider.UploadMeta{
			ParentID: rec.DestParentID,
			Name:     exportName,
			MimeType: exportMime,
			Size:     -1,
		}, tee)
		if err != nil {
			return err
		}
		if res.MD5 != "" {
			gotMD5 := hex.EncodeToString(hasher.Sum(nil))
			if !strings.EqualFold(gotMD5, res.MD5) {
				return fmt.Errorf("md5 mismatch for exported %q: local=%s remote=%s", exportName, gotMD5, res.MD5)
			}
		}
		result = res
		return nil
	})
	if err != nil {
		return recordFailureOrStop(ctx, st, jobID, rec, err)
	}

	if onProgress != nil && result.Size > 0 {
		onProgress(exportName, false, result.Size)
	}
	if err := st.MarkFileDone(ctx, jobID, rec.SourceID, result.MD5); err != nil {
		return err
	}
	return st.IncrementJobDone(ctx, jobID, 1, result.Size)
}

func streamSmallFile(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	jobID string,
	rec store.FileRecord,
	entry provider.Entry,
	onProgress ProgressFunc,
) error {
	var result provider.UploadResult
	var localMD5 string

	err := withBackoff(ctx, cfg.MaxRetries, func() error {
		var body io.Reader = bytes.NewReader(nil)
		var rc io.ReadCloser
		if rec.Size > 0 {
			var err error
			rc, err = src.ReadRange(ctx, entry, 0, rec.Size)
			if err != nil {
				return err
			}
			defer rc.Close()
			body = rc
		}

		hasher := md5.New()
		tee := io.TeeReader(body, hasher)
		res, err := dst.UploadMultipart(ctx, provider.UploadMeta{
			ParentID: rec.DestParentID,
			Name:     rec.Name,
			MimeType: rec.MimeType,
			Size:     rec.Size,
		}, tee)
		if err != nil {
			return err
		}
		localMD5 = hex.EncodeToString(hasher.Sum(nil))
		if err := verifyResult(rec.Name, rec.Size, localMD5, entry.MD5, true, res); err != nil {
			return err
		}
		result = res
		return nil
	})
	if err != nil {
		return recordFailureOrStop(ctx, st, jobID, rec, err)
	}

	if onProgress != nil && rec.Size > 0 {
		onProgress(rec.Name, false, rec.Size)
	}
	finalChecksum := result.MD5
	if finalChecksum == "" {
		finalChecksum = localMD5
	}
	if err := st.MarkFileDone(ctx, jobID, rec.SourceID, finalChecksum); err != nil {
		return err
	}
	return st.IncrementJobDone(ctx, jobID, 1, rec.Size)
}

func streamLargeFile(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	pool *ChunkPool,
	jobID string,
	rec store.FileRecord,
	entry provider.Entry,
	onProgress ProgressFunc,
) error {
	uploadURI := rec.UploadURI
	offset := rec.UploadedBytes
	var err error

	if uploadURI == "" {
		uploadURI, offset, err = initNewSession(ctx, cfg, st, dst, jobID, rec)
		if err != nil {
			return recordFailureOrStop(ctx, st, jobID, rec, err)
		}
	} else {
		offset, err = reconcileSessionOffset(ctx, cfg, dst, uploadURI, rec.Size)
		if errors.Is(err, provider.ErrUploadExpired) {
			uploadURI, offset, err = initNewSession(ctx, cfg, st, dst, jobID, rec)
		}
		if err != nil {
			return recordFailureOrStop(ctx, st, jobID, rec, err)
		}
	}

	startedFromZero := offset == 0
	var hasher hash.Hash
	if startedFromZero {
		hasher = md5.New()
	}

	var finalResult *provider.UploadResult
	for offset < rec.Size {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		chunkLen := cfg.ChunkSize
		if remaining := rec.Size - offset; remaining < chunkLen {
			chunkLen = remaining
		}

		var nextOffset int64
		var res *provider.UploadResult
		var chunkData []byte

		err := withBackoff(ctx, cfg.MaxRetries, func() error {
			bufPtr := pool.Get()
			defer pool.Put(bufPtr)
			buf := (*bufPtr)[:chunkLen]

			rc, readErr := src.ReadRange(ctx, entry, offset, chunkLen)
			if readErr != nil {
				return readErr
			}
			_, fullErr := io.ReadFull(rc, buf)
			_ = rc.Close()
			if fullErr != nil {
				return fmt.Errorf("read chunk at offset %d: %w", offset, fullErr)
			}

			next, uploadRes, upErr := dst.UploadChunk(ctx, uploadURI, offset, rec.Size, bytes.NewReader(buf), chunkLen)
			if upErr != nil {
				return upErr
			}
			nextOffset = next
			res = uploadRes
			if startedFromZero && nextOffset > offset {
				consumed := nextOffset - offset
				if consumed > chunkLen {
					consumed = chunkLen
				}
				chunkData = append(chunkData[:0], buf[:consumed]...)
			}
			return nil
		})

		if errors.Is(err, provider.ErrUploadExpired) {
			uploadURI, offset, err = initNewSession(ctx, cfg, st, dst, jobID, rec)
			if err != nil {
				return recordFailureOrStop(ctx, st, jobID, rec, err)
			}
			startedFromZero = true
			hasher = md5.New()
			continue
		}
		if err != nil {
			return recordFailureOrStop(ctx, st, jobID, rec, err)
		}

		if startedFromZero && len(chunkData) > 0 {
			_, _ = hasher.Write(chunkData)
		}
		delta := nextOffset - offset
		offset = nextOffset
		if err := st.UpdateFileProgress(ctx, jobID, rec.SourceID, uploadURI, offset); err != nil {
			return err
		}
		if onProgress != nil && delta > 0 {
			onProgress(rec.Name, true, delta)
		}
		if res != nil {
			finalResult = res
			break
		}
	}

	if finalResult == nil {
		return recordFailureOrStop(ctx, st, jobID, rec, fmt.Errorf("upload completed without metadata for %q", rec.Name))
	}

	localMD5 := ""
	if startedFromZero && hasher != nil {
		localMD5 = hex.EncodeToString(hasher.Sum(nil))
	}
	if err := verifyResult(rec.Name, rec.Size, localMD5, entry.MD5, startedFromZero, *finalResult); err != nil {
		return recordFailureOrStop(ctx, st, jobID, rec, err)
	}

	finalChecksum := finalResult.MD5
	if finalChecksum == "" {
		finalChecksum = localMD5
	}
	if err := st.MarkFileDone(ctx, jobID, rec.SourceID, finalChecksum); err != nil {
		return err
	}
	return st.IncrementJobDone(ctx, jobID, 1, rec.Size)
}

func initNewSession(ctx context.Context, cfg config.Config, st *store.Store, dst provider.Dest, jobID string, rec store.FileRecord) (string, int64, error) {
	var uri string
	err := withBackoff(ctx, cfg.MaxRetries, func() error {
		u, err := dst.InitResumableUpload(ctx, provider.UploadMeta{
			ParentID: rec.DestParentID,
			Name:     rec.Name,
			MimeType: rec.MimeType,
			Size:     rec.Size,
		})
		if err != nil {
			return err
		}
		uri = u
		return nil
	})
	if err != nil {
		return "", 0, err
	}
	if err := st.UpdateFileProgress(ctx, jobID, rec.SourceID, uri, 0); err != nil {
		return "", 0, err
	}
	return uri, 0, nil
}

func reconcileSessionOffset(ctx context.Context, cfg config.Config, dst provider.Dest, uploadURI string, total int64) (int64, error) {
	var offset int64
	err := withBackoff(ctx, cfg.MaxRetries, func() error {
		off, err := dst.QueryUploadOffset(ctx, uploadURI, total)
		if err != nil {
			return err
		}
		offset = off
		return nil
	})
	return offset, err
}

func verifyResult(name string, expectedSize int64, localMD5, sourceMD5 string, checkLocalMD5 bool, res provider.UploadResult) error {
	if res.Size != expectedSize {
		return fmt.Errorf("size mismatch for %q: expected=%d remote=%d", name, expectedSize, res.Size)
	}
	if res.MD5 != "" {
		if checkLocalMD5 && localMD5 != "" && !strings.EqualFold(localMD5, res.MD5) {
			return fmt.Errorf("md5 mismatch for %q: local=%s remote=%s", name, localMD5, res.MD5)
		}
		if sourceMD5 != "" && !strings.EqualFold(sourceMD5, res.MD5) {
			return fmt.Errorf("source md5 mismatch for %q: source=%s remote=%s", name, sourceMD5, res.MD5)
		}
	}
	return nil
}

func recordFailureOrStop(ctx context.Context, st *store.Store, jobID string, rec store.FileRecord, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, provider.ErrQuotaExceeded) {
		_ = st.ResetRunningToPending(context.Background(), jobID)
		return err
	}
	_ = st.MarkFileFailed(context.Background(), jobID, rec.SourceID, rec.RetryCount+1, err.Error())
	return err
}

func withBackoff(ctx context.Context, maxRetries int, fn func() error) error {
	baseDelay := 500 * time.Millisecond
	maxDelay := 32 * time.Second

	for attempt := 0; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if errors.Is(err, provider.ErrQuotaExceeded) || errors.Is(err, provider.ErrUploadExpired) || errors.Is(err, provider.ErrNotFound) {
			return err
		}
		if !errors.Is(err, provider.ErrRateLimited) || attempt >= maxRetries {
			return err
		}

		delay := baseDelay << min(attempt, 6)
		if delay > maxDelay {
			delay = maxDelay
		}
		var rlErr *provider.RateLimitError
		if errors.As(err, &rlErr) && rlErr.RetryAfter > delay {
			delay = rlErr.RetryAfter
		}
		jitter := time.Duration(rand.Int64N(int64(delay/4 + 1)))
		timer := time.NewTimer(delay + jitter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func exportSpec(name, googleMime string) (string, string) {
	switch googleMime {
	case "application/vnd.google-apps.document":
		return name + ".docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	case "application/vnd.google-apps.spreadsheet":
		return name + ".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case "application/vnd.google-apps.presentation":
		return name + ".pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"
	default:
		return name + ".pdf", "application/pdf"
	}
}
