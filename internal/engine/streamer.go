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
	"sync/atomic"
	"time"

	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/provider"
	"github.com/naviocean/cloud2cloud/internal/store"
)

const googleAppsMimePrefix = "application/vnd.google-apps."

// ChunkPool reuses fixed-size RAM buffers with optional bounded slot limits to prevent OOM.
type ChunkPool struct {
	chunkSize     int64
	bounded       bool
	largeSlots    int64
	smallSlots    int64
	largeCreated  atomic.Int64
	smallCreated  atomic.Int64
	largeCh       chan *[]byte
	smallCh       chan *[]byte
	unboundedPool sync.Pool
}

// NewChunkPool creates an unbounded sync.Pool-backed chunk pool (used in standalone unit tests).
func NewChunkPool(chunkSize int64) *ChunkPool {
	cp := &ChunkPool{chunkSize: chunkSize}
	cp.unboundedPool = sync.Pool{
		New: func() any {
			buf := make([]byte, chunkSize)
			return &buf
		},
	}
	return cp
}

// NewBoundedChunkPool creates a strictly bounded buffer pool reserving smallReserved slots for Small Lane.
func NewBoundedChunkPool(chunkSize int64, totalSlots, smallReserved int) *ChunkPool {
	if smallReserved < 1 {
		smallReserved = 1
	}
	largeSlots := totalSlots - smallReserved
	if largeSlots < 1 {
		largeSlots = 1
	}
	return &ChunkPool{
		chunkSize:  chunkSize,
		bounded:    true,
		largeSlots: int64(largeSlots),
		smallSlots: int64(smallReserved),
		largeCh:    make(chan *[]byte, largeSlots),
		smallCh:    make(chan *[]byte, smallReserved),
	}
}

// Get borrows a chunk buffer pointer from the pool.
func (p *ChunkPool) Get() *[]byte {
	buf, _ := p.GetLarge(context.Background())
	return buf
}

// GetLarge borrows a buffer from the large-lane partition, blocking until a slot is free or ctx cancels.
func (p *ChunkPool) GetLarge(ctx context.Context) (*[]byte, error) {
	if !p.bounded {
		return p.unboundedPool.Get().(*[]byte), nil
	}
	return getBoundedSlot(ctx, p.chunkSize, p.largeCh, &p.largeCreated, p.largeSlots)
}

// GetSmall borrows a buffer from the small-lane reserved partition.
func (p *ChunkPool) GetSmall(ctx context.Context) (*[]byte, error) {
	if !p.bounded {
		return p.unboundedPool.Get().(*[]byte), nil
	}
	return getBoundedSlot(ctx, p.chunkSize, p.smallCh, &p.smallCreated, p.smallSlots)
}

func getBoundedSlot(ctx context.Context, chunkSize int64, ch chan *[]byte, created *atomic.Int64, maxSlots int64) (*[]byte, error) {
	select {
	case buf := <-ch:
		return buf, nil
	default:
	}
	for {
		cur := created.Load()
		if cur >= maxSlots {
			break
		}
		if created.CompareAndSwap(cur, cur+1) {
			buf := make([]byte, chunkSize)
			return &buf, nil
		}
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case buf := <-ch:
		return buf, nil
	}
}

// Put returns a chunk buffer pointer to the large-lane pool.
func (p *ChunkPool) Put(buf *[]byte) {
	p.PutLarge(buf)
}

// PutLarge returns a buffer to the large-lane partition.
func (p *ChunkPool) PutLarge(buf *[]byte) {
	if buf == nil {
		return
	}
	if !p.bounded {
		p.unboundedPool.Put(buf)
		return
	}
	select {
	case p.largeCh <- buf:
	default:
	}
}

// PutSmall returns a buffer to the small-lane partition.
func (p *ChunkPool) PutSmall(buf *[]byte) {
	if buf == nil {
		return
	}
	if !p.bounded {
		p.unboundedPool.Put(buf)
		return
	}
	select {
	case p.smallCh <- buf:
	default:
	}
}

// ProgressUpdate carries per-worker byte and lifecycle progress.
type ProgressUpdate struct {
	WorkerID    string
	WorkerState string
	FileName    string
	IsLarge     bool
	DeltaBytes  int64
	FileBytes   int64
	FileSize    int64
	Message     string
}

// ProgressFunc reports byte-level and worker-level transfer progress.
type ProgressFunc func(ProgressUpdate)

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
	return streamFileWithLimiter(ctx, cfg, st, src, dst, pool, nil, jobID, rec, onProgress)
}

func streamFileWithLimiter(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	pool *ChunkPool,
	limiter *AIMDLimiter,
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
		return streamGoogleDocExport(ctx, cfg, st, src, dst, limiter, jobID, rec, entry, onProgress)
	}

	isLarge := rec.Size >= cfg.LargeThreshold || rec.UploadURI != ""
	if !isLarge {
		return streamSmallFile(ctx, cfg, st, src, dst, limiter, jobID, rec, entry, onProgress)
	}
	return streamLargeFile(ctx, cfg, st, src, dst, pool, limiter, jobID, rec, entry, onProgress)
}

func streamGoogleDocExport(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	limiter *AIMDLimiter,
	jobID string,
	rec store.FileRecord,
	entry provider.Entry,
	onProgress ProgressFunc,
) error {
	exportName, exportMime := exportSpec(entry.Name, entry.MimeType)
	var result provider.UploadResult

	err := withBackoff(ctx, cfg.MaxRetries, limiter, func() error {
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
		onProgress(ProgressUpdate{
			WorkerState: "transferring",
			FileName:    exportName,
			IsLarge:     false,
			DeltaBytes:  result.Size,
			FileBytes:   result.Size,
			FileSize:    result.Size,
		})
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
	limiter *AIMDLimiter,
	jobID string,
	rec store.FileRecord,
	entry provider.Entry,
	onProgress ProgressFunc,
) error {
	var result provider.UploadResult
	var localMD5 string

	err := withBackoff(ctx, cfg.MaxRetries, limiter, func() error {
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
		onProgress(ProgressUpdate{
			WorkerState: "transferring",
			FileName:    rec.Name,
			IsLarge:     false,
			DeltaBytes:  rec.Size,
			FileBytes:   rec.Size,
			FileSize:    rec.Size,
		})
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

type prefetchedChunk struct {
	offset int64
	bufPtr *[]byte
	length int64
	err    error
}

type prefetchHandle struct {
	offset int64
	cancel context.CancelFunc
	ch     <-chan prefetchedChunk
}

func startPrefetch(
	parentCtx context.Context,
	pool *ChunkPool,
	src provider.Source,
	entry provider.Entry,
	offset, length int64,
) *prefetchHandle {
	pCtx, cancel := context.WithCancel(parentCtx)
	ch := make(chan prefetchedChunk, 1)
	go func() {
		bufPtr, err := pool.GetLarge(pCtx)
		if err != nil {
			ch <- prefetchedChunk{offset: offset, err: err}
			return
		}
		buf := (*bufPtr)[:length]
		rc, readErr := src.ReadRange(pCtx, entry, offset, length)
		if readErr != nil {
			pool.PutLarge(bufPtr)
			ch <- prefetchedChunk{offset: offset, err: readErr}
			return
		}
		_, fullErr := io.ReadFull(rc, buf)
		_ = rc.Close()
		if fullErr != nil {
			pool.PutLarge(bufPtr)
			ch <- prefetchedChunk{offset: offset, err: fmt.Errorf("read chunk at offset %d: %w", offset, fullErr)}
			return
		}
		ch <- prefetchedChunk{offset: offset, bufPtr: bufPtr, length: length}
	}()
	return &prefetchHandle{offset: offset, cancel: cancel, ch: ch}
}

func drainPrefetch(ph *prefetchHandle, pool *ChunkPool) {
	if ph == nil {
		return
	}
	ph.cancel()
	res := <-ph.ch
	if res.bufPtr != nil {
		pool.PutLarge(res.bufPtr)
	}
}

func streamLargeFile(
	ctx context.Context,
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	pool *ChunkPool,
	limiter *AIMDLimiter,
	jobID string,
	rec store.FileRecord,
	entry provider.Entry,
	onProgress ProgressFunc,
) error {
	uploadURI := rec.UploadURI
	offset := rec.UploadedBytes
	var err error

	if uploadURI == "" {
		uploadURI, offset, err = initNewSession(ctx, cfg, st, dst, limiter, jobID, rec)
		if err != nil {
			return recordFailureOrStop(ctx, st, jobID, rec, err)
		}
	} else {
		offset, err = reconcileSessionOffset(ctx, cfg, dst, limiter, uploadURI, rec.Size)
		if errors.Is(err, provider.ErrUploadExpired) {
			uploadURI, offset, err = initNewSession(ctx, cfg, st, dst, limiter, jobID, rec)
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

	var pendingPrefetch *prefetchHandle
	defer func() {
		drainPrefetch(pendingPrefetch, pool)
	}()

	var finalResult *provider.UploadResult
	for offset < rec.Size {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		chunkLen := cfg.ChunkSize
		if remaining := rec.Size - offset; remaining < chunkLen {
			chunkLen = remaining
		}

		var prefetched *prefetchedChunk
		if pendingPrefetch != nil {
			if pendingPrefetch.offset == offset {
				res := <-pendingPrefetch.ch
				pendingPrefetch = nil
				if res.err == nil && res.bufPtr != nil && res.length == chunkLen {
					prefetched = &res
				} else if res.bufPtr != nil {
					pool.PutLarge(res.bufPtr)
				}
			} else {
				drainPrefetch(pendingPrefetch, pool)
				pendingPrefetch = nil
			}
		}

		if cfg.PrefetchChunks && offset+chunkLen < rec.Size && pendingPrefetch == nil {
			nextOff := offset + chunkLen
			nextLen := min(cfg.ChunkSize, rec.Size-nextOff)
			pendingPrefetch = startPrefetch(ctx, pool, src, entry, nextOff, nextLen)
		}

		var nextOffset int64
		var res *provider.UploadResult
		var chunkData []byte

		err := withBackoff(ctx, cfg.MaxRetries, limiter, func() error {
			var bufPtr *[]byte
			if prefetched != nil {
				bufPtr = prefetched.bufPtr
				prefetched = nil
			} else {
				var getErr error
				bufPtr, getErr = pool.GetLarge(ctx)
				if getErr != nil {
					return getErr
				}
				rc, readErr := src.ReadRange(ctx, entry, offset, chunkLen)
				if readErr != nil {
					pool.PutLarge(bufPtr)
					return readErr
				}
				_, fullErr := io.ReadFull(rc, (*bufPtr)[:chunkLen])
				_ = rc.Close()
				if fullErr != nil {
					pool.PutLarge(bufPtr)
					return fmt.Errorf("read chunk at offset %d: %w", offset, fullErr)
				}
			}
			defer pool.PutLarge(bufPtr)
			buf := (*bufPtr)[:chunkLen]

			next, uploadRes, upErr := dst.UploadChunk(ctx, uploadURI, offset, rec.Size, bytes.NewReader(buf), chunkLen)
			if upErr != nil {
				return upErr
			}
			nextOffset = next
			res = uploadRes
			if startedFromZero && nextOffset > offset {
				consumed := min(nextOffset-offset, chunkLen)
				chunkData = append(chunkData[:0], buf[:consumed]...)
			}
			return nil
		})
		if prefetched != nil && prefetched.bufPtr != nil {
			pool.PutLarge(prefetched.bufPtr)
		}

		if errors.Is(err, provider.ErrUploadExpired) {
			drainPrefetch(pendingPrefetch, pool)
			pendingPrefetch = nil
			uploadURI, offset, err = initNewSession(ctx, cfg, st, dst, limiter, jobID, rec)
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
			onProgress(ProgressUpdate{
				WorkerState: "transferring",
				FileName:    rec.Name,
				IsLarge:     true,
				DeltaBytes:  delta,
				FileBytes:   offset,
				FileSize:    rec.Size,
			})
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

func initNewSession(ctx context.Context, cfg config.Config, st *store.Store, dst provider.Dest, limiter *AIMDLimiter, jobID string, rec store.FileRecord) (string, int64, error) {
	var uri string
	err := withBackoff(ctx, cfg.MaxRetries, limiter, func() error {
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

func reconcileSessionOffset(ctx context.Context, cfg config.Config, dst provider.Dest, limiter *AIMDLimiter, uploadURI string, total int64) (int64, error) {
	var offset int64
	err := withBackoff(ctx, cfg.MaxRetries, limiter, func() error {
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
	if errors.Is(err, provider.ErrSourceModified) {
		_ = st.MarkFileSkipped(context.Background(), jobID, rec.SourceID, err.Error())
		return nil
	}
	_ = st.MarkFileFailed(context.Background(), jobID, rec.SourceID, rec.RetryCount+1, err.Error())
	return err
}

func withBackoff(ctx context.Context, maxRetries int, limiter *AIMDLimiter, fn func() error) error {
	baseDelay := 500 * time.Millisecond
	maxDelay := 32 * time.Second

	for attempt := 0; ; attempt++ {
		if limiter != nil {
			if err := limiter.Acquire(ctx); err != nil {
				return err
			}
		}
		err := fn()
		if limiter != nil {
			limiter.Release()
		}
		if err == nil {
			if limiter != nil {
				limiter.OnSuccess()
			}
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if errors.Is(err, provider.ErrQuotaExceeded) || errors.Is(err, provider.ErrUploadExpired) || errors.Is(err, provider.ErrNotFound) || errors.Is(err, provider.ErrSourceModified) {
			return err
		}
		if !errors.Is(err, provider.ErrRateLimited) || attempt >= maxRetries {
			return err
		}

		var rlErr *provider.RateLimitError
		var retryAfter time.Duration
		if errors.As(err, &rlErr) {
			retryAfter = rlErr.RetryAfter
		}
		if limiter != nil {
			limiter.OnRateLimit(retryAfter)
		}

		delay := baseDelay << min(attempt, 6)
		if delay > maxDelay {
			delay = maxDelay
		}
		if retryAfter > delay {
			delay = retryAfter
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
