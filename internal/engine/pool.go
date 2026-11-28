package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/naviocean/cloud2cloud/internal/config"
	"github.com/naviocean/cloud2cloud/internal/provider"
	"github.com/naviocean/cloud2cloud/internal/store"
)

// WorkerPool runs isolated Large and Small transfer lanes with bounded concurrency.
type WorkerPool struct {
	cfg        config.Config
	st         *store.Store
	src        provider.Source
	dst        provider.Dest
	pool       *ChunkPool
	limiter    *AIMDLimiter
	jobID      string
	onProgress ProgressFunc
}

// PoolResult summarizes execution across all queued files.
type PoolResult struct {
	QuotaExceeded bool
	FailedFiles   int64
	FirstErr      error
}

// NewWorkerPool constructs a 2-lane worker pool bound to a single job.
func NewWorkerPool(
	cfg config.Config,
	st *store.Store,
	src provider.Source,
	dst provider.Dest,
	jobID string,
	onProgress ProgressFunc,
) *WorkerPool {
	largeSlots := cfg.LargeLaneWorkers
	if cfg.PrefetchChunks {
		largeSlots *= 2
	}
	if largeSlots < 1 {
		largeSlots = 1
	}
	smallReserved := min(cfg.SmallLaneWorkers, 2)
	if smallReserved < 2 {
		smallReserved = 2
	}
	totalWorkers := max(1, cfg.LargeLaneWorkers+cfg.SmallLaneWorkers)
	return &WorkerPool{
		cfg:        cfg,
		st:         st,
		src:        src,
		dst:        dst,
		pool:       NewBoundedChunkPool(cfg.ChunkSize, largeSlots+smallReserved, smallReserved),
		limiter:    NewAIMDLimiter(totalWorkers),
		jobID:      jobID,
		onProgress: onProgress,
	}
}

// Run processes all files across the Large and Small lanes until completion, quota pause, or cancellation.
func (wp *WorkerPool) Run(ctx context.Context, files []store.FileRecord) PoolResult {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	largeCh := make(chan store.FileRecord)
	smallCh := make(chan store.FileRecord)

	var quotaHit atomic.Bool
	var failedCount atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr error

	recordErr := func(err error) {
		firstErrMu.Lock()
		defer firstErrMu.Unlock()
		if firstErr == nil {
			firstErr = err
		}
	}

	var wg sync.WaitGroup
	startWorkers := func(prefix string, isLarge bool, count int, ch <-chan store.FileRecord) {
		for i := 0; i < count; i++ {
			workerID := fmt.Sprintf("%s%d", prefix, i+1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				emitWorker := func(u ProgressUpdate) {
					if wp.onProgress == nil {
						return
					}
					u.WorkerID = workerID
					wp.onProgress(u)
				}
				defer emitWorker(ProgressUpdate{WorkerState: "idle", IsLarge: isLarge})

				for {
					select {
					case <-runCtx.Done():
						return
					case rec, ok := <-ch:
						if !ok {
							return
						}
						emitWorker(ProgressUpdate{
							WorkerState: "transferring",
							FileName:    rec.Name,
							IsLarge:     isLarge,
							FileBytes:   rec.UploadedBytes,
							FileSize:    rec.Size,
						})
						err := streamFileWithLimiter(runCtx, wp.cfg, wp.st, wp.src, wp.dst, wp.pool, wp.limiter, wp.jobID, rec, emitWorker)
						if err == nil {
							emitWorker(ProgressUpdate{
								WorkerState: "done",
								FileName:    rec.Name,
								IsLarge:     isLarge,
								FileBytes:   rec.Size,
								FileSize:    rec.Size,
							})
							continue
						}
						if errors.Is(err, provider.ErrQuotaExceeded) {
							quotaHit.Store(true)
							recordErr(err)
							cancel()
							return
						}
						if runCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
							return
						}
						emitWorker(ProgressUpdate{
							WorkerState: "failed",
							FileName:    rec.Name,
							IsLarge:     isLarge,
							Message:     err.Error(),
						})
						failedCount.Add(1)
						recordErr(err)
					}
				}
			}()
		}
	}

	startWorkers("L", true, wp.cfg.LargeLaneWorkers, largeCh)
	startWorkers("S", false, wp.cfg.SmallLaneWorkers, smallCh)

	// Dispatch files without holding locks; feeder exits immediately on cancellation.
	var feederWG sync.WaitGroup
	feederWG.Add(1)
	go func() {
		defer feederWG.Done()
		defer close(largeCh)
		defer close(smallCh)
		for _, rec := range files {
			target := smallCh
			if rec.Size >= wp.cfg.LargeThreshold || rec.UploadURI != "" {
				target = largeCh
			}
			select {
			case <-runCtx.Done():
				return
			case target <- rec:
			}
		}
	}()

	feederWG.Wait()
	wg.Wait()

	return PoolResult{
		QuotaExceeded: quotaHit.Load(),
		FailedFiles:   failedCount.Load(),
		FirstErr:      firstErr,
	}
}
